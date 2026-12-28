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

package io.questdb.test.cairo.parquet;

import io.questdb.MessageBus;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnIndexerJob;
import io.questdb.cairo.ColumnPurgeJob;
import io.questdb.cairo.ColumnTaskJob;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.O3CopyJob;
import io.questdb.cairo.O3OpenColumnJob;
import io.questdb.cairo.O3ParquetCounters;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.O3PartitionPurgeJob;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionCompactionScanJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.mig.EngineMigration;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.SCSequence;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Chars;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.Clock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TxnExtendFailingFacade;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

/**
 * Regression test for stale-reader safety during append-only `_pm` updates.
 *
 * <p>QuestDB-managed parquet normalizes {@code column_top} to 0 when a
 * partition is converted or rewritten. The stale-reader guarantee therefore no
 * longer depends on mutating top metadata. It still depends on append-only
 * footer snapshots: a reader pinned to an older {@code parquetFileSize}
 * must keep resolving a consistent older footer via the {@code prev_footer_offset}
 * chain while a fresh reader sees the new footer after the O3 merge commits.
 */
public class O3ParquetStaleReaderTest extends AbstractCairoTest {
    // the columns added together with s in the column top shape tests: one of each type CONVERT TO NATIVE decodes from parquet
    private static final String[] COLUMN_TOP_SHAPE_COLUMNS = {
            "s SYMBOL", "d DOUBLE", "i INT", "l LONG", "vc VARCHAR", "st STRING", "ch CHAR", "bo BOOLEAN", "bt BYTE", "sh SHORT", "u UUID", "ip IPv4",
            "l256 LONG256", "g GEOHASH(4c)", "d18 DECIMAL(18, 2)", "d38 DECIMAL(38, 4)", "arr DOUBLE[]", "sy SYMBOL", "tn TIMESTAMP_NS"
    };
    private static final String[] COLUMN_TOP_SHAPE_COLUMN_NAMES = {"s", "d", "i", "l", "vc", "st", "ch", "bo", "bt", "sh", "u", "ip", "l256", "g", "d18", "d38", "arr", "sy", "tn"};
    private static final String COLUMN_TOP_SHAPE_NULL_SQL = "SELECT v, ts, s FROM pt WHERE s IS NULL AND ts IN '2024-01-01'";
    // partition 2024-01-01: 2 row groups of 4 rows, every column added later NULL
    private static final String COLUMN_TOP_SHAPE_P1_ROWS = """
            (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z'),
            (3, '2024-01-01T02:00:00.000000Z'), (4, '2024-01-01T03:00:00.000000Z'),
            (5, '2024-01-01T04:00:00.000000Z'), (6, '2024-01-01T05:00:00.000000Z'),
            (7, '2024-01-01T06:00:00.000000Z'), (8, '2024-01-01T07:00:00.000000Z')""";
    private static final String COLUMN_TOP_SHAPE_P1_NULL_ROWS = """
            v\tts\ts
            1\t2024-01-01T00:00:00.000000Z\t
            2\t2024-01-01T01:00:00.000000Z\t
            3\t2024-01-01T02:00:00.000000Z\t
            4\t2024-01-01T03:00:00.000000Z\t
            5\t2024-01-01T04:00:00.000000Z\t
            6\t2024-01-01T05:00:00.000000Z\t
            7\t2024-01-01T06:00:00.000000Z\t
            8\t2024-01-01T07:00:00.000000Z\t
            """;
    // after the last row of partition 2024-01-01, more than one row group
    private static final String[] COLUMN_TOP_SHAPE_APPEND_ROWS = {
            columnTopShapeRow(101, "2024-01-01T08:10:00.000000Z", "x"),
            columnTopShapeRow(102, "2024-01-01T08:20:00.000000Z", "a"),
            columnTopShapeRow(103, "2024-01-01T08:30:00.000000Z", null),
            columnTopShapeRow(104, "2024-01-01T08:40:00.000000Z", ""),
            columnTopShapeRow(105, "2024-01-01T08:50:00.000000Z", "x")
    };
    // into the first row group, the second one, and past the last row
    private static final String[] COLUMN_TOP_SHAPE_MERGE_ROWS = {
            columnTopShapeRow(101, "2024-01-01T00:30:00.000000Z", "x"),
            columnTopShapeRow(102, "2024-01-01T04:30:00.000000Z", "a"),
            columnTopShapeRow(103, "2024-01-01T05:30:00.000000Z", null),
            columnTopShapeRow(104, "2024-01-01T06:30:00.000000Z", ""),
            columnTopShapeRow(105, "2024-01-01T09:30:00.000000Z", "x")
    };
    private static final String[] COLUMN_TOP_SHAPE_QUERIES = {
            "SELECT * FROM {t}",
            "SELECT * FROM {t} WHERE ts IN '2024-01-01'",
            "SELECT v, ts, s FROM {t} WHERE s = 'x'",
            "SELECT v, ts, s FROM {t} WHERE s = 'a'",
            "SELECT v, ts, s FROM {t} WHERE s = ''",
            "SELECT v, ts, s FROM {t} WHERE s IS NULL",
            "SELECT v, ts, s FROM {t} WHERE s IN ('x', 'a')",
            "SELECT v, ts, s FROM {t} WHERE s != 'x'",
            "SELECT v, ts, s FROM {t} WHERE s = 'x' ORDER BY ts DESC",
            "SELECT v, ts, s FROM {t} LATEST ON ts PARTITION BY s",
            "SELECT v, ts, s FROM {t} WHERE s = 'x' LATEST ON ts PARTITION BY s",
            "SELECT count() FROM {t} WHERE s = 'x'"
    };
    // reads d and vc through the index when it covers them
    private static final String[] COLUMN_TOP_SHAPE_COVERED_QUERIES = {"SELECT ts, s, d, vc FROM {t} WHERE s = 'x'"};
    private static final String[] LEGACY_ABSENT_QUERIES = {
            "SELECT * FROM {t}",
            "SELECT v, ts, s FROM {t} WHERE s = 'x'",
            "SELECT v, ts, s FROM {t} WHERE s = 'z'",
            "SELECT v, ts, s FROM {t} WHERE s IS NULL",
            "SELECT v, ts, s FROM {t} WHERE s IN ('x', 'a')",
            "SELECT v, ts, s FROM {t} LATEST ON ts PARTITION BY s"
    };
    private static final String[] LEGACY_LIVE_TOP_QUERIES = {
            "SELECT * FROM {t}",
            "SELECT v, ts, s FROM {t} WHERE s IS NULL",
            "SELECT v, ts, s FROM {t} WHERE s = 'y'",
            "SELECT v, ts, s FROM {t} WHERE s = 'x'",
            "SELECT v, ts, s FROM {t} WHERE s IN ('x', 'y', 'a')",
            "SELECT v, ts, s, d, vc FROM {t} WHERE s = 'y' ORDER BY ts DESC",
            "SELECT v, ts, k FROM {t} WHERE k = 'a'",
            "SELECT v, ts, k FROM {t} WHERE k = 'b' ORDER BY ts DESC",
            "SELECT v, ts, s FROM {t} LATEST ON ts PARTITION BY s",
            "SELECT count() FROM {t} WHERE s = 'x'"
    };
    private static final String LEGACY_LIVE_TOP_P1_ROWS = """
            ('a', 1, '2024-01-01T00:00:00.000000Z'), ('b', 2, '2024-01-01T01:00:00.000000Z'),
            ('a', 3, '2024-01-01T02:00:00.000000Z'), ('b', 4, '2024-01-01T03:00:00.000000Z'),
            ('a', 5, '2024-01-01T04:00:00.000000Z'), ('b', 6, '2024-01-01T05:00:00.000000Z'),
            ('a', 7, '2024-01-01T06:00:00.000000Z'), ('b', 8, '2024-01-01T07:00:00.000000Z')""";
    private static final Comparator<SymRow> SYM_ROW_BY_TS = Comparator.comparing((SymRow row) -> row.day).thenComparing(row -> row.time);
    // Partition 2024-01-01 holds 12 rows, 3 row groups of 4 rows with a row group size of 4.
    // Partition 2024-01-02 keeps the first one from being the last partition, which CONVERT requires.
    private static final SymRow[] SYM_BASE_ROWS = {
            new SymRow("a", 1, "2024-01-01", "00:00"),
            new SymRow("b", 2, "2024-01-01", "01:00"),
            new SymRow(null, 3, "2024-01-01", "02:00"),
            new SymRow("a", 4, "2024-01-01", "03:00"),
            new SymRow("", 5, "2024-01-01", "04:00"),
            new SymRow("c", 6, "2024-01-01", "05:00"),
            new SymRow("a", 7, "2024-01-01", "06:00"),
            new SymRow("b", 8, "2024-01-01", "07:00"),
            new SymRow(null, 9, "2024-01-01", "08:00"),
            new SymRow("a", 10, "2024-01-01", "09:00"),
            new SymRow("", 11, "2024-01-01", "10:00"),
            new SymRow("c", 12, "2024-01-01", "11:00"),
            new SymRow("a", 99, "2024-01-02", "00:00")
    };
    // after the last row of partition 2024-01-01 (11:00): the existing rows keep their row ids
    private static final SymRow[] SYM_APPEND_ROWS = {
            new SymRow("a", 101, "2024-01-01", "11:10"),
            new SymRow(null, 102, "2024-01-01", "11:20"),
            new SymRow("d", 103, "2024-01-01", "11:30"),
            new SymRow("", 104, "2024-01-01", "11:40")
    };
    // into the first row group and later ones: every later row of partition 2024-01-01 moves to a new row id
    private static final SymRow[] SYM_MERGE_ROWS = {
            new SymRow("a", 101, "2024-01-01", "00:30"),
            new SymRow(null, 102, "2024-01-01", "04:30"),
            new SymRow("d", 103, "2024-01-01", "06:30"),
            new SymRow("", 104, "2024-01-01", "09:30")
    };
    // Two parquet partitions for the two-partition tests: 2024-01-01 holds the rows of partition
    // 2024-01-01 in SYM_BASE_ROWS, 2024-01-02 the same rows with v + 20, and 2024-01-03 keeps
    // 2024-01-02 from being the last partition, which CONVERT requires.
    private static final SymRow[] SYM_FIRST_DAY_ROWS = Arrays.copyOf(SYM_BASE_ROWS, 12);
    private static final SymRow[] SYM_SECOND_DAY_ROWS = Arrays.stream(SYM_FIRST_DAY_ROWS)
            .map(row -> new SymRow(row.s, row.v + 20, "2024-01-02", row.time))
            .toArray(SymRow[]::new);
    private static final SymRow[] SYM_LAST_DAY_ROWS = {new SymRow("a", 99, "2024-01-03", "00:00")};
    // one row into the 04:30 gap of each of 2024-01-01 and 2024-01-02: both partitions merge
    private static final SymRow[] SYM_TWO_DAY_MERGE_ROWS = {
            new SymRow("a", 101, "2024-01-01", "04:30"),
            new SymRow("a", 121, "2024-01-02", "04:30")
    };
    // the rows of partition 2024-01-01 in SYM_BASE_ROWS: the partition the attach tests copy from table src
    private static final SymRow[] SYM_ATTACHED_ROWS = Arrays.copyOf(SYM_BASE_ROWS, 12);
    // partition 2024-01-02 of table pt, which attaches 2024-01-01 from table src: its symbols, in the order
    // SYM_ATTACHED_ROWS first uses them, take the keys the copied s.d holds
    private static final SymRow[] SYM_ATTACH_TARGET_ROWS = {
            new SymRow("a", 91, "2024-01-02", "01:00"),
            new SymRow("b", 92, "2024-01-02", "02:00"),
            new SymRow("", 93, "2024-01-02", "03:00"),
            new SymRow("c", 94, "2024-01-02", "04:00")
    };
    private static final String[] ATTACH_INDEX_DEFINITIONS = {"INDEX", "INDEX CAPACITY 2", "INDEX TYPE POSTING", "INDEX TYPE POSTING INCLUDE (v)"};
    // column s as a whole word of a query, see renameSymbolColumn()
    private static final Pattern SYMBOL_COLUMN_S = Pattern.compile("\\bs\\b");
    // the columns of the failure tests added after 5 of 8 rows of partition 2024-01-01
    private static final String[] CONVERT_FAILURE_COLUMNS = {"s", "bt", "st"};
    // one row in each of 300 new partitions: the next _txn record outgrows the _txn file
    private static final String CONVERT_FAILURE_PARTITIONS_INSERT = "INSERT INTO {t} (v, ts) SELECT (1_000 + x)::INT, dateadd('d', x::INT, '2024-01-02T12:00:00.000000Z'::TIMESTAMP) FROM long_sequence(300)";
    // the queries over partition 2024-01-01 that a failed CONVERT TO NATIVE must leave as they were
    private static final String[] CONVERT_FAILURE_QUERIES = {
            "SELECT * FROM {t} WHERE ts IN '2024-01-01'",
            "SELECT v, ts, s FROM {t} WHERE s = 'x' AND ts IN '2024-01-01'",
            "SELECT v, ts, s FROM {t} WHERE s IS NULL AND ts IN '2024-01-01'",
            "SELECT v, ts, s FROM {t} WHERE s IN ('x', 'a') AND ts IN '2024-01-01'",
            "SELECT v, ts, s FROM {t} WHERE ts IN '2024-01-01' LATEST ON ts PARTITION BY s"
    };
    private static final String[] STALE_FOOTER_TOP_QUERIES = {"SELECT * FROM {t} ORDER BY ts"};
    // the error of an index query on a parquet partition whose index misses the rows of a stale column top
    private static final String STALE_PARQUET_INDEX_ERROR = "index does not cover parquet partition data";
    private static final String[] LEGACY_ABSENT_NATIVE_QUERIES = {
            "SELECT * FROM {t}",
            "SELECT v, ts, s, d FROM {t} WHERE s = 'x'",
            "SELECT v, ts, s FROM {t} WHERE s = 'z'",
            "SELECT v, ts, s FROM {t} WHERE s IS NULL",
            "SELECT v, ts, s FROM {t} WHERE s IN ('x', 'a')",
            "SELECT v, ts, s FROM {t} WHERE s != 'x'",
            "SELECT v, ts, s FROM {t} WHERE s = 'x' ORDER BY ts DESC",
            "SELECT v, ts, s FROM {t} LATEST ON ts PARTITION BY s",
            "SELECT v, ts, s FROM {t} WHERE s = 'x' LATEST ON ts PARTITION BY s",
            "SELECT count() FROM {t} WHERE s = 'x'"
    };
    private static final String[] STALE_INDEX_QUERIES = {
            "SELECT s, v, ts FROM pt WHERE s = 'a' AND ts IN '2024-01-01'",
            "SELECT s, v, ts FROM pt WHERE s IS NULL AND ts IN '2024-01-01'",
            "SELECT s, v, ts FROM pt WHERE s = '' AND ts IN '2024-01-01'",
            "SELECT s, v, ts FROM pt WHERE s = 'd' AND ts IN '2024-01-01'",
            "SELECT s, v, ts FROM pt WHERE s IN ('a', 'b') AND ts IN '2024-01-01' ORDER BY ts",
            "SELECT s, v, ts FROM pt WHERE s = 'a' AND ts IN '2024-01-01' ORDER BY ts DESC",
            "SELECT s, v, ts FROM pt LATEST ON ts PARTITION BY s",
            "SELECT s, v, ts FROM pt WHERE s = 'b' AND ts IN '2024-01-01' LATEST ON ts PARTITION BY s"
    };
    private final SCSequence eventSubSequence = new SCSequence();

    @Test
    public void testCanSkipRowGroupSurvivesConcurrentO3Merge() throws Exception {
        // Pin a reader on a background thread and loop canSkipRowGroup
        // against its held ParquetMetaFileReader while the main thread
        // triggers an O3 merge that appends a new _pm footer. The pinned
        // reader's mmap still points at the pre-merge bytes, so the loop
        // must keep returning consistent results with no crash.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);

        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE x (a INT, ts TIMESTAMP)
                            TIMESTAMP(ts) PARTITION BY DAY WAL
                            """
            );
            execute(
                    """
                            INSERT INTO x(a, ts) VALUES
                            (1,  '2020-01-01T00:00:00.000Z'),
                            (2,  '2020-01-01T01:00:00.000Z'),
                            (3,  '2020-01-01T02:00:00.000Z'),
                            (4,  '2020-01-01T03:00:00.000Z'),
                            (5,  '2020-01-01T04:00:00.000Z'),
                            (6,  '2020-01-01T05:00:00.000Z'),
                            (7,  '2020-01-01T06:00:00.000Z'),
                            (8,  '2020-01-01T07:00:00.000Z'),
                            (9,  '2020-01-01T08:00:00.000Z'),
                            (10, '2020-01-01T09:00:00.000Z'),
                            (11, '2020-01-01T10:00:00.000Z'),
                            (12, '2020-01-01T11:00:00.000Z')
                            """
            );
            execute("INSERT INTO x(a, ts) VALUES (99, '2020-01-02T00:00:00.000Z')");
            drainWalQueue();

            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();

            final AtomicReference<Throwable> bgError = new AtomicReference<>();
            final AtomicLong iterations = new AtomicLong();
            final AtomicBoolean stop = new AtomicBoolean();
            final CountDownLatch started = new CountDownLatch(1);

            Thread bg = new Thread(() -> {
                try (
                        TableReader reader = engine.getReader("x");
                        DirectLongList emptyFilters = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT)
                ) {
                    int parquetIdx = findParquetPartitionIndex(reader);
                    if (parquetIdx < 0) {
                        throw new IllegalStateException("no parquet partition");
                    }
                    reader.openPartition(parquetIdx);
                    ParquetMetaFileReader meta = reader
                            .getAndInitParquetPartitionDecoder(parquetIdx)
                            .metadata();
                    int rgCount = meta.getRowGroupCount();
                    if (rgCount < 2) {
                        throw new IllegalStateException("expected >= 2 row groups, got " + rgCount);
                    }
                    started.countDown();
                    while (!stop.get()) {
                        for (int i = 0; i < rgCount; i++) {
                            boolean canSkip = meta.canSkipRowGroup(i, emptyFilters, 0);
                            if (canSkip) {
                                throw new IllegalStateException("empty filter list must never skip");
                            }
                        }
                        iterations.incrementAndGet();
                    }
                } catch (Throwable e) {
                    bgError.set(e);
                } finally {
                    started.countDown();
                }
            }, "parquet-meta-canskip-loop");
            bg.setDaemon(true);
            bg.start();

            Assert.assertTrue("background thread failed to start", started.await(10, TimeUnit.SECONDS));
            Assert.assertNull("background thread threw before main work", bgError.get());

            // O3 insert + drain triggers the merge that appends a new _pm
            // footer on disk. The pinned reader above keeps resolving the
            // pre-merge snapshot.
            execute(
                    """
                            INSERT INTO x(a, ts) VALUES
                            (50, '2020-01-01T00:30:00.000Z'),
                            (51, '2020-01-01T01:30:00.000Z')
                            """
            );
            drainWalQueue();

            // Give the loop time to iterate across the merge boundary.
            long target = iterations.get() + 200;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (iterations.get() < target && bgError.get() == null && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }

            stop.set(true);
            bg.join(30_000);
            Assert.assertFalse("background thread did not stop", bg.isAlive());
            Assert.assertNull("background thread threw: " + bgError.get(), bgError.get());
            Assert.assertTrue("background should have iterated", iterations.get() > 0);
        });
    }

    @Test
    public void testConcurrentReaderSurvivesFailedInPlaceUpdate() throws Exception {
        // Failed-update companion to testCanSkipRowGroupSurvivesConcurrentO3Merge:
        // a pinned reader must keep working across a failed in-place update. The
        // failed update writes a footer past the committed head but never patches
        // the header (commitParquetMeta runs only after the index build) and never
        // truncates, so the reader's mapped [0, header) is untouched. A guard
        // against disturbing a live reader, not a SIGBUS repro -- the no-truncate
        // design makes that structurally unreachable.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);

        final AtomicBoolean armed = new AtomicBoolean(false);
        final AtomicInteger openROCount = new AtomicInteger(0);
        final FilesFacade dodgyFacade = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                // Fail the 2nd data.parquet openRO (the mapRO inside updateParquetIndexes).
                if (armed.get() && Utf8s.endsWithAscii(name, "data.parquet")) {
                    if (openROCount.incrementAndGet() == 2) {
                        return -1;
                    }
                }
                return super.openRO(name);
            }
        };

        assertMemoryLeak(dodgyFacade, () -> {
            execute(
                    """
                            CREATE TABLE x (a INT, ts TIMESTAMP)
                            TIMESTAMP(ts) PARTITION BY DAY WAL
                            """
            );
            // 3 row groups -> in-place update mode.
            execute(
                    """
                            INSERT INTO x(a, ts) VALUES
                            (1,  '2020-01-01T00:00:00.000Z'),
                            (2,  '2020-01-01T01:00:00.000Z'),
                            (3,  '2020-01-01T02:00:00.000Z'),
                            (4,  '2020-01-01T03:00:00.000Z'),
                            (5,  '2020-01-01T04:00:00.000Z'),
                            (6,  '2020-01-01T05:00:00.000Z'),
                            (7,  '2020-01-01T06:00:00.000Z'),
                            (8,  '2020-01-01T07:00:00.000Z'),
                            (9,  '2020-01-01T08:00:00.000Z'),
                            (10, '2020-01-01T09:00:00.000Z'),
                            (11, '2020-01-01T10:00:00.000Z'),
                            (12, '2020-01-01T11:00:00.000Z')
                            """
            );
            execute("INSERT INTO x(a, ts) VALUES (99, '2020-01-02T00:00:00.000Z')");
            drainWalQueue();

            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();

            final TableToken tableToken = engine.verifyTableName("x");
            final AtomicReference<Throwable> bgError = new AtomicReference<>();
            final AtomicLong iterations = new AtomicLong();
            final AtomicBoolean stop = new AtomicBoolean();
            final CountDownLatch started = new CountDownLatch(1);

            Thread bg = new Thread(() -> {
                try (
                        TableReader reader = engine.getReader("x");
                        DirectLongList emptyFilters = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT)
                ) {
                    int parquetIdx = findParquetPartitionIndex(reader);
                    if (parquetIdx < 0) {
                        throw new IllegalStateException("no parquet partition");
                    }
                    reader.openPartition(parquetIdx);
                    ParquetMetaFileReader meta = reader
                            .getAndInitParquetPartitionDecoder(parquetIdx)
                            .metadata();
                    int rgCount = meta.getRowGroupCount();
                    if (rgCount < 2) {
                        throw new IllegalStateException("expected >= 2 row groups, got " + rgCount);
                    }
                    started.countDown();
                    while (!stop.get()) {
                        for (int i = 0; i < rgCount; i++) {
                            if (meta.canSkipRowGroup(i, emptyFilters, 0)) {
                                throw new IllegalStateException("empty filter list must never skip");
                            }
                        }
                        iterations.incrementAndGet();
                    }
                } catch (Throwable e) {
                    bgError.set(e);
                } finally {
                    started.countDown();
                }
            }, "parquet-meta-canskip-loop-failed-update");
            bg.setDaemon(true);
            bg.start();

            Assert.assertTrue("background thread failed to start", started.await(10, TimeUnit.SECONDS));
            Assert.assertNull("background thread threw before main work", bgError.get());

            // Failed in-place update + rollback, concurrent with the pinned reader.
            armed.set(true);
            execute(
                    """
                            INSERT INTO x(a, ts) VALUES
                            (50, '2020-01-01T00:30:00.000Z'),
                            (51, '2020-01-01T01:30:00.000Z')
                            """
            );
            drainWalQueue();
            armed.set(false);
            Assert.assertTrue("failed update must suspend the table", engine.getTableSequencerAPI().isSuspended(tableToken));

            // Give the loop time to iterate across the failed-update boundary.
            long target = iterations.get() + 200;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (iterations.get() < target && bgError.get() == null && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }

            stop.set(true);
            bg.join(30_000);
            Assert.assertFalse("background thread did not stop", bg.isAlive());
            Assert.assertNull("background thread threw: " + bgError.get(), bgError.get());
            Assert.assertTrue("background should have iterated", iterations.get() > 0);

            // Recover and verify the data.
            execute("ALTER TABLE x RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("SELECT count() FROM x WHERE ts >= '2020-01-01' AND ts < '2020-01-02'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n14\n");
        });
    }

    @Test
    public void testIndexCursorOpenedBeforeInPlaceO3KeepsItsSnapshot() throws Exception {
        // Reproduces https://github.com/questdb/questdb/issues/7910: an in-place O3 update rebuilds
        // the SYMBOL index files under the same names, under a cursor that decodes the old footer.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);

        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(
                    """
                            INSERT INTO pt VALUES
                            ('a', 1, '2024-01-01T00:00:00.000000Z'), ('b', 2, '2024-01-01T01:00:00.000000Z'),
                            ('c', 3, '2024-01-01T02:00:00.000000Z'), ('a', 4, '2024-01-01T03:00:00.000000Z'),
                            ('b', 5, '2024-01-01T04:00:00.000000Z'), ('c', 6, '2024-01-01T05:00:00.000000Z'),
                            ('a', 7, '2024-01-01T06:00:00.000000Z'), ('b', 8, '2024-01-01T07:00:00.000000Z'),
                            ('c', 9, '2024-01-01T08:00:00.000000Z'), ('a', 10, '2024-01-01T09:00:00.000000Z'),
                            ('b', 11, '2024-01-01T10:00:00.000000Z'), ('c', 12, '2024-01-01T11:00:00.000000Z'),
                            ('a', 99, '2024-01-02T00:00:00.000000Z')
                            """
            );
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            final long nameTxn = getParquetPartitionNameTxn("pt");
            final String query = "SELECT s, v, ts FROM pt WHERE s = 'a' AND ts IN '2024-01-01'";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlanContaining("Frame Scan", "filter: s = 'a'", "intervals: ts in [2024-01-01, 2024-01-02)")
                    .assertsPlanContaining("Index forward scan on: s");
            try (RecordCursorFactory factory = select(query)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    execute("INSERT INTO pt VALUES ('a', 101, '2024-01-01T04:30:00.000000Z')");
                    drainWalQueue();
                    Assert.assertEquals(
                            "O3 merge must update the parquet partition in place",
                            nameTxn,
                            getParquetPartitionNameTxn("pt")
                    );

                    // the cursor was opened before the commit, so it must return the pre-commit 'a' rows
                    TestUtils.assertCursor(
                            """
                                    s\tv\tts
                                    a\t1\t2024-01-01T00:00:00.000000Z
                                    a\t4\t2024-01-01T03:00:00.000000Z
                                    a\t7\t2024-01-01T06:00:00.000000Z
                                    a\t10\t2024-01-01T09:00:00.000000Z
                                    """,
                            cursor,
                            factory.getMetadata(),
                            true,
                            new StringSink()
                    );
                }
            }

            // a query that starts after the commit sees the merged row
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            s\tv\tts
                            a\t1\t2024-01-01T00:00:00.000000Z
                            a\t4\t2024-01-01T03:00:00.000000Z
                            a\t101\t2024-01-01T04:30:00.000000Z
                            a\t7\t2024-01-01T06:00:00.000000Z
                            a\t10\t2024-01-01T09:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testO3MergeAfterDropColumnStampsDenseSortColumn() throws Exception {
        // A column sits BEFORE the designated timestamp, so in the converted
        // parquet the timestamp is at dense column 1. Dropping that leading
        // column and then running an O3 merge rewrites the partition with the
        // dense target schema [ts], shifting the timestamp to dense column 0.
        // The _pm sort column must follow to 0. The table's raw timestamp slot
        // stays 1 (DROP COLUMN leaves a tombstone), so reusing that slot would
        // declare an out-of-range sort column.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);

        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE x (a INT, ts TIMESTAMP)
                            TIMESTAMP(ts) PARTITION BY DAY WAL
                            """
            );
            execute(
                    """
                            INSERT INTO x(a, ts) VALUES
                            (1, '2020-01-01T00:00:00.000Z'),
                            (2, '2020-01-01T01:00:00.000Z'),
                            (3, '2020-01-01T02:00:00.000Z'),
                            (4, '2020-01-01T03:00:00.000Z'),
                            (5, '2020-01-01T04:00:00.000Z'),
                            (6, '2020-01-01T05:00:00.000Z')
                            """
            );
            execute("INSERT INTO x(a, ts) VALUES (99, '2020-01-02T00:00:00.000Z')");
            drainWalQueue();

            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();
            // Converted with the leading column present: ts is the dense column 1.
            assertParquetSortColumn("x", 1);

            execute("ALTER TABLE x DROP COLUMN a");
            drainWalQueue();

            execute(
                    """
                            INSERT INTO x(ts) VALUES
                            ('2020-01-01T00:30:00.000Z'),
                            ('2020-01-01T01:30:00.000Z')
                            """
            );
            drainWalQueue();

            // After the rewrite the dense schema is [ts]: the sort column is 0.
            assertParquetSortColumn("x", 0);
        });
    }

    @Test
    public void testO3MergeNoSchemaChangePreservesDenseSortColumn() throws Exception {
        // The leading column is dropped BEFORE conversion, so the partition is
        // already dense [ts] when it becomes parquet and the encoder writes the
        // sort column at 0. The table's raw timestamp slot is nonetheless 1 (the
        // dropped column leaves a tombstone). A later O3 merge rewrites the
        // partition with NO schema change; the rewrite must keep the dense sort
        // column 0 rather than re-stamping the stale slot 1.
        //
        // The single-row-group partition makes O3PartitionJob choose the rewrite
        // path (rowGroupCount == 1) even without a schema change, so the merge
        // runs through ParquetUpdater rather than the append path.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8);

        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE x (a INT, ts TIMESTAMP)
                            TIMESTAMP(ts) PARTITION BY DAY WAL
                            """
            );
            execute(
                    """
                            INSERT INTO x(a, ts) VALUES
                            (1, '2020-01-01T00:00:00.000Z'),
                            (2, '2020-01-01T01:00:00.000Z'),
                            (3, '2020-01-01T02:00:00.000Z'),
                            (4, '2020-01-01T03:00:00.000Z')
                            """
            );
            execute("INSERT INTO x(a, ts) VALUES (99, '2020-01-02T00:00:00.000Z')");
            drainWalQueue();

            // Drop the leading column BEFORE conversion: the partition becomes
            // dense [ts] when encoded.
            execute("ALTER TABLE x DROP COLUMN a");
            drainWalQueue();

            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();
            // The encoder already writes the dense sort column 0.
            assertParquetSortColumn("x", 0);

            // O3 merge with no schema change rewrites the single-row-group partition.
            execute(
                    """
                            INSERT INTO x(ts) VALUES
                            ('2020-01-01T00:30:00.000Z'),
                            ('2020-01-01T01:30:00.000Z')
                            """
            );
            drainWalQueue();

            // Still the dense sort column 0, not the stale raw slot 1.
            assertParquetSortColumn("x", 0);
        });
    }

    @Test
    public void testO3MergePreservesAddColumnSchemaInPm() throws Exception {
        // ADD COLUMN fires AFTER the partition is already parquet. On the
        // subsequent O3 merge, the target-schema loop in O3PartitionJob
        // must emit a null column chunk for the added column so the
        // merged _pm carries the evolved column count.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);

        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE x (a INT, ts TIMESTAMP)
                            TIMESTAMP(ts) PARTITION BY DAY WAL
                            """
            );
            execute(
                    """
                            INSERT INTO x(a, ts) VALUES
                            (1, '2020-01-01T00:00:00.000Z'),
                            (2, '2020-01-01T01:00:00.000Z'),
                            (3, '2020-01-01T02:00:00.000Z'),
                            (4, '2020-01-01T03:00:00.000Z'),
                            (5, '2020-01-01T04:00:00.000Z'),
                            (6, '2020-01-01T05:00:00.000Z')
                            """
            );
            execute("INSERT INTO x(a, ts) VALUES (99, '2020-01-02T00:00:00.000Z')");
            drainWalQueue();

            // Convert BEFORE adding the column so the parquet file is
            // written with only (a, ts).
            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();
            assertParquetColumnCount(2);

            execute("ALTER TABLE x ADD COLUMN newcol DOUBLE");
            drainWalQueue();

            // O3 insert with the new column present triggers a merge that
            // must emit a null column chunk into the existing row groups.
            execute(
                    """
                            INSERT INTO x(a, newcol, ts) VALUES
                            (50, 7.5, '2020-01-01T00:30:00.000Z'),
                            (51, 8.5, '2020-01-01T01:30:00.000Z')
                            """
            );
            drainWalQueue();

            assertParquetColumnCount(3);
        });
    }

    @Test
    public void testO3MergePreservesDropColumnSchemaInPm() throws Exception {
        // DROP COLUMN fires AFTER the partition is already parquet. On the
        // subsequent O3 merge, the target-schema loop in O3PartitionJob
        // skips the dropped column (colType < 0), so the merged _pm
        // carries the reduced column count.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);

        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE x (a INT, b INT, ts TIMESTAMP)
                            TIMESTAMP(ts) PARTITION BY DAY WAL
                            """
            );
            execute(
                    """
                            INSERT INTO x(a, b, ts) VALUES
                            (1, 100, '2020-01-01T00:00:00.000Z'),
                            (2, 101, '2020-01-01T01:00:00.000Z'),
                            (3, 102, '2020-01-01T02:00:00.000Z'),
                            (4, 103, '2020-01-01T03:00:00.000Z'),
                            (5, 104, '2020-01-01T04:00:00.000Z'),
                            (6, 105, '2020-01-01T05:00:00.000Z')
                            """
            );
            execute("INSERT INTO x(a, b, ts) VALUES (99, 999, '2020-01-02T00:00:00.000Z')");
            drainWalQueue();

            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();
            assertParquetColumnCount(3);

            execute("ALTER TABLE x DROP COLUMN b");
            drainWalQueue();

            execute(
                    """
                            INSERT INTO x(a, ts) VALUES
                            (50, '2020-01-01T00:30:00.000Z'),
                            (51, '2020-01-01T01:30:00.000Z')
                            """
            );
            drainWalQueue();

            assertParquetColumnCount(2);
        });
    }

    @Test
    public void testStaleReaderSurvivesO3MergeWithColumnTops() throws Exception {
        // Force the in-place update path to be the default by making rewrite
        // thresholds permissive. The merge must stay append-only even though
        // the parquet snapshot itself changes.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);

        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE x (a INT, ts TIMESTAMP)
                            TIMESTAMP(ts) PARTITION BY DAY WAL
                            """
            );
            // 12 rows over day 2020-01-01 → 3 row groups of 4 (rowGroupSize=4)
            // ensures the partition has rowGroupCount > 1, so the merge does
            // not fall through to the single-row-group rewrite branch.
            execute(
                    """
                            INSERT INTO x(a, ts) VALUES
                            (1,  '2020-01-01T00:00:00.000Z'),
                            (2,  '2020-01-01T01:00:00.000Z'),
                            (3,  '2020-01-01T02:00:00.000Z'),
                            (4,  '2020-01-01T03:00:00.000Z'),
                            (5,  '2020-01-01T04:00:00.000Z'),
                            (6,  '2020-01-01T05:00:00.000Z'),
                            (7,  '2020-01-01T06:00:00.000Z'),
                            (8,  '2020-01-01T07:00:00.000Z'),
                            (9,  '2020-01-01T08:00:00.000Z'),
                            (10, '2020-01-01T09:00:00.000Z'),
                            (11, '2020-01-01T10:00:00.000Z'),
                            (12, '2020-01-01T11:00:00.000Z')
                            """
            );
            // Insert into next day so 2020-01-01 is no longer the active
            // (last) partition, which is required for CONVERT TO PARQUET.
            execute("INSERT INTO x(a, ts) VALUES (99, '2020-01-02T00:00:00.000Z')");
            drainWalQueue();

            // ALTER TABLE ADD COLUMN gives the new column a non-zero native
            // column top on the existing partition. Converting to parquet must
            // materialize that null prefix into the parquet chunks and publish
            // an `_pm` snapshot with normalized top metadata.
            execute("ALTER TABLE x ADD COLUMN newcol DOUBLE");
            drainWalQueue();

            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            drainWalQueue();

            // Acquire a reader and pin it across the corrupting merge. The
            // reader holds a scoreboard reference at the pre-merge txn, so
            // even if the writer queues the previous partition directory for
            // purge, the on-disk bytes survive long enough for us to re-open
            // the partition through this reader's stale snapshot.
            try (TableReader staleReader = getReader("x")) {
                int parquetIdx = findParquetPartitionIndex(staleReader);
                Assert.assertTrue("expected a parquet partition", parquetIdx >= 0);

                final long sizeBefore = staleReader.openPartition(parquetIdx);
                Assert.assertTrue("partition should have rows", sizeBefore > 0);

                // O3 insert into the parquet partition with values for the
                // newly-added column. The merge publishes a new footer snapshot
                // while leaving the old bytes intact for the stale reader.
                execute(
                        """
                                INSERT INTO x(a, newcol, ts) VALUES
                                (50, 7.5, '2020-01-01T00:30:00.000Z'),
                                (51, 8.5, '2020-01-01T01:30:00.000Z')
                                """
                );
                drainWalQueue();

                // Re-open the parquet partition through the held reader
                // without refreshing its txn snapshot. The stale reader must
                // keep reading the pre-merge `_pm` snapshot even though a fresh
                // footer has been appended for the committed state.
                staleReader.closePartitionByIndex(parquetIdx);
                final long sizeAfter = staleReader.openPartition(parquetIdx);
                Assert.assertEquals(
                        "stale snapshot should resolve to the same partition row count",
                        sizeBefore,
                        sizeAfter
                );
            }

            // A fresh reader sees the post-merge state with the new rows
            // merged in.
            assertQuery("SELECT count() FROM x WHERE ts >= '2020-01-01' AND ts < '2020-01-02'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n14\n");
            assertQuery("SELECT a, newcol, ts FROM x ORDER BY ts, a")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            a\tnewcol\tts
                            1\tnull\t2020-01-01T00:00:00.000000Z
                            50\t7.5\t2020-01-01T00:30:00.000000Z
                            2\tnull\t2020-01-01T01:00:00.000000Z
                            51\t8.5\t2020-01-01T01:30:00.000000Z
                            3\tnull\t2020-01-01T02:00:00.000000Z
                            4\tnull\t2020-01-01T03:00:00.000000Z
                            5\tnull\t2020-01-01T04:00:00.000000Z
                            6\tnull\t2020-01-01T05:00:00.000000Z
                            7\tnull\t2020-01-01T06:00:00.000000Z
                            8\tnull\t2020-01-01T07:00:00.000000Z
                            9\tnull\t2020-01-01T08:00:00.000000Z
                            10\tnull\t2020-01-01T09:00:00.000000Z
                            11\tnull\t2020-01-01T10:00:00.000000Z
                            12\tnull\t2020-01-01T11:00:00.000000Z
                            99\tnull\t2020-01-02T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testAppendBoundaryTimestamp() throws Exception {
        // An O3 row at exactly the partition max timestamp takes the merge path, one microsecond later
        // it takes the append path. A cursor opened before each commit keeps its snapshot.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            createIndexedParquetTable("INDEX", "TIMESTAMP");
            final String sql = "SELECT s, v, ts FROM pt WHERE s = 'c' AND ts IN '2024-01-01'";
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                execute("INSERT INTO pt (s, v, ts) VALUES ('c', 201, '2024-01-01T11:00:00.000000Z')");
                drainWalQueue();
                assertStaleCursor(
                        "at max",
                        """
                                s\tv\tts
                                c\t6\t2024-01-01T05:00:00.000000Z
                                c\t12\t2024-01-01T11:00:00.000000Z
                                """,
                        factory,
                        cursor
                );
            }

            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                execute("INSERT INTO pt (s, v, ts) VALUES ('c', 202, '2024-01-01T11:00:00.000001Z')");
                drainWalQueue();
                // the merge at the max timestamp keeps the existing row first
                assertStaleCursor(
                        "max + 1us",
                        """
                                s\tv\tts
                                c\t6\t2024-01-01T05:00:00.000000Z
                                c\t12\t2024-01-01T11:00:00.000000Z
                                c\t201\t2024-01-01T11:00:00.000000Z
                                """,
                        factory,
                        cursor
                );
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            s\tv\tts
                            c\t6\t2024-01-01T05:00:00.000000Z
                            c\t12\t2024-01-01T11:00:00.000000Z
                            c\t201\t2024-01-01T11:00:00.000000Z
                            c\t202\t2024-01-01T11:00:00.000001Z
                            """);
        });
    }

    @Test
    public void testAppendBoundaryTimestampDedupUpsert() throws Exception {
        // Under DEDUP an O3 row at the max timestamp replaces the values of the existing row there,
        // so it takes the merge path even though it adds no row. A cursor opened before the commit keeps
        // its snapshot.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts)");
            execute(symRowsInsert(SYM_BASE_ROWS));
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
            final String sql = "SELECT s, v, ts FROM pt WHERE s = 'c' AND ts IN '2024-01-01'";
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                execute("INSERT INTO pt (s, v, ts) VALUES ('x', 12, '2024-01-01T11:00:00.000000Z')");
                drainWalQueue();
                assertStaleCursor(
                        "dedup upsert",
                        """
                                s\tv\tts
                                c\t6\t2024-01-01T05:00:00.000000Z
                                c\t12\t2024-01-01T11:00:00.000000Z
                                """,
                        factory,
                        cursor
                );
            }
            Assert.assertEquals(partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            s\tv\tts
                            c\t6\t2024-01-01T05:00:00.000000Z
                            """);
            assertQuery("SELECT s, v, ts FROM pt WHERE s = 'x'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            s\tv\tts
                            x\t12\t2024-01-01T11:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testInPlaceColumnTopShapesBitmap() throws Exception {
        assertInPlaceColumnTopShapes("");
    }

    @Test
    public void testInPlaceColumnTopShapesBitmapCapacity2() throws Exception {
        assertInPlaceColumnTopShapes("CAPACITY 2");
    }

    @Test
    public void testInPlaceColumnTopShapesPosting() throws Exception {
        assertInPlaceColumnTopShapes("TYPE POSTING");
    }

    @Test
    public void testInPlaceColumnTopShapesPostingCovering() throws Exception {
        assertInPlaceColumnTopShapes("TYPE POSTING INCLUDE (d, vc)");
    }

    @Test
    public void testInPlaceColumnTopFirstAndLastRowId() throws Exception {
        // Partition 2024-01-01 holds rows on the hour from 01:00. The O3 row lands at the first row id
        // (00:30, with s NULL: an all-NULL column) or after the last one (with s 'x'). With 8 rows the
        // update runs in place. With 1 row the partition has a single row group, which the update
        // rewrites into a new directory: that path gives top 0 as well.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (int p1RowCount : new int[]{8, 1}) {
                for (ColumnTopShape shape : new ColumnTopShape[]{ColumnTopShape.ABSENT, ColumnTopShape.AT_ROW_COUNT}) {
                    for (boolean isFirstRowId : new boolean[]{true, false}) {
                        final String context = p1RowCount + " rows, " + shape + (isFirstRowId ? ", first row id" : ", last row id");
                        execute("DROP TABLE IF EXISTS pt");
                        execute("DROP TABLE IF EXISTS tw");
                        final StringSink p1Rows = new StringSink();
                        final StringSink p1NullRows = new StringSink();
                        for (int v = 1; v <= p1RowCount; v++) {
                            final String timestamp = "2024-01-01T0" + v + ":00:00.000000Z";
                            p1Rows.put(v > 1 ? ", " : "").put('(').put(v).put(", '").put(timestamp).put("')");
                            p1NullRows.put(v).put('\t').put(timestamp).put("\t\n");
                        }
                        createColumnTopShapeTable("pt", shape, "", "WAL", p1Rows.toString(), true);
                        createColumnTopShapeTable("tw", shape, "", "WAL", p1Rows.toString(), false);
                        // CONVERT TO PARQUET writes the rows of the top as NULLs
                        Assert.assertEquals(context, 0, getColumnTop("pt", 0, "s"));
                        final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
                        final String lastTimestamp = "2024-01-01T0" + (p1RowCount + 1) + ":00:00.000000Z";
                        final String o3Row = isFirstRowId
                                ? columnTopShapeRow(101, "2024-01-01T00:30:00.000000Z", null)
                                : columnTopShapeRow(101, lastTimestamp, "x");
                        execute(columnTopShapeInsert("pt", o3Row));
                        execute(columnTopShapeInsert("tw", o3Row));
                        drainWalQueue();
                        Assert.assertEquals(context, p1RowCount > 1, partitionNameTxn == getParquetPartitionNameTxn("pt", 0));
                        assertColumnTopsZero(context);
                        assertQuery("SELECT v, ts, s FROM pt WHERE s IS NULL AND ts IN '2024-01-01'")
                                .noLeakCheck()
                                .timestamp("ts")
                                .returns("v\tts\ts\n" + (isFirstRowId ? "101\t2024-01-01T00:30:00.000000Z\t\n" : "") + p1NullRows);
                        assertQuery("SELECT v, ts, s FROM pt WHERE s = 'x'")
                                .noLeakCheck()
                                .timestamp("ts")
                                .returns("v\tts\ts\n" + (isFirstRowId ? "" : "101\t" + lastTimestamp + "\tx\n"));
                        assertColumnTopShapeQueriesMatchTwin(context);
                        execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                        drainWalQueue();
                        assertColumnTopShapeQueriesMatchTwin(context + ", native");
                    }
                }
            }
        });
    }

    @Test
    public void testParquetRewriteKeepsCoveredValuesOfNameTxnZero() throws Exception {
        // In the ZERO shape s is the first column added to the empty table: its column name txn is 0.
        // With 1 row, partition 2024-01-01 is a single row group, so the O3 commit rewrites it into a
        // new directory and links the covering index of s there. The covered columns then read what
        // the native twin reads, before and after CONVERT TO NATIVE.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                final String p1Row = "(1, '2024-01-01T01:00:00.000000Z')";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS tw");
                createColumnTopShapeTable("pt", ColumnTopShape.ZERO, "TYPE POSTING INCLUDE (d, vc)", walMode, p1Row, true);
                createColumnTopShapeTable("tw", ColumnTopShape.ZERO, "TYPE POSTING INCLUDE (d, vc)", walMode, p1Row, false);
                Assert.assertEquals(walMode, 0, getColumnNameTxn("pt", 0, "s"));
                final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
                final String o3Rows = columnTopShapeInsert("{t}",
                        columnTopShapeRow(101, "2024-01-01T00:30:00.000000Z", "x"),
                        columnTopShapeRow(102, "2024-01-01T02:00:00.000000Z", "x")
                );
                execute(o3Rows.replace("{t}", "pt"));
                execute(o3Rows.replace("{t}", "tw"));
                drainWalQueue();
                Assert.assertNotEquals(walMode, partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
                assertQuery("SELECT ts, s, d, vc FROM pt WHERE s = 'x'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .timestamp("ts")
                        .withPlanContaining("CoveringIndex on: s with: ts, d, vc")
                        .withBatchPlanContaining("Index Scan", "covering index: s")
                        .returns("""
                                ts\ts\td\tvc
                                2024-01-01T00:30:00.000000Z\tx\t101.5\tvc101
                                2024-01-01T02:00:00.000000Z\tx\t102.5\tvc102
                                """);
                assertQueriesMatchTwin("pt", walMode + ", rewritten", COLUMN_TOP_SHAPE_COVERED_QUERIES);
                execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                drainWalQueue();
                assertColumnTopShapeQueriesMatchTwin(walMode + ", native");
                assertQueriesMatchTwin("pt", walMode + ", native", COLUMN_TOP_SHAPE_COVERED_QUERIES);
            }
        });
    }

    @Test
    public void testInPlaceColumnTopTwoPartitionsOneCommitWorkerPool() throws Exception {
        // s and the other columns are added while 2024-01-02 is the last partition: their top is -1 on
        // 2024-01-01 and the row count on 2024-01-02. CONVERT TO PARQUET writes the rows of the tops as
        // NULLs, top 0. One non-WAL commit, run by a worker pool, merges a row into the first parquet
        // partition and appends a row to the second. Both keep top 0.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String table : new String[]{"pt", "tw"}) {
                execute("CREATE TABLE " + table + " (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO " + table + " (v, ts) VALUES " + COLUMN_TOP_SHAPE_P1_ROWS);
                execute("INSERT INTO " + table + " (v, ts) VALUES " + COLUMN_TOP_SHAPE_P1_ROWS.replace("2024-01-01", "2024-01-02"));
                addColumnTopShapeColumns(table, "");
                execute(columnTopShapeInsert(table, columnTopShapeRow(100, "2024-01-03T00:00:00.000000Z", "a")));
            }
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            Assert.assertEquals(0, getColumnTop("pt", 0, "s"));
            Assert.assertEquals(0, getColumnTop("pt", 1, "s"));
            final long firstDayNameTxn = getParquetPartitionNameTxn("pt", 0);
            final long secondDayNameTxn = getParquetPartitionNameTxn("pt", 1);
            final String o3Insert = columnTopShapeInsert(
                    "pt",
                    columnTopShapeRow(101, "2024-01-01T04:30:00.000000Z", "x"),
                    columnTopShapeRow(102, "2024-01-02T08:30:00.000000Z", "x")
            );
            final WorkerPool pool = new TestWorkerPool(2);
            try {
                WorkerPoolUtils.setupWriterJobs(pool, engine);
                pool.start(LOG);
                execute(o3Insert);
                execute(o3Insert.replace("INSERT INTO pt ", "INSERT INTO tw "));
            } finally {
                pool.halt();
            }
            Assert.assertEquals(firstDayNameTxn, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(secondDayNameTxn, getParquetPartitionNameTxn("pt", 1));
            for (int partitionIndex = 0; partitionIndex < 2; partitionIndex++) {
                for (String column : COLUMN_TOP_SHAPE_COLUMN_NAMES) {
                    Assert.assertEquals("partition " + partitionIndex + ", column " + column, 0, getColumnTop("pt", partitionIndex, column));
                }
            }
            assertQuery("SELECT v, ts, s FROM pt WHERE s = 'x'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts\ts
                            101\t2024-01-01T04:30:00.000000Z\tx
                            102\t2024-01-02T08:30:00.000000Z\tx
                            """);
            assertColumnTopShapeQueriesMatchTwin("two partitions");
            execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01', '2024-01-02'");
            assertColumnTopShapeQueriesMatchTwin("two partitions, native");
        });
    }

    @Test
    public void testInPlaceColumnTopRepairSurvivesRestart() throws Exception {
        // The first in-place commit into a partition with top -1 rebuilds the index of s under its own txn
        // and zeroes the tops. Both survive a writer and reader restart. The next in-order commit rebuilds
        // the index again under its own txn, and leaves the s.k and s.v of the first one as they are.
        setInPlaceParquetO3Properties();
        final LiveIndexTruncateCounter ff = new LiveIndexTruncateCounter();
        assertMemoryLeak(ff, () -> {
            createColumnTopShapeTable("pt", ColumnTopShape.ABSENT, "", "WAL", COLUMN_TOP_SHAPE_P1_ROWS, true);
            createColumnTopShapeTable("tw", ColumnTopShape.ABSENT, "", "WAL", COLUMN_TOP_SHAPE_P1_ROWS, false);
            final long columnNameTxn = getColumnNameTxn("pt", 0, "s");
            final long txnBefore = getTableTxn("pt");
            final String mergeRow = columnTopShapeRow(101, "2024-01-01T04:30:00.000000Z", "x");
            execute(columnTopShapeInsert("pt", mergeRow));
            execute(columnTopShapeInsert("tw", mergeRow));
            drainWalQueue();
            // the in-place commit names the new version of the index after the txn it commits over
            Assert.assertNotEquals(columnNameTxn, txnBefore);
            Assert.assertEquals(txnBefore, getColumnNameTxn("pt", 0, "s"));
            Assert.assertTrue(isIndexKeyFilePresent("pt", 0, IndexType.BITMAP, txnBefore));

            engine.releaseAllWriters();
            engine.releaseAllReaders();
            assertColumnTopsZero("after restart");
            Assert.assertEquals(txnBefore, getColumnNameTxn("pt", 0, "s"));
            assertColumnTopShapeQueriesMatchTwin("after restart");

            final String nameTxnSuffix = "." + txnBefore;
            try (Path path = new Path()) {
                setPartitionPath("pt", 0, path);
                ff.track(path.toString(), "s.k" + nameTxnSuffix, "s.v" + nameTxnSuffix);
            }
            final long appendTxnBefore = getTableTxn("pt");
            final String appendRow = columnTopShapeRow(102, "2024-01-01T08:30:00.000000Z", "x");
            execute(columnTopShapeInsert("pt", appendRow));
            execute(columnTopShapeInsert("tw", appendRow));
            drainWalQueue();
            Assert.assertEquals(appendTxnBefore, getColumnNameTxn("pt", 0, "s"));
            Assert.assertTrue(isIndexKeyFilePresent("pt", 0, IndexType.BITMAP, appendTxnBefore));
            // the rebuild never opens the files of the committed version for write
            Assert.assertEquals(0, ff.getOpenCount("s.k" + nameTxnSuffix));
            Assert.assertEquals(0, ff.getOpenCount("s.v" + nameTxnSuffix));
            assertQuery("SELECT v, ts, s FROM pt WHERE s = 'x'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts\ts
                            101\t2024-01-01T04:30:00.000000Z\tx
                            102\t2024-01-01T08:30:00.000000Z\tx
                            """);
            assertColumnTopShapeQueriesMatchTwin("after append");
        });
    }

    @Test
    public void testInPlaceColumnTopTxnCommitFailureRollback() throws Exception {
        // Non-WAL, s added after partition 2024-01-01 had its rows, which CONVERT TO PARQUET writes as
        // NULLs, top 0: the _cv commit of the O3 update lands, the _txn commit fails. rollback() restores
        // the committed state, and the retry commits.
        setInPlaceParquetO3Properties();
        final TxnExtendFailingFacade ff = new TxnExtendFailingFacade("pt");
        final StringSink o3Rows = new StringSink();
        o3Rows.put(columnTopShapeRow(101, "2024-01-01T04:30:00.000000Z", "x"));
        // one row in each of 150 new partitions: the partition table, about 5 KB, outgrows the first 4 KB of the
        // _txn file, see TxnExtendFailingFacade. The last comparison with the twin reads every partition of both
        // tables at once, and 300 partitions of 21 columns would open more files than the JVM allows on macOS
        for (int i = 0; i < 150; i++) {
            o3Rows.put(", ").put(columnTopShapeRow(1_000 + i, LocalDate.of(2024, 1, 3).plusDays(i) + "T00:00:00.000000Z", "z"));
        }
        assertMemoryLeak(ff, () -> {
            createColumnTopShapeTable("pt", ColumnTopShape.ABSENT, "", "BYPASS WAL", COLUMN_TOP_SHAPE_P1_ROWS, true);
            createColumnTopShapeTable("tw", ColumnTopShape.ABSENT, "", "BYPASS WAL", COLUMN_TOP_SHAPE_P1_ROWS, false);
            final long columnVersionBefore;
            try (TableReader reader = getReader("pt")) {
                columnVersionBefore = reader.getTxFile().getColumnVersion();
            }
            try (
                    RecordCursorFactory factory = select(COLUMN_TOP_SHAPE_NULL_SQL);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                ff.isArmed.set(true);
                assertExceptionNoLeakCheck(columnTopShapeInsert("pt", o3Rows.toString()), -1, "No space left");
                Assert.assertFalse(ff.isArmed.get());
                Assert.assertEquals(columnVersionBefore, readColumnVersionFileVersion("pt"));
                engine.releaseInactive();
                Assert.assertEquals(0, getColumnTop("pt", 0, "s"));
                Assert.assertEquals(0, getColumnTop("pt", 0, "d"));
                assertQuery(COLUMN_TOP_SHAPE_NULL_SQL)
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(COLUMN_TOP_SHAPE_P1_NULL_ROWS);
                assertColumnTopShapeQueriesMatchTwin("after the failed commit");

                execute(columnTopShapeInsert("pt", o3Rows.toString()));
                execute(columnTopShapeInsert("tw", o3Rows.toString()));
                assertStaleCursor("after the retry", COLUMN_TOP_SHAPE_P1_NULL_ROWS, factory, cursor);
            }
            assertColumnTopsZero("after the retry");
            assertQuery("SELECT v, ts, s FROM pt WHERE s = 'x'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts\ts
                            101\t2024-01-01T04:30:00.000000Z\tx
                            """);
            assertColumnTopShapeQueriesMatchTwin("after the retry");
        });
    }

    @Test
    public void testInPlaceColumnTopDedupSkip() throws Exception {
        // DEDUP SKIP, s added after partition 2024-01-01 had its rows, which CONVERT TO PARQUET writes as
        // NULLs, top 0. A commit whose rows all duplicate existing rows leaves the parquet file as it is.
        // A commit that also adds a row updates the file in place, which holds every column from row 0.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String table : new String[]{"pt", "tw"}) {
                execute("CREATE TABLE " + table + " (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP SKIP KEYS(ts)");
                execute("INSERT INTO " + table + " (v, ts) VALUES " + COLUMN_TOP_SHAPE_P1_ROWS);
                execute("INSERT INTO " + table + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
                addColumnTopShapeColumns(table, "");
                execute(columnTopShapeInsert(table, columnTopShapeRow(100, "2024-01-02T01:00:00.000000Z", "a")));
            }
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            final long txnBefore = getTableTxn("pt");
            for (String table : new String[]{"pt", "tw"}) {
                execute("INSERT INTO " + table + " (v, ts) VALUES (1, '2024-01-01T00:00:00.000000Z'), (6, '2024-01-01T05:00:00.000000Z')");
            }
            drainWalQueue();
            Assert.assertEquals(txnBefore + 1, getTableTxn("pt"));
            Assert.assertEquals(0, getColumnTop("pt", 0, "s"));
            Assert.assertEquals(0, getColumnTop("pt", 0, "d"));
            assertQuery(COLUMN_TOP_SHAPE_NULL_SQL)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(COLUMN_TOP_SHAPE_P1_NULL_ROWS);
            assertColumnTopShapeQueriesMatchTwin("dedup skip noop");

            for (String table : new String[]{"pt", "tw"}) {
                execute(columnTopShapeInsert(
                        table,
                        columnTopShapeRow(2, "2024-01-01T01:00:00.000000Z", "y"),
                        columnTopShapeRow(101, "2024-01-01T04:30:00.000000Z", "x")
                ));
            }
            drainWalQueue();
            assertColumnTopsZero("dedup skip partial");
            // the duplicate of row 2 is skipped, its s stays NULL
            assertQuery("SELECT v, ts, s FROM pt WHERE s IN ('x', 'y')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts\ts
                            101\t2024-01-01T04:30:00.000000Z\tx
                            """);
            assertColumnTopShapeQueriesMatchTwin("dedup skip partial");
            execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
            drainWalQueue();
            assertColumnTopShapeQueriesMatchTwin("dedup skip, native");
        });
    }

    @Test
    public void testLegacyColumnTopInsidePartitionAppend() throws Exception {
        assertLegacyColumnTopInsidePartition("2024-01-01T08:30:00.000000Z");
    }

    @Test
    public void testLegacyColumnTopInsidePartitionMerge() throws Exception {
        assertLegacyColumnTopInsidePartition("2024-01-01T04:30:00.000000Z");
    }

    @Test
    public void testLegacyAbsentColumnRepairedByNextCommit() throws Exception {
        // Fixture legacy_absent_merged: an earlier version merged a row with s 'x' into the parquet
        // partition 2024-01-01 in place and kept top -1 for s and d there. No reader uses an index under
        // that top, and the next in-place commit rebuilds the index of s from row 0 under the live name
        // and zeroes the tops.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            loadStaleColumnTopFixture("legacy_absent_merged");
            createLegacyAbsentMergedTwin();
            final String table = "legacy_absent_merged";
            Assert.assertEquals(-1, getColumnTop(table, 0, "s"));
            Assert.assertEquals(-1, getColumnTop(table, 0, "d"));
            final long columnNameTxn = getColumnNameTxn(table, 0, "s");
            for (String t : new String[]{table, "tw"}) {
                execute("INSERT INTO " + t + " VALUES (102, '2024-01-01T09:30:00.000000Z', 'z', 2.5)");
            }
            Assert.assertEquals(0, getColumnTop(table, 0, "s"));
            Assert.assertEquals(0, getColumnTop(table, 0, "d"));
            Assert.assertEquals(columnNameTxn, getColumnNameTxn(table, 0, "s"));
            assertQuery("SELECT v, ts, s, d FROM " + table + " WHERE s = 'x'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts\ts\td
                            101\t2024-01-01T04:30:00.000000Z\tx\t1.5
                            """);
            assertLegacyQueriesMatchTwin(table, "repaired");
            execute("ALTER TABLE " + table + " CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
            assertLegacyQueriesMatchTwin(table, "repaired, native");
        });
    }

    @Test
    public void testLegacyAbsentMergedConvertToNative() throws Exception {
        // Fixture legacy_absent_merged: s and d keep top -1 in parquet partition 2024-01-01, while the
        // file holds them from row 0, with row 101 = ('x', 1.5). CONVERT TO NATIVE takes the top from the
        // decoded rows, 0, and builds the index of s from them.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            final String table = "legacy_absent_merged";
            loadStaleColumnTopFixture(table);
            createLegacyAbsentMergedTwin();
            Assert.assertEquals(-1, getColumnTop(table, 0, "s"));
            execute("ALTER TABLE " + table + " CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
            assertLegacyAbsentMergedNative(table, "native");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertLegacyAbsentMergedNative(table, "native, reopen");
        });
    }

    @Test
    public void testLegacyAbsentMergedAlterColumnType() throws Exception {
        // ALTER COLUMN TYPE SYMBOL converts the legacy parquet partition to native in its pre-pass
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            final String table = "legacy_absent_merged";
            loadStaleColumnTopFixture(table);
            createLegacyAbsentMergedTwin();
            for (String t : new String[]{table, "tw"}) {
                execute("ALTER TABLE " + t + " ALTER COLUMN v TYPE SYMBOL");
            }
            Assert.assertEquals(0, getColumnTop(table, 0, "s"));
            Assert.assertEquals(0, getColumnTop(table, 0, "d"));
            assertQuery("SELECT v, ts, s, d FROM " + table + " WHERE s = 'x'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts\ts\td
                            101\t2024-01-01T04:30:00.000000Z\tx\t1.5
                            """);
            assertQueriesMatchTwin(table, "altered", LEGACY_ABSENT_NATIVE_QUERIES);
        });
    }

    @Test
    public void testLegacyLiveTopConvertToNative() throws Exception {
        // Fixtures legacy_live_top and legacy_live_top_posting: s, d and vc keep top 8 of 9 rows in parquet
        // partition 2024-01-01, while the file holds them from row 0. CONVERT TO NATIVE gives them top 0
        // and builds the index of s from the decoded rows. k keeps top 0, so CONVERT links its index.
        setInPlaceParquetO3Properties();
        final HardLinkRecordingFacade ff = new HardLinkRecordingFacade();
        assertMemoryLeak(ff, () -> {
            for (String table : new String[]{"legacy_live_top", "legacy_live_top_posting"}) {
                final boolean isPosting = table.endsWith("_posting");
                execute("DROP TABLE IF EXISTS tw");
                loadStaleColumnTopFixture(table);
                createLegacyLiveTopTwin(isPosting);
                Assert.assertEquals(table, 8, getColumnTop(table, 0, "s"));
                ff.linkedFileNames.clear();
                execute("ALTER TABLE " + table + " CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                Assert.assertTrue(table + " " + ff.linkedFileNames, ff.hasLinked("k."));
                Assert.assertFalse(table + " " + ff.linkedFileNames, ff.hasLinked("s."));
                assertLegacyLiveTopNative(table, table + ", native");
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                assertLegacyLiveTopNative(table, table + ", native, reopen");
            }
        });
    }

    @Test
    public void testLegacyRoundTripRepairsIndex() throws Exception {
        // CONVERT TO NATIVE and back to PARQUET repairs the index of a legacy partition: the parquet
        // index then agrees with the file, and a second CONVERT TO NATIVE reads the same rows
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String table : new String[]{"legacy_absent_merged", "legacy_live_top", "legacy_live_top_posting"}) {
                execute("DROP TABLE IF EXISTS tw");
                loadStaleColumnTopFixture(table);
                final String[] queries;
                final String[] columns;
                if (table.equals("legacy_absent_merged")) {
                    createLegacyAbsentMergedTwin();
                    queries = LEGACY_ABSENT_NATIVE_QUERIES;
                    columns = new String[]{"s", "d"};
                } else {
                    createLegacyLiveTopTwin(table.endsWith("_posting"));
                    queries = LEGACY_LIVE_TOP_QUERIES;
                    columns = new String[]{"s", "d", "vc", "k"};
                }
                execute("ALTER TABLE " + table + " CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                // asserts the partition is parquet
                getParquetPartitionNameTxn(table, 0);
                for (String column : columns) {
                    Assert.assertEquals(table + ", column " + column, 0, getColumnTop(table, 0, column));
                }
                assertQueriesMatchTwin(table, table + ", parquet", queries);
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                assertQueriesMatchTwin(table, table + ", parquet, reopen", queries);
                execute("ALTER TABLE " + table + " CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                for (String column : columns) {
                    Assert.assertEquals(table + ", column " + column, 0, getColumnTop(table, 0, column));
                }
                assertQueriesMatchTwin(table, table + ", native again", queries);
            }
        });
    }

    @Test
    public void testLegitFooterTopChangeToByteThenToInt() throws Exception {
        // The second ALTER converts the partition to native first. The rows below the tops of 4 that hold
        // converted to BYTE 0 and become the native column top, which reads NULL as INT, as natively.
        assertStaleFooterTopMatchesTwin(
                "legit_top",
                "ALTER TABLE {t} ALTER COLUMN i TYPE BYTE",
                "ALTER TABLE {t} ALTER COLUMN i TYPE INT"
        );
    }

    @Test
    public void testLegitFooterTopChangeToShortThenToInt() throws Exception {
        assertStaleFooterTopMatchesTwin(
                "legit_top",
                "ALTER TABLE {t} ALTER COLUMN i TYPE SHORT",
                "ALTER TABLE {t} ALTER COLUMN i TYPE INT"
        );
    }

    @Test
    public void testLegitFooterTopLateRowSplitsRowGroupBelowTop() throws Exception {
        // The split leaves row group 0 wholly below the tops of 4 that hold: it counts all its rows NULL,
        // and the tops stay. After the change to SHORT and back to INT the rows of the top read NULL, as
        // natively; a lost top would read them 0.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertStaleFooterTopMatchesTwin(
                "legit_top",
                staleFooterTopRow("21"),
                "ALTER TABLE {t} ALTER COLUMN i TYPE SHORT",
                "ALTER TABLE {t} ALTER COLUMN i TYPE INT"
        );
    }

    @Test
    public void testStaleFooterTopAlterColumnTypeThenLateRow() throws Exception {
        // Lazy conversions read the stale file through the chunk null counts, and the late row then
        // re-encodes the converted values: the INT column turned SHORT keeps the 555 that its stale
        // top covers, BOOLEAN and BYTE turned INT read the rows below the top as 0, as natively.
        assertStaleFooterTopMatchesTwin(
                "stale_top",
                "ALTER TABLE {t} ALTER COLUMN bo TYPE INT",
                "ALTER TABLE {t} ALTER COLUMN b TYPE INT",
                "ALTER TABLE {t} ALTER COLUMN c TYPE VARCHAR",
                "ALTER TABLE {t} ALTER COLUMN i TYPE SHORT",
                "INSERT INTO {t} (v, ts) VALUES (8, '2020-01-01T21:00:00.000000Z')"
        );
    }

    @Test
    public void testStaleFooterTopAppendPastPartitionMax() throws Exception {
        // 23:00 lands after the last row of 2020-01-01: no row moves, yet the rewrite re-encodes the
        // row group below the stale top
        assertStaleFooterTopMatchesTwin("stale_top", staleFooterTopRow("23"));
    }

    @Test
    public void testStaleFooterTopChangeStringToShortThenConvert() throws Exception {
        // CONVERT TO NATIVE converts the STRING values to SHORT. 'mid' below the stale top converts to 0,
        // which reads as the native top does.
        assertStaleFooterTopMatchesTwin(
                "stale_top",
                "ALTER TABLE {t} ALTER COLUMN s TYPE SHORT"
        );
    }

    @Test
    public void testStaleFooterTopChangeToBooleanThenConvert() throws Exception {
        // Lazily changed to a type without NULL, the INT column reads the rows below its stale top
        // through the INT values. CONVERT TO NATIVE turns them into the native top only when they
        // converted to 0: 555 shows the top stale, as the native merge that wrote it ended it.
        assertStaleFooterTopMatchesTwin(
                "stale_top",
                "ALTER TABLE {t} ALTER COLUMN i TYPE BOOLEAN"
        );
    }

    @Test
    public void testStaleFooterTopChangeToByteThenConvert() throws Exception {
        assertStaleFooterTopMatchesTwin(
                "stale_top",
                "ALTER TABLE {t} ALTER COLUMN i TYPE BYTE"
        );
    }

    @Test
    public void testStaleFooterTopChangeToShortThenConvert() throws Exception {
        assertStaleFooterTopMatchesTwin(
                "stale_top",
                "ALTER TABLE {t} ALTER COLUMN i TYPE SHORT"
        );
    }

    @Test
    public void testStaleFooterTopChangeToShortThenToInt() throws Exception {
        // the second ALTER converts the partition to native first, see ConvertOperatorImpl
        assertStaleFooterTopMatchesTwin(
                "stale_top",
                "ALTER TABLE {t} ALTER COLUMN i TYPE SHORT",
                "ALTER TABLE {t} ALTER COLUMN i TYPE INT"
        );
    }

    @Test
    public void testStaleFooterTopCompactionAfterAlterColumnType() throws Exception {
        // No late row: ALTER COLUMN TYPE of v makes the parquet schema stale, and the sweep compacts the
        // partition, re-encoding the row group below the stale top.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");
        assertMemoryLeak(() -> {
            final String table = "stale_top_wal";
            loadStaleFooterTopFixture(table);
            createStaleFooterTopTwin(table);
            for (String t : new String[]{table, "tw"}) {
                execute("ALTER TABLE " + t + " ALTER COLUMN v TYPE LONG");
            }
            drainWalQueue();
            engine.releaseInactive();
            final long nameTxnBefore = getParquetPartitionNameTxn(table, 0);
            final Clock twoHoursAhead = () -> configuration.getMicrosecondClock().getTicks() + 2 * Micros.HOUR_MICROS;
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine, configuration.getFilesFacade(), twoHoursAhead)) {
                job.run();
            }
            engine.releaseInactive();
            Assert.assertNotEquals("the sweep should have compacted the partition", nameTxnBefore, getParquetPartitionNameTxn(table, 0));
            assertQueriesMatchTwin(table, "compacted", STALE_FOOTER_TOP_QUERIES);
            execute("ALTER TABLE " + table + " CONVERT PARTITION TO NATIVE LIST '2020-01-01'");
            drainWalQueue();
            assertQueriesMatchTwin(table, "compacted, native", STALE_FOOTER_TOP_QUERIES);
        });
    }

    @Test
    public void testStaleFooterTopConvertToNative() throws Exception {
        // No other statement: CONVERT TO NATIVE took the native top from the stale footer, and lost the
        // values below it
        assertStaleFooterTopMatchesTwin("stale_top");
    }

    @Test
    public void testStaleFooterTopLateRowBeforeTop() throws Exception {
        // 01:00 lands below the stale top: the merge ends the top, as it does natively
        assertStaleFooterTopMatchesTwin("stale_top", staleFooterTopRow("01"));
    }

    @Test
    public void testStaleFooterTopLateRowPastTop() throws Exception {
        // 21:00 lands past the stale top of 4: rows 0 to 5 keep their place, so the merge would keep a
        // top below row 6, and the stale one covers the values 9.3.3 merged into row 2
        assertStaleFooterTopMatchesTwin("stale_top", staleFooterTopRow("21"));
    }

    @Test
    public void testStaleFooterTopLateRowPastTopThenChangeToShort() throws Exception {
        // The late row keeps rows 0 to 5 in place, and the rewrite keeps the stale INT top of 4 over the
        // row group it ends in. The values below it stay through the change to SHORT and CONVERT TO NATIVE.
        assertStaleFooterTopMatchesTwin(
                "stale_top",
                staleFooterTopRow("21"),
                "ALTER TABLE {t} ALTER COLUMN i TYPE SHORT"
        );
    }

    @Test
    public void testStaleFooterTopLateRowSplitsRowGroupBelowTop() throws Exception {
        // The merge of 7 + 1 rows splits them at row 4: row group 0 lies wholly below the stale tops of 4
        // of i and s and holds 555 and 'mid'. CONVERT TO NATIVE must not read its rows NULL.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertStaleFooterTopMatchesTwin("stale_top", staleFooterTopRow("21"));
    }

    @Test
    public void testStaleFooterTopLateRowSplitsRowGroupBelowTopAtSize5() throws Exception {
        // 8 rows exceed 1.5 times 5 as well
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 5);
        assertStaleFooterTopMatchesTwin("stale_top", staleFooterTopRow("21"));
    }

    @Test
    public void testStaleFooterTopLateRowSplitsRowGroupBelowTopThenChangeToLong() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertStaleFooterTopMatchesTwin(
                "stale_top",
                staleFooterTopRow("21"),
                "ALTER TABLE {t} ALTER COLUMN i TYPE LONG"
        );
    }

    @Test
    public void testStaleFooterTopLateRowSplitsRowGroupBelowTopThenChangeToShort() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertStaleFooterTopMatchesTwin(
                "stale_top",
                staleFooterTopRow("21"),
                "ALTER TABLE {t} ALTER COLUMN i TYPE SHORT"
        );
    }

    @Test
    public void testStaleFooterTopLateRowSplitsRowGroupBelowTopThenChangeToSymbol() throws Exception {
        // ALTER COLUMN TYPE SYMBOL converts the partition to native first, other types read it lazily
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertStaleFooterTopMatchesTwin(
                "stale_top",
                staleFooterTopRow("21"),
                "ALTER TABLE {t} ALTER COLUMN i TYPE SYMBOL"
        );
    }

    @Test
    public void testStaleFooterTopLateRowSplitsRowGroupBelowTopThenChangeToVarchar() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertStaleFooterTopMatchesTwin(
                "stale_top",
                staleFooterTopRow("21"),
                "ALTER TABLE {t} ALTER COLUMN i TYPE VARCHAR"
        );
    }

    @Test
    public void testStaleFooterTopLegitTopsHold() throws Exception {
        // legit_top: 9.3.3 converted the partition and merged no row into it. Every top holds through
        // the rewrite, the BOOLEAN one included, and the rows below it read NULL after a conversion to a
        // type with NULL, as natively.
        assertStaleFooterTopMatchesTwin(
                "legit_top",
                staleFooterTopRow("21"),
                "ALTER TABLE {t} ALTER COLUMN bo TYPE INT",
                "ALTER TABLE {t} ALTER COLUMN b TYPE INT",
                "ALTER TABLE {t} ALTER COLUMN sh TYPE INT",
                "ALTER TABLE {t} ALTER COLUMN c TYPE VARCHAR"
        );
    }

    @Test
    public void testStaleFooterTopRowGroups() throws Exception {
        // stale_top_row_groups: 9.3.3 merged a row into row group 1, which straddles the top of 6, and left
        // row group 0 as it converted it. A late row in row group 2 re-encodes every row group. The null
        // counts of row group 1 end the BYTE and CHAR tops, which then read as natively after a conversion.
        // The BOOLEAN top holds up to row group 1, where the merged true shows it stale: row group 0 holds
        // false there, which cannot tell a column top from a value, so it stays a top. The test does not
        // convert BOOLEAN, which would read NULL there and 0 natively.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertStaleFooterTopMatchesTwin(
                "stale_top_row_groups",
                "INSERT INTO {t} (v, bo, b, c, ts) VALUES (17, true, 17, 'Q', '2020-01-01T13:30:00.000000Z')",
                "ALTER TABLE {t} ALTER COLUMN b TYPE INT",
                "ALTER TABLE {t} ALTER COLUMN c TYPE VARCHAR"
        );
    }

    @Test
    public void testStaleFooterTopWalLateRowPastTop() throws Exception {
        assertStaleFooterTopMatchesTwin("stale_top_wal", staleFooterTopRow("21"));
    }

    @Test
    public void testStaleFooterTopWalLateRowSplitsRowGroupBelowTop() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertStaleFooterTopMatchesTwin("stale_top_wal", staleFooterTopRow("21"));
    }

    @Test
    public void testConvertToNativeFailureKeepsColumnTopsLegacy() throws Exception {
        assertConvertToNativeFailureKeepsColumnTops(true, false);
    }

    @Test
    public void testConvertToNativeFailureKeepsColumnTopsLegacyAsyncWriter() throws Exception {
        assertConvertToNativeFailureKeepsColumnTops(true, true);
    }

    @Test
    public void testConvertToNativeFailureKeepsColumnTopsRowGroups() throws Exception {
        assertConvertToNativeFailureKeepsColumnTops(false, false);
    }

    @Test
    public void testConvertToNativeFailureKeepsColumnTopsRowGroupsAsyncWriter() throws Exception {
        assertConvertToNativeFailureKeepsColumnTops(false, true);
    }

    @Test
    public void testConvertToNativeTxnFailureWalApply() throws Exception {
        // WAL table, s, bt and st added after 5 of 8 rows of parquet partition 2024-01-01. The _cv commit
        // of CONVERT TO NATIVE lands, the _txn commit fails: the table suspends with the committed state
        // of before the CONVERT, and RESUME WAL applies it.
        setInPlaceParquetO3Properties();
        final ConvertToNativeFailingFacade ff = new ConvertToNativeFailingFacade("pt");
        assertMemoryLeak(ff, () -> {
            createConvertFailureTable("pt", "WAL", true);
            createConvertFailureTable("tw", "BYPASS WAL", false);
            for (String table : new String[]{"pt", "tw"}) {
                execute(CONVERT_FAILURE_PARTITIONS_INSERT.replace("{t}", table));
            }
            drainWalQueue();
            // under ADAPTIVE the native directory that CONVERT TO PARQUET replaced stays until no save point
            // lists it
            engine.releaseInactive();
            releaseSavePointHolds("pt");
            final long columnVersionBefore = readColumnVersionFileVersion("pt");
            final long seqTxnBefore;
            try (TableReader reader = getReader("pt")) {
                seqTxnBefore = reader.getSeqTxn();
            }
            final String[] snapshot = snapshotQueries("pt", CONVERT_FAILURE_QUERIES);
            ff.isArmed.set(true);
            execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
            drainWalQueue();
            Assert.assertFalse(ff.isArmed.get());
            assertQuery("SELECT suspended FROM wal_tables() WHERE name = 'pt'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("suspended\ntrue\n");
            try (TableReader reader = getReader("pt")) {
                Assert.assertEquals(seqTxnBefore, reader.getSeqTxn());
            }
            assertConvertFailureKeptState("pt", "failed WAL apply", columnVersionBefore, CONVERT_FAILURE_COLUMNS, new long[]{0, 0, 0}, snapshot);

            execute("ALTER TABLE pt RESUME WAL");
            drainWalQueue();
            assertQuery("SELECT suspended FROM wal_tables() WHERE name = 'pt'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("suspended\nfalse\n");
            assertConvertFailureTableConverted("pt", "resumed");
        });
    }

    @Test
    public void testConcurrentReaderDuringInPlaceIndexUpdate() throws Exception {
        // a reader thread opens its index cursor, the main thread commits, then the reader iterates
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (boolean isAppend : new boolean[]{true, false}) {
                execute("DROP TABLE IF EXISTS pt");
                createIndexedParquetTable("INDEX", "TIMESTAMP");
                final SymRow[] o3Rows = isAppend ? SYM_APPEND_ROWS : SYM_MERGE_ROWS;
                final CyclicBarrier cursorOpen = new CyclicBarrier(2);
                final CyclicBarrier committed = new CyclicBarrier(2);
                final CyclicBarrier purged = new CyclicBarrier(2);
                final AtomicReference<Throwable> readerError = new AtomicReference<>();
                final Thread reader = new Thread(() -> {
                    try (
                            SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 1);
                            RecordCursorFactory factory = select(STALE_INDEX_QUERIES[0], context);
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        cursorOpen.await();
                        committed.await();
                        assertStaleCursor("reader thread", expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS), factory, cursor);
                        purged.await();
                    } catch (Throwable e) {
                        readerError.set(e);
                        cursorOpen.reset();
                        committed.reset();
                        purged.reset();
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "stale-index-reader");
                reader.start();
                try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                    cursorOpen.await();
                    execute(symRowsInsert(o3Rows));
                    drainWalQueue();
                    committed.await();
                    // the reader still holds its txn
                    purgeJob.run();
                    purged.await();
                    reader.join();
                    Assert.assertNull(readerError.get());

                    engine.releaseInactive();
                    releaseSavePointHolds("pt");
                    setCurrentMicros(currentMicros + 1_000_000);
                    purgeJob.run();
                }
                assertSqlCursors(
                        "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'a'",
                        "SELECT s, v, ts FROM pt WHERE s = 'a'"
                );
            }
        });
    }

    @Test
    public void testFormatParquetInOrderAppendKeepsCursorSnapshotBitmap() throws Exception {
        assertFormatParquetInOrderAppendKeepsCursorSnapshot("INDEX");
    }

    @Test
    public void testFormatParquetInOrderAppendKeepsCursorSnapshotPosting() throws Exception {
        assertFormatParquetInOrderAppendKeepsCursorSnapshot("INDEX TYPE POSTING");
    }

    @Test
    public void testInPlaceIndexTxnCommitFailureRollback() throws Exception {
        // Non-WAL: the _cv commit lands, the _txn commit fails. rollback() restores _cv to the committed
        // _txn, the index answers as committed, and the next commit lands. A cursor opened before the
        // failed commit keeps its snapshot.
        setInPlaceParquetO3Properties();
        final TxnExtendFailingFacade ff = new TxnExtendFailingFacade("pt");
        final SymRow[] o3Rows = txnExtendingMergeRows();
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE pt (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(symRowsInsert(SYM_BASE_ROWS));
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            final long txnBefore = getTableTxn("pt");
            final long columnVersionBefore;
            try (TableReader reader = getReader("pt")) {
                columnVersionBefore = reader.getTxFile().getColumnVersion();
            }
            try (
                    RecordCursorFactory factory = select(STALE_INDEX_QUERIES[0]);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                ff.isArmed.set(true);
                assertExceptionNoLeakCheck(symRowsInsert(o3Rows), -1, "No space left");
                Assert.assertFalse(ff.isArmed.get());
                // checked before a new reader opens: a reader waits for _cv to match _txn
                Assert.assertEquals(columnVersionBefore, readColumnVersionFileVersion("pt"));
                engine.releaseInactive();
                Assert.assertEquals(txnBefore, getTableTxn("pt"));
                assertQuery("SELECT count() FROM pt")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n" + SYM_BASE_ROWS.length + "\n");
                assertQuery(STALE_INDEX_QUERIES[0])
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS));

                execute(symRowsInsert(o3Rows));
                assertStaleCursor("after the second commit", expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS), factory, cursor);
            }
            assertQuery(STALE_INDEX_QUERIES[0])
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, o3Rows));
            assertSqlCursors(
                    "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'a'",
                    "SELECT s, v, ts FROM pt WHERE s = 'a'"
            );
        });
    }

    @Test
    public void testInPlaceIndexTxnCommitFailureWal() throws Exception {
        // WAL: the _cv commit lands, the _txn commit fails and suspends the table. The writer reopen
        // restores _cv to the committed _txn, and the retry at the same txn updates the index again over
        // the entries the failed attempt left.
        setInPlaceParquetO3Properties();
        final TxnExtendFailingFacade ff = new TxnExtendFailingFacade("pt");
        final SymRow[] o3Rows = txnExtendingMergeRows();
        assertMemoryLeak(ff, () -> {
            createIndexedParquetTable("INDEX", "TIMESTAMP");
            final TableToken tableToken = engine.verifyTableName("pt");
            final long txnBefore = getTableTxn("pt");
            try (
                    RecordCursorFactory factory = select(STALE_INDEX_QUERIES[0]);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                ff.isArmed.set(true);
                execute(symRowsInsert(o3Rows));
                drainWalQueue();
                Assert.assertFalse(ff.isArmed.get());
                Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));

                execute("ALTER TABLE pt RESUME WAL");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
                Assert.assertEquals(txnBefore + 1, getTableTxn("pt"));
                assertStaleCursor("after retry", expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS), factory, cursor);
            }
            assertQuery(STALE_INDEX_QUERIES[0])
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, o3Rows));
            assertSqlCursors(
                    "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'a'",
                    "SELECT s, v, ts FROM pt WHERE s = 'a'"
            );
            engine.releaseInactive();
            releaseSavePointHolds("pt");
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
        });
    }

    @Test
    public void testInPlaceIndexTxnMsyncFailureLandsBitmap() throws Exception {
        assertInPlaceIndexTxnMsyncFailureLands("INDEX", "TIMESTAMP");
    }

    @Test
    public void testInPlaceIndexTxnMsyncFailureLandsBitmapNanos() throws Exception {
        assertInPlaceIndexTxnMsyncFailureLands("INDEX", "TIMESTAMP_NS");
    }

    @Test
    public void testInPlaceIndexTxnMsyncFailureLandsPosting() throws Exception {
        assertInPlaceIndexTxnMsyncFailureLands("INDEX TYPE POSTING", "TIMESTAMP");
    }

    @Test
    public void testInPlaceIndexTxnMsyncFailureLandsPostingCovering() throws Exception {
        assertInPlaceIndexTxnMsyncFailureLands("INDEX TYPE POSTING INCLUDE (v)", "TIMESTAMP");
    }

    @Test
    public void testInPlaceIndexTxnMsyncFailureLandsStaleCursor() throws Exception {
        // The _txn msync fails after the commit landed, while a cursor of the earlier txn reads the
        // index. The cursor keeps its snapshot, and the index answers the committed rows.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setInPlaceParquetO3Properties();
        final TxnMsyncFailingFacade ff = new TxnMsyncFailingFacade("pt");
        final SymRow[] o3Rows = txnExtendingMergeRows();
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE pt (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(symRowsInsert(SYM_BASE_ROWS));
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            final long txnBefore = getTableTxn("pt");
            try (
                    RecordCursorFactory factory = select(STALE_INDEX_QUERIES[0]);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                ff.isArmed.set(true);
                assertExceptionNoLeakCheck(symRowsInsert(o3Rows), -1, "could not msync");
                Assert.assertFalse(ff.isArmed.get());
                Assert.assertEquals(txnBefore + 1, getTableTxn("pt"));
                assertStaleCursor("after the landed commit", expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS), factory, cursor);
                assertQuery(STALE_INDEX_QUERIES[0])
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, o3Rows));
            }
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            assertSqlCursors(
                    "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'a'",
                    "SELECT s, v, ts FROM pt WHERE s = 'a'"
            );
        });
    }

    @Test
    public void testInPlaceIndexTxnMsyncFailureLandsTwoPartitions() throws Exception {
        // One non-WAL commit, run by a worker pool, merges into two parquet partitions with two indexed
        // columns, and its _txn msync fails after the commit landed. rollback() keeps the committed
        // indexes of both partitions.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setInPlaceParquetO3Properties();
        final TxnMsyncFailingFacade ff = new TxnMsyncFailingFacade("pt");
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE pt (s SYMBOL INDEX, t SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(twoSymbolRowsInsert("pt", SYM_FIRST_DAY_ROWS));
            execute(twoSymbolRowsInsert("pt", SYM_SECOND_DAY_ROWS));
            execute(twoSymbolRowsInsert("pt", SYM_LAST_DAY_ROWS));
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            final long txnBefore = getTableTxn("pt");
            final WorkerPool pool = new TestWorkerPool(2);
            try {
                WorkerPoolUtils.setupWriterJobs(pool, engine);
                pool.start(LOG);
                ff.isArmed.set(true);
                assertExceptionNoLeakCheck(twoSymbolRowsInsert("pt", SYM_TWO_DAY_MERGE_ROWS), -1, "could not msync");
            } finally {
                pool.halt();
            }
            Assert.assertFalse(ff.isArmed.get());
            Assert.assertEquals(txnBefore + 1, getTableTxn("pt"));
            final String expectedRows = symRowsText(false, row -> "a".equals(row.s), SYM_ROW_BY_TS, SYM_FIRST_DAY_ROWS, SYM_SECOND_DAY_ROWS, SYM_LAST_DAY_ROWS, SYM_TWO_DAY_MERGE_ROWS);
            assertQuery("SELECT s, v, ts FROM pt WHERE s = 'a'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedRows);
            assertQuery("SELECT t, v, ts FROM pt WHERE t = 'a'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedRows.replace("s\tv\tts", "t\tv\tts"));
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            assertSqlCursors(
                    "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'a'",
                    "SELECT s, v, ts FROM pt WHERE s = 'a'"
            );
            assertSqlCursors(
                    "SELECT t, v, ts FROM pt WHERE t::VARCHAR = 'a'",
                    "SELECT t, v, ts FROM pt WHERE t = 'a'"
            );
        });
    }

    @Test
    public void testInPlaceIndexTxnMsyncFailureWalBitmap() throws Exception {
        assertInPlaceIndexTxnMsyncFailureWal("INDEX");
    }

    @Test
    public void testInPlaceIndexTxnMsyncFailureWalPosting() throws Exception {
        assertInPlaceIndexTxnMsyncFailureWal("INDEX TYPE POSTING");
    }

    @Test
    public void testInPlaceIndexTxnMsyncFailureWalPostingCovering() throws Exception {
        assertInPlaceIndexTxnMsyncFailureWal("INDEX TYPE POSTING INCLUDE (v)");
    }

    @Test
    public void testInPlaceIndexTxnMsyncFailureWalStaleCursor() throws Exception {
        // WAL: the _txn msync fails after the commit landed, while a cursor of the earlier txn reads the
        // index. The apply job discards the writer; the cursor keeps its snapshot across RESUME WAL and
        // VACUUM TABLE.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setInPlaceParquetO3Properties();
        final TxnMsyncFailingFacade ff = new TxnMsyncFailingFacade("pt");
        assertMemoryLeak(ff, () -> {
            createIndexedParquetTable("INDEX", "TIMESTAMP");
            final TableToken tableToken = engine.verifyTableName("pt");
            final long txnBefore = getTableTxn("pt");
            try (
                    RecordCursorFactory factory = select(STALE_INDEX_QUERIES[0]);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                ff.isArmed.set(true);
                execute(symRowsInsert(SYM_MERGE_ROWS));
                drainWalQueue();
                Assert.assertFalse(ff.isArmed.get());
                Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
                execute("ALTER TABLE pt RESUME WAL");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
                Assert.assertEquals(txnBefore + 1, getTableTxn("pt"));
                execute("VACUUM TABLE pt");
                drainWalQueue();
                engine.releaseInactive();
                try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                    purgeJob.run();
                }
                assertStaleCursor("after VACUUM TABLE", expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS), factory, cursor);
                assertQuery(STALE_INDEX_QUERIES[0])
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, SYM_MERGE_ROWS));
            }
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            assertSqlCursors(
                    "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'a'",
                    "SELECT s, v, ts FROM pt WHERE s = 'a'"
            );
        });
    }

    @Test
    public void testInPlaceIndexTxnMsyncFailureWalTwoPartitions() throws Exception {
        // WAL: one commit merges into two parquet partitions with two indexed columns, and its _txn
        // msync fails after the commit landed. The apply job discards the writer; after RESUME WAL the
        // indexes of both partitions answer, across a reopen and VACUUM TABLE too.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setInPlaceParquetO3Properties();
        final TxnMsyncFailingFacade ff = new TxnMsyncFailingFacade("pt");
        final String[] columnNames = {"s", "t"};
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE pt (s SYMBOL INDEX, t SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(twoSymbolRowsInsert("pt", SYM_FIRST_DAY_ROWS));
            execute(twoSymbolRowsInsert("pt", SYM_SECOND_DAY_ROWS));
            execute(twoSymbolRowsInsert("pt", SYM_LAST_DAY_ROWS));
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName("pt");
            final String[][] replacedFiles = new String[2][columnNames.length];
            for (int partitionIndex = 0; partitionIndex < 2; partitionIndex++) {
                for (int c = 0; c < columnNames.length; c++) {
                    replacedFiles[partitionIndex][c] = listColumnFiles("pt", partitionIndex, columnNames[c]);
                }
            }
            final long txnBefore = getTableTxn("pt");
            ff.isArmed.set(true);
            execute(twoSymbolRowsInsert("pt", SYM_TWO_DAY_MERGE_ROWS));
            drainWalQueue();
            Assert.assertFalse(ff.isArmed.get());
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            execute("ALTER TABLE pt RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            Assert.assertEquals(txnBefore + 1, getTableTxn("pt"));
            final String expectedRows = symRowsText(false, row -> "a".equals(row.s), SYM_ROW_BY_TS, SYM_FIRST_DAY_ROWS, SYM_SECOND_DAY_ROWS, SYM_LAST_DAY_ROWS, SYM_TWO_DAY_MERGE_ROWS);
            assertQuery("SELECT s, v, ts FROM pt WHERE s = 'a'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedRows);
            assertQuery("SELECT t, v, ts FROM pt WHERE t = 'a'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedRows.replace("s\tv\tts", "t\tv\tts"));
            assertQuery("SELECT count() FROM pt")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" + (SYM_FIRST_DAY_ROWS.length + SYM_SECOND_DAY_ROWS.length + SYM_LAST_DAY_ROWS.length + SYM_TWO_DAY_MERGE_ROWS.length) + "\n");

            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }

            execute("VACUUM TABLE pt");
            drainWalQueue();
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            assertQuery("SELECT s, v, ts FROM pt WHERE s = 'a'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedRows);
            assertSqlCursors(
                    "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'a'",
                    "SELECT s, v, ts FROM pt WHERE s = 'a'"
            );
            assertSqlCursors(
                    "SELECT t, v, ts FROM pt WHERE t::VARCHAR = 'a'",
                    "SELECT t, v, ts FROM pt WHERE t = 'a'"
            );
        });
    }

    @Test
    public void testRepeatedInPlaceMergesKeepEachCursorSnapshot() throws Exception {
        // Two merges while one cursor stays open and a second one opens between them. Each cursor
        // returns its snapshot, and after the purge the index answers the rows of both merges.
        setInPlaceParquetO3Properties();
        final SymRow[] secondMergeRows = {
                new SymRow("a", 201, "2024-01-01", "02:30"),
                new SymRow("b", 202, "2024-01-01", "07:30")
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (s SYMBOL INDEX, k SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(symRowsInsert(SYM_BASE_ROWS));
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            final String sql = "SELECT s, v, ts FROM pt WHERE s IN ('a', 'b') AND ts IN '2024-01-01' ORDER BY ts";
            final String kSql = "SELECT count() FROM pt WHERE k IS NULL AND ts IN '2024-01-01'";
            try (
                    RecordCursorFactory factory1 = select(sql);
                    RecordCursor cursor1 = factory1.getCursor(sqlExecutionContext)
            ) {
                execute(symRowsInsert(SYM_MERGE_ROWS));
                drainWalQueue();
                try (
                        RecordCursorFactory factory2 = select(sql);
                        RecordCursor cursor2 = factory2.getCursor(sqlExecutionContext)
                ) {
                    execute(symRowsInsert(secondMergeRows));
                    drainWalQueue();
                    final Predicate<SymRow> isAOrB = row -> ("a".equals(row.s) || "b".equals(row.s)) && row.day.equals("2024-01-01");
                    assertStaleCursor("first cursor", symRowsText(false, isAOrB, SYM_ROW_BY_TS, SYM_BASE_ROWS), factory1, cursor1);
                    assertStaleCursor("second cursor", symRowsText(false, isAOrB, SYM_ROW_BY_TS, SYM_BASE_ROWS, SYM_MERGE_ROWS), factory2, cursor2);
                }
            }
            engine.releaseInactive();
            releaseSavePointHolds("pt");
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(symRowsText(
                            false,
                            row -> ("a".equals(row.s) || "b".equals(row.s)) && row.day.equals("2024-01-01"),
                            SYM_ROW_BY_TS,
                            SYM_BASE_ROWS,
                            SYM_MERGE_ROWS,
                            secondMergeRows
                    ));
            // every row of the partition has a NULL k
            assertQuery(kSql)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n18\n");
        });
    }

    @Test
    public void testInPlaceIndexAcrossRestartAndSchemaChanges() throws Exception {
        // The index a merge updated survives a writer and reader restart, a purge job restart, and the
        // operations that follow the column version: RENAME COLUMN, CONVERT TO NATIVE, DROP INDEX.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            createIndexedParquetTable("INDEX", "TIMESTAMP");
            try (TableReader ignore = getReader("pt")) {
                execute(symRowsInsert(SYM_MERGE_ROWS));
                drainWalQueue();
                // the reader holds the txn before the merge
                try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                    purgeJob.run();
                }
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            // under ADAPTIVE the save points still name the txn before the merge
            releaseSavePointHolds("pt");
            // a new purge job picks the task up from its log
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                setCurrentMicros(currentMicros + 1_000_000);
                purgeJob.run();
            }
            assertQuery(STALE_INDEX_QUERIES[0])
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, SYM_MERGE_ROWS));

            execute("ALTER TABLE pt RENAME COLUMN s TO s2");
            drainWalQueue();
            assertSqlCursors(
                    "SELECT s2, v, ts FROM pt WHERE s2::VARCHAR = 'a'",
                    "SELECT s2, v, ts FROM pt WHERE s2 = 'a'"
            );
            execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
            drainWalQueue();
            assertSqlCursors(
                    "SELECT s2, v, ts FROM pt WHERE s2::VARCHAR = 'a'",
                    "SELECT s2, v, ts FROM pt WHERE s2 = 'a'"
            );
            assertQuery("SELECT s2, v, ts FROM pt WHERE s2 = 'a' AND ts IN '2024-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, SYM_MERGE_ROWS).replace("s\tv", "s2\tv"));
        });
    }

    @Test
    public void testInPlaceIndexUpdateFuzz() throws Exception {
        // Random appends and merges into a parquet partition, each with an index cursor opened before
        // it. The held cursor must return the full-scan rows captured before the commit, and a fresh
        // index query the full-scan rows after it. s starts in each column top shape: created with the
        // table, added after the partition exists (top -1), added while it is the last one (top at the
        // row count). Partition 2024-01-02, which no batch touches, is parquet too, with column late
        // added after 7 of its 10 rows: a top that spans a row group. At the end CONVERT TO NATIVE must
        // give the rows of a native twin table that got the same rows. For BITMAP, s also starts in
        // partition 2024-01-01 attached from another table, with s at a foreign column version equal to
        // the first merge's txn, and at a random one at or above the txn of the first append: that append
        // rewrites the partition and names the index after its txn, and every later batch updates it in
        // place. Two more BITMAP starts attach such a partition and run a pair of DDLs before the first
        // append, under an index cursor opened before them: DROP INDEX and ADD INDEX, or RENAME COLUMN s
        // and back. The first DDL moves the partition to a directory named after its txn, and every batch
        // updates it in place. For both index types, s also starts unindexed, with
        // the index added while partition 2024-01-01 is detached: ATTACH leaves it without index files, and
        // the first append must build the index. Each start makes pt a WAL or a non-WAL table. Some merges
        // fail to msync the _txn file after it switched its record: the commit landed. On a WAL table it
        // holds as any other merge after RESUME WAL; on a non-WAL table the insert fails, and rollback()
        // must keep the index the committed _txn describes. At the end of each start VACUUM TABLE runs
        // before CONVERT TO NATIVE. The number of batches is a budget property.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setInPlaceParquetO3Properties();
        final TxnMsyncFailingFacade ff = new TxnMsyncFailingFacade("pt");
        final int batchCount = Integer.getInteger("questdb.fuzz.parquet.index.batches", 20);
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final String[] symbols = {"a", "b", "c", "d", null};
        final long dayMicros = 86_400_000_000L;
        final long dayStart = 1_704_067_200_000_000L; // 2024-01-01T00:00:00Z
        assertMemoryLeak(ff, () -> {
            // batches per shape, append and merge
            final int[][] shapeBatches = new int[ColumnTopShape.values().length][2];
            // appends that build the index missing from the partition re-attached after ADD INDEX
            int healingAppends = 0;
            // first appends that rewrote an attached partition with a foreign version at or above their txn
            int attachedRewrites = 0;
            // starts that ran a pair of DDLs on such a partition before the first append
            int ddlStarts = 0;
            // merges whose commit landed although the _txn msync failed, per index type, WAL and non-WAL
            final int[] landedMsyncFailureMerges = new int[2];
            final int[] landedNonWalMsyncFailureMerges = new int[2];
            final ColumnTopShape[] shapes = ColumnTopShape.values();
            final String[] indexDefinitions = {"INDEX", "INDEX TYPE POSTING"};
            for (int indexDefinitionIndex = 0; indexDefinitionIndex < indexDefinitions.length; indexDefinitionIndex++) {
                final String indexDefinition = indexDefinitions[indexDefinitionIndex];
                // POSTING skips the attached starts: a POSTING index copied from another table hides the
                // rows its chain stamped with a txn above the reader's, a separate bug
                final int startCount = shapes.length + (indexDefinition.equals("INDEX") ? 4 : 0) + 1;
                for (int start = 0; start < startCount; start++) {
                    // the last start: s added unindexed, the index added while 2024-01-01 is detached
                    final boolean isIndexAddedWhileDetached = start == startCount - 1;
                    // the attached partition holds s from row 0, as the ZERO shape does
                    final boolean isAttached = !isIndexAddedWhileDetached && start >= shapes.length;
                    // the attached starts: foreign version at the first merge's txn, a random one, DROP INDEX and
                    // ADD INDEX, RENAME COLUMN s and back
                    final int attachedStart = start - shapes.length;
                    final boolean isDropAddIndexStart = isAttached && attachedStart == 2;
                    final boolean isRenameStart = isAttached && attachedStart == 3;
                    final boolean isDdlStart = isDropAddIndexStart || isRenameStart;
                    final ColumnTopShape shape = isAttached || isIndexAddedWhileDetached ? ColumnTopShape.ZERO : shapes[start];
                    // the first start is WAL and the second non-WAL, so that each mode sees a failing msync
                    final boolean isWal = start == 0 || (start != 1 && rnd.nextBoolean());
                    final String startName = (isIndexAddedWhileDetached ? "ATTACHED_INDEX_ADDED_WHILE_DETACHED"
                            : isDropAddIndexStart ? "ATTACHED_DROP_ADD_INDEX"
                              : isRenameStart ? "ATTACHED_RENAME"
                                : isAttached ? "ATTACHED" : shape.name())
                            + (isWal ? " WAL" : " BYPASS WAL");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("DROP TABLE IF EXISTS tw");
                    execute("DROP TABLE IF EXISTS src");
                    execute("CREATE TABLE pt (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
                    if (isAttached) {
                        execute("ALTER TABLE pt ADD COLUMN s SYMBOL " + indexDefinition);
                        // the symbols in the order src uses them first, so that they take the keys of the copied s.d
                        execute("INSERT INTO pt (s, v, ts) VALUES ('a', 0, '2024-01-03T00:00:00.000000Z'), ('b', 0, '2024-01-03T01:00:00.000000Z'), " +
                                "('c', 0, '2024-01-03T02:00:00.000000Z'), ('d', 0, '2024-01-03T03:00:00.000000Z')");
                    } else if (shape == ColumnTopShape.ZERO) {
                        execute("ALTER TABLE pt ADD COLUMN s SYMBOL" + (isIndexAddedWhileDetached ? "" : " " + indexDefinition));
                        // 40 rows half an hour apart, then the next day's row that lets CONVERT take the first day
                        execute("INSERT INTO pt (s, v, ts) SELECT rnd_symbol('a', 'b', 'c', NULL), x, '2024-01-01'::TIMESTAMP + (x - 1) * 1_800_000_000L FROM long_sequence(40)");
                    } else {
                        execute("INSERT INTO pt (v, ts) SELECT x, '2024-01-01'::TIMESTAMP + (x - 1) * 1_800_000_000L FROM long_sequence(40)");
                    }
                    if (shape == ColumnTopShape.AT_ROW_COUNT) {
                        execute("ALTER TABLE pt ADD COLUMN s SYMBOL " + indexDefinition);
                    }
                    execute("INSERT INTO pt (v, ts) VALUES (0, '2024-01-02T00:00:00.000000Z')");
                    if (shape == ColumnTopShape.ABSENT) {
                        execute("ALTER TABLE pt ADD COLUMN s SYMBOL " + indexDefinition);
                    }
                    execute("INSERT INTO pt (s, v, ts) VALUES ('a', 0, '2024-01-02T01:00:00.000000Z')");
                    execute("INSERT INTO pt (v, ts) SELECT x, '2024-01-02T02:00:00.000000Z'::TIMESTAMP + x * 60_000_000L FROM long_sequence(5)");
                    execute("ALTER TABLE pt ADD COLUMN late DOUBLE");
                    execute("INSERT INTO pt (s, v, ts, late) SELECT 'b', x, '2024-01-02T03:00:00.000000Z'::TIMESTAMP + x * 60_000_000L, x * 1.5 FROM long_sequence(3)");
                    if (!isWal && !isAttached) {
                        // a non-WAL table does not convert its active partition: a row on the next day lets
                        // CONVERT take 2024-01-02, as the attached start's rows on 2024-01-03 do
                        execute("INSERT INTO pt (v, ts) VALUES (0, '2024-01-03T00:00:00.000000Z')");
                    }
                    drainWalQueue();
                    // the txn of the first merge, batch 1: after ATTACH, a commit per partition CONVERT takes,
                    // the DDLs and the append of batch 0
                    long firstMergeTxn = getTableTxn("pt") + (isAttached ? 4 : 3) + (isDdlStart ? 2 : 0);
                    if (isAttached) {
                        // Each foreign version is at or above the txn that first supersedes it, the first DDL's or
                        // batch 0's: below it but above the name txn of the partition directory, the purge of the
                        // version would not wait for the readers pinned since the attach, a separate bug. A
                        // version equal to the txn of DROP INDEX is left out: DROP INDEX then deletes the index
                        // ADD INDEX builds, another separate bug.
                        final long batchZeroTxn = firstMergeTxn - 1;
                        final long ddlTxn = firstMergeTxn - 3;
                        final long foreignNameTxn = switch (attachedStart) {
                            case 0 -> firstMergeTxn;
                            case 1 -> batchZeroTxn + rnd.nextInt(42);
                            case 2 -> ddlTxn + 1 + rnd.nextInt(42);
                            default -> ddlTxn + rnd.nextInt(43);
                        };
                        execute("CREATE TABLE src (v LONG, ts TIMESTAMP, s SYMBOL " + indexDefinition + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                        execute("INSERT INTO src (s, v, ts) VALUES ('a', 0, '2024-01-09T00:00:00.000000Z'), ('b', 0, '2024-01-09T01:00:00.000000Z'), " +
                                "('c', 0, '2024-01-09T02:00:00.000000Z'), ('d', 0, '2024-01-09T03:00:00.000000Z')");
                        execute("INSERT INTO src (s, v, ts) SELECT rnd_symbol('a', 'b', 'c', NULL), x, '2024-01-01'::TIMESTAMP + (x - 1) * 1_800_000_000L FROM long_sequence(40)");
                        updateSourceColumnAtTxn(0, foreignNameTxn);
                        attachFromSource(0, "2024-01-01");
                    }
                    execute("CREATE TABLE tw AS (SELECT * FROM pt) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
                    drainWalQueue();
                    if (isIndexAddedWhileDetached) {
                        reattachPartition("2024-01-01", "ALTER TABLE pt ALTER COLUMN s ADD " + indexDefinition);
                        // ADD COLUMN gave s a column version, ATTACH built no index file
                        Assert.assertEquals(0, getColumnTop("pt", 0, "s"));
                        // after the append of batch 0
                        firstMergeTxn = getTableTxn("pt") + 1;
                    }
                    if (isDdlStart) {
                        // The first DDL supersedes the foreign version of s, which is at or above its txn: it moves
                        // the partition to a directory named after its txn, and the version leaves with the old
                        // directory once the cursor opened before the DDLs lets go of it.
                        final long ddlTxn = getTableTxn("pt");
                        Assert.assertEquals(startName, firstMergeTxn - 3, ddlTxn);
                        final String key = symbols[rnd.nextInt(symbols.length - 1)];
                        printSql("SELECT s, v, ts FROM pt WHERE s::VARCHAR = '" + key + "' AND ts IN '2024-01-01'");
                        final String rowsBefore = sink.toString();
                        try (
                                RecordCursorFactory factory = select("SELECT s, v, ts FROM pt WHERE s = '" + key + "' AND ts IN '2024-01-01'");
                                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                        ) {
                            execute(isDropAddIndexStart ? "ALTER TABLE pt ALTER COLUMN s DROP INDEX" : "ALTER TABLE pt RENAME COLUMN s TO s_old");
                            drainWalQueue();
                            Assert.assertEquals(startName, ddlTxn, getParquetPartitionNameTxn("pt", 0));
                            execute(isDropAddIndexStart ? "ALTER TABLE pt ALTER COLUMN s ADD " + indexDefinition : "ALTER TABLE pt RENAME COLUMN s_old TO s");
                            drainWalQueue();
                            runPurgeJobs();
                            assertStaleCursor(startName + ", the cursor opened before the DDLs", rowsBefore, factory, cursor);
                        }
                        Assert.assertFalse(startName, isWal && engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
                        Assert.assertEquals(startName, firstMergeTxn - 1, getTableTxn("pt"));
                        ddlStarts++;
                    }
                    long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
                    long nextV = 1_000;
                    long maxTimestamp = dayStart + 39 * 1_800_000_000L;
                    for (int batch = 0; batch < batchCount; batch++) {
                        final String key = symbols[rnd.nextInt(symbols.length - 1)];
                        final String indexSql = "SELECT s, v, ts FROM pt WHERE s = '" + key + "' AND ts IN '2024-01-01'";
                        final String fullScanSql = "SELECT s, v, ts FROM pt WHERE s::VARCHAR = '" + key + "' AND ts IN '2024-01-01'";
                        printSql(fullScanSql);
                        final String rowsBefore = sink.toString();
                        final long txnBefore = getTableTxn("pt");
                        // the first two batches pin one shape each, the rest are random
                        final boolean isAppend = batch == 0 || (batch > 1 && rnd.nextBoolean());
                        final int rowCount = 1 + rnd.nextInt(6);
                        final StringSink insert = new StringSink();
                        insert.put("INSERT INTO pt (s, v, ts) VALUES ");
                        for (int i = 0; i < rowCount; i++) {
                            final long timestamp = isAppend ? maxTimestamp + (i + 1) * 1_000_000L : dayStart + rnd.nextLong(maxTimestamp - dayStart);
                            final String symbol = symbols[rnd.nextInt(symbols.length)];
                            insert.put(i > 0 ? ", (" : "(").put(symbol == null ? "NULL" : "'" + symbol + "'").put(", ").put(nextV++).put(", ").put(timestamp).put("::TIMESTAMP)");
                        }
                        if (isAppend) {
                            maxTimestamp += rowCount * 1_000_000L;
                        }
                        Assert.assertTrue(maxTimestamp < dayStart + dayMicros);
                        // the first merge of the first two starts of each index type, and a random quarter of the others
                        final boolean isMsyncFailing = !isAppend && ((start <= 1 && batch == 1) || rnd.nextInt(4) == 0);
                        final String context = indexDefinition + ", " + startName + ", batch " + batch + (isAppend ? ", append " : ", merge ")
                                + (isMsyncFailing ? "with a failing _txn msync " : "") + insert;
                        final boolean isHealingAppend = isIndexAddedWhileDetached && batch == 0;
                        if (isHealingAppend) {
                            // no index cursor opens before the append that builds the missing index: it
                            // would read index files ATTACH did not build, a separate bug
                            execute(insert);
                            execute(insert.toString().replace("INSERT INTO pt ", "INSERT INTO tw "));
                            drainWalQueue();
                        } else {
                            try (RecordCursorFactory factory = select(indexSql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                ff.isArmed.set(isMsyncFailing);
                                if (isMsyncFailing && !isWal) {
                                    try {
                                        execute(insert);
                                        Assert.fail(context + ": the _txn msync must fail");
                                    } catch (CairoException e) {
                                        TestUtils.assertContains(context, e.getFlyweightMessage(), "could not msync");
                                    }
                                } else {
                                    execute(insert);
                                }
                                execute(insert.toString().replace("INSERT INTO pt ", "INSERT INTO tw "));
                                drainWalQueue();
                                if (isMsyncFailing) {
                                    Assert.assertFalse(context, ff.isArmed.get());
                                    if (isWal) {
                                        Assert.assertTrue(context, engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
                                        execute("ALTER TABLE pt RESUME WAL");
                                        drainWalQueue();
                                        landedMsyncFailureMerges[indexDefinitionIndex]++;
                                    } else {
                                        landedNonWalMsyncFailureMerges[indexDefinitionIndex]++;
                                    }
                                    Assert.assertEquals(context, txnBefore + 1, getTableTxn("pt"));
                                }
                                assertStaleCursor(context, rowsBefore, factory, cursor);
                            }
                        }
                        Assert.assertFalse(context, isWal && engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
                        if (isAttached && !isDdlStart && batch == 0) {
                            // the append rewrites the partition, which names the index of the foreign version after its txn
                            Assert.assertNotEquals(context, partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
                            partitionNameTxn = txnBefore;
                            attachedRewrites++;
                        }
                        Assert.assertEquals(context, partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
                        // the commit named the index after the txn it commits over
                        Assert.assertEquals(context, txnBefore, getColumnNameTxn("pt", 0, "s"));
                        if (isHealingAppend) {
                            // the append builds the index it found missing
                            healingAppends++;
                        }
                        // batch 0 is an append, after it s has top 0 in every shape
                        Assert.assertEquals(context, 0, getColumnTop("pt", 0, "s"));
                        if (!isAttached && !isIndexAddedWhileDetached) {
                            shapeBatches[shape.ordinal()][isAppend ? 0 : 1]++;
                        }
                        assertSqlCursors(fullScanSql, indexSql);
                        assertSqlCursors(
                                "SELECT s, v, ts FROM pt WHERE s::VARCHAR IS NULL AND ts IN '2024-01-01'",
                                "SELECT s, v, ts FROM pt WHERE s IS NULL AND ts IN '2024-01-01'"
                        );
                        if (rnd.nextBoolean()) {
                            engine.releaseInactive();
                            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                                purgeJob.run();
                            }
                        }
                    }
                    execute("VACUUM TABLE pt");
                    drainWalQueue();
                    engine.releaseInactive();
                    try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                        purgeJob.run();
                    }
                    execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01', '2024-01-02'");
                    drainWalQueue();
                    // the first row group of 2024-01-02 holds no row of late
                    Assert.assertEquals(4, getColumnTop("pt", 1, "late"));
                    assertSqlCursors("SELECT * FROM tw", "SELECT * FROM pt");
                }
            }
            for (ColumnTopShape shape : ColumnTopShape.values()) {
                Assert.assertTrue(shape + " appends", shapeBatches[shape.ordinal()][0] > 0);
                Assert.assertTrue(shape + " merges", shapeBatches[shape.ordinal()][1] > 0);
            }
            // one per index type
            Assert.assertEquals("appends that build a missing index", 2, healingAppends);
            // the BITMAP attached starts without DDLs, and the two with them
            Assert.assertEquals("first appends that rewrite an attached partition", 2, attachedRewrites);
            Assert.assertEquals("starts with DDLs before the first append", 2, ddlStarts);
            for (int i = 0; i < indexDefinitions.length; i++) {
                Assert.assertTrue(indexDefinitions[i] + " WAL merges with a failing _txn msync", landedMsyncFailureMerges[i] > 0);
                Assert.assertTrue(indexDefinitions[i] + " non-WAL merges with a failing _txn msync", landedNonWalMsyncFailureMerges[i] > 0);
            }
        });
    }

    @Test
    public void testInPlaceIndexRebuildFailureLeavesNoDuplicates() throws Exception {
        // An append fails after it built the new version of the index of s: opening the new key file of
        // k, the next indexed column, fails. RESUME WAL retries the append at the same txn, which
        // re-initializes the files the failed attempt left, so the index of s holds each row once.
        setInPlaceParquetO3Properties();
        final AtomicBoolean isArmed = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, Files.SEPARATOR + "k.k.") && isArmed.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE pt (s SYMBOL INDEX CAPACITY 2, k SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(symRowsInsert(SYM_BASE_ROWS));
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName("pt");
            Assert.assertEquals(-1, getColumnNameTxn("pt", 0, "s"));
            Assert.assertEquals(-1, getColumnNameTxn("pt", 0, "k"));
            // 2_000 'a' rows after the last row of the partition, a second apart
            final String append = "INSERT INTO pt (s, v, ts) SELECT 'a', 1_000 + x, '2024-01-01T11:00:00.000000Z'::TIMESTAMP + x * 1_000_000L FROM long_sequence(2_000)";
            final long txnBefore = getTableTxn("pt");
            isArmed.set(true);
            execute(append);
            drainWalQueue();
            Assert.assertFalse(isArmed.get());
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            Assert.assertEquals(-1, getColumnNameTxn("pt", 0, "s"));

            execute("ALTER TABLE pt RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            Assert.assertEquals(txnBefore, getColumnNameTxn("pt", 0, "s"));
            Assert.assertEquals(txnBefore, getColumnNameTxn("pt", 0, "k"));
            // 4 'a' rows of the partition before the append, plus the 2_000 appended ones
            assertQuery("SELECT count(), min(v), max(v), sum(v) FROM pt WHERE s = 'a' AND ts IN '2024-01-01'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tmin\tmax\tsum
                            2004\t1\t3000\t4001022
                            """);
            assertSqlCursors(
                    "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'a'",
                    "SELECT s, v, ts FROM pt WHERE s = 'a'"
            );
        });
    }

    @Test
    public void testInPlaceIndexRebuildLeavesLiveIndexUntouched() throws Exception {
        // An in-order commit into the parquet partition rebuilds the index of s under the txn it commits
        // over, next to the live s.k and s.v, which readers of the committed txn read: the job never opens
        // them for write.
        setInPlaceParquetO3Properties();
        final LiveIndexTruncateCounter ff = new LiveIndexTruncateCounter();
        assertMemoryLeak(ff, () -> {
            createIndexedParquetTable("INDEX", "TIMESTAMP");
            final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
            Assert.assertEquals(-1, getColumnNameTxn("pt", 0, "s"));
            try (Path path = new Path()) {
                setPartitionPath("pt", 0, path);
                ff.track(path.toString());
            }

            final long txnBefore = getTableTxn("pt");
            execute(symRowsInsert(SYM_APPEND_ROWS));
            drainWalQueue();

            Assert.assertEquals(partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(txnBefore, getColumnNameTxn("pt", 0, "s"));
            Assert.assertTrue(isIndexKeyFilePresent("pt", 0, IndexType.BITMAP, txnBefore));
            Assert.assertEquals(0, ff.getOpenCount("s.k"));
            Assert.assertEquals(0, ff.getOpenCount("s.v"));
            assertQuery(STALE_INDEX_QUERIES[0])
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, SYM_APPEND_ROWS));
        });
    }

    @Test
    public void testInPlaceIndexAtServerDefaults() throws Exception {
        // Server default row group size (100_000) and rewrite thresholds: a 200_001-row parquet partition
        // has 3 row groups and takes both the append and the merge in place
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // s cycles through k0..k6, one row every 100 ms from the start of the day
            execute("INSERT INTO pt SELECT 'k' || (x % 7), x, '2024-01-01'::TIMESTAMP + (x - 1) * 100_000L FROM long_sequence(200_001)");
            execute("INSERT INTO pt VALUES ('k0', 0, '2024-01-02T00:00:00.000000Z')");
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
            final String indexSql = "SELECT count(), min(v), max(v), sum(v) FROM pt WHERE s = 'k3' AND ts IN '2024-01-01'";
            // k3 rows: x = 3, 10, ..., 200_000, i.e. 28_572 rows summing to 3 * 28_572 + 7 * (28_571 * 28_572 / 2)
            final String k3Before = """
                    count\tmin\tmax\tsum
                    28572\t3\t200000\t2857242858
                    """;
            for (boolean isAppend : new boolean[]{true, false}) {
                final String timestamp = isAppend ? "2024-01-01T06:00:00.000000Z" : "2024-01-01T01:00:00.050000Z";
                final long v = isAppend ? 300_000 : 300_001;
                try (RecordCursorFactory factory = select(indexSql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    execute("INSERT INTO pt VALUES ('k3', " + v + ", '" + timestamp + "')");
                    drainWalQueue();
                    assertStaleCursor(
                            isAppend ? "append" : "merge",
                            isAppend ? k3Before : "count\tmin\tmax\tsum\n28573\t3\t300000\t2857542858\n",
                            factory,
                            cursor
                    );
                }
                Assert.assertEquals(partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
                assertSqlCursors(
                        "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'k3'",
                        "SELECT s, v, ts FROM pt WHERE s = 'k3'"
                );
            }
            assertQuery(indexSql)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\tmin\tmax\tsum\n28574\t3\t300001\t2857842859\n");
        });
    }

    @Test
    public void testInPlaceIndexDropIndex() throws Exception {
        // DROP INDEX after a merge; the purge leaves the table readable
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            createIndexedParquetTable("INDEX", "TIMESTAMP");
            execute(symRowsInsert(SYM_MERGE_ROWS));
            drainWalQueue();
            execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
            drainWalQueue();
            engine.releaseInactive();
            releaseSavePointHolds("pt");
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
                setCurrentMicros(currentMicros + 1_000_000);
                purgeJob.run();
            }
            assertQuery("SELECT s, v, ts FROM pt WHERE s = 'a' AND ts IN '2024-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, SYM_MERGE_ROWS));
        });
    }

    @Test
    public void testInPlaceIndexCompiledFactoryReusedAcrossCommits() throws Exception {
        // A factory compiled before an append and a merge, executed after each of them, as a PostgreSQL
        // wire prepared statement is: every execution returns the rows committed before it.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            createIndexedParquetTable("INDEX", "TIMESTAMP");
            try (RecordCursorFactory factory = select(STALE_INDEX_QUERIES[0])) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertStaleCursor("before", expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS), factory, cursor);
                }
                execute(symRowsInsert(SYM_APPEND_ROWS));
                drainWalQueue();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertStaleCursor("after append", expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, SYM_APPEND_ROWS), factory, cursor);
                }
                execute(symRowsInsert(SYM_MERGE_ROWS));
                drainWalQueue();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertStaleCursor(
                            "after merge",
                            expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, SYM_APPEND_ROWS, SYM_MERGE_ROWS),
                            factory,
                            cursor
                    );
                }
            }
        });
    }

    @Test
    public void testInPlaceIndexDedupSkipNoopKeepsColumnVersion() throws Exception {
        // A DEDUP SKIP commit whose rows all duplicate existing rows changes nothing in the parquet
        // partition: the index keeps its column version, and the commit queues no purge task.
        setInPlaceParquetO3Properties();
        final IndexFileOpenCounter ff = new IndexFileOpenCounter();
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE pt (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP SKIP KEYS(ts, s)");
            execute(symRowsInsert(SYM_BASE_ROWS));
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
            final long columnNameTxn = getColumnNameTxn("pt", 0, "s");
            final long txnBefore = getTableTxn("pt");
            final long purgeTasksBefore = engine.getMessageBus().getColumnPurgePubSeq().current();
            try (
                    RecordCursorFactory factory = select(STALE_INDEX_QUERIES[0]);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                ff.clear();
                // duplicates of rows in the first and the second row group
                execute(symRowsInsert(SYM_BASE_ROWS[0], SYM_BASE_ROWS[3], SYM_BASE_ROWS[6]));
                drainWalQueue();
                assertStaleCursor("dedup skip noop", expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS), factory, cursor);
            }
            Assert.assertEquals(partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(columnNameTxn, getColumnNameTxn("pt", 0, "s"));
            Assert.assertEquals(0, ff.getOpenCount("s.k." + txnBefore));
            Assert.assertFalse(isIndexKeyFilePresent("pt", 0, IndexType.BITMAP, txnBefore));
            Assert.assertEquals(purgeTasksBefore, engine.getMessageBus().getColumnPurgePubSeq().current());
            assertQuery(STALE_INDEX_QUERIES[0])
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS));
        });
    }

    @Test
    public void testInPlaceIndexRewriteKeepsColumnVersion() throws Exception {
        // A partition with a single row group takes the rewrite: the index goes into the new partition
        // directory under the same column version, and the stale cursor keeps reading the old directory.
        setInPlaceParquetO3Properties();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        assertMemoryLeak(() -> {
            createIndexedParquetTable("INDEX", "TIMESTAMP");
            final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
            final long columnNameTxn = getColumnNameTxn("pt", 0, "s");
            final long txnBefore = getTableTxn("pt");
            try (
                    RecordCursorFactory factory = select(STALE_INDEX_QUERIES[0]);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                execute(symRowsInsert(SYM_MERGE_ROWS));
                drainWalQueue();
                assertStaleCursor("rewrite", expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS), factory, cursor);
            }
            Assert.assertNotEquals(partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(columnNameTxn, getColumnNameTxn("pt", 0, "s"));
            Assert.assertTrue(isIndexKeyFilePresent("pt", 0, IndexType.BITMAP, columnNameTxn));
            Assert.assertFalse(isIndexKeyFilePresent("pt", 0, IndexType.BITMAP, txnBefore));
            assertQuery(STALE_INDEX_QUERIES[0])
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, SYM_MERGE_ROWS));
        });
    }

    @Test
    public void testInPlaceIndexTwoPartitionsOneCommitWorkerPool() throws Exception {
        // One non-WAL commit, run by a worker pool, merges a row into parquet partition 2024-01-01 and
        // appends a row to parquet partition 2024-01-02. A stale cursor over both and the native partition
        // 2024-01-03 returns its snapshot.
        setInPlaceParquetO3Properties();
        final SymRow[] o3Rows = {
                new SymRow("a", 101, "2024-01-01", "04:30"),
                new SymRow("a", 121, "2024-01-02", "11:30")
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(symRowsInsert(SYM_FIRST_DAY_ROWS));
            execute(symRowsInsert(SYM_SECOND_DAY_ROWS));
            execute(symRowsInsert(SYM_LAST_DAY_ROWS));
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            final long firstDayNameTxn = getParquetPartitionNameTxn("pt", 0);
            final long secondDayNameTxn = getParquetPartitionNameTxn("pt", 1);
            final String sql = "SELECT s, v, ts FROM pt WHERE s = 'a'";
            final WorkerPool pool = new TestWorkerPool(2);
            try {
                WorkerPoolUtils.setupWriterJobs(pool, engine);
                pool.start(LOG);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    execute(symRowsInsert(o3Rows));
                    assertStaleCursor(
                            "two partitions",
                            symRowsText(false, row -> "a".equals(row.s), SYM_ROW_BY_TS, SYM_FIRST_DAY_ROWS, SYM_SECOND_DAY_ROWS, SYM_LAST_DAY_ROWS),
                            factory,
                            cursor
                    );
                }
            } finally {
                pool.halt();
            }
            Assert.assertEquals(firstDayNameTxn, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(secondDayNameTxn, getParquetPartitionNameTxn("pt", 1));
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(symRowsText(false, row -> "a".equals(row.s), SYM_ROW_BY_TS, SYM_FIRST_DAY_ROWS, SYM_SECOND_DAY_ROWS, SYM_LAST_DAY_ROWS, o3Rows));
            assertSqlCursors(
                    "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'a'",
                    sql
            );
        });
    }

    @Test
    public void testStaleIndexCursorKeysAcrossInPlaceO3Bitmap() throws Exception {
        assertStaleIndexCursorsAcrossInPlaceO3("INDEX");
    }

    @Test
    public void testStaleIndexCursorKeysAcrossInPlaceO3BitmapCapacity2() throws Exception {
        // two values per block: every key spans several value blocks, and the append crosses a block boundary
        assertStaleIndexCursorsAcrossInPlaceO3("INDEX CAPACITY 2");
    }

    @Test
    public void testStaleIndexCursorKeysAcrossInPlaceO3Posting() throws Exception {
        assertStaleIndexCursorsAcrossInPlaceO3("INDEX TYPE POSTING");
    }

    @Test
    public void testStaleIndexCursorKeysAcrossInPlaceO3PostingCovering() throws Exception {
        assertStaleIndexCursorsAcrossInPlaceO3("INDEX TYPE POSTING INCLUDE (v)");
    }

    @Test
    public void testAttachedForeignIndexTwoIndexedColumns() throws Exception {
        // A merge into a partition attached from another table with two indexed columns, s and t: one of them
        // carries a foreign version, the other the default version. A foreign version at or above the txn of the
        // merge, in either column, sends the partition to a rewrite, which names that index after the txn and keeps
        // the name of the other. Version 2, the name txn of the partition directory, is below the txn: the merge
        // updates both indexes in place. Both indexes answer as a full scan does.
        setInPlaceParquetO3Properties();
        final String[] symbolColumnNames = {"s", "t"};
        assertMemoryLeak(() -> {
            for (String foreignColumnName : symbolColumnNames) {
                for (long foreignNameTxn : new long[]{31, 2}) {
                    for (boolean isWal : new boolean[]{true, false}) {
                        final String otherColumnName = foreignColumnName.equals("s") ? "t" : "s";
                        final String context = foreignColumnName + " at foreign version " + foreignNameTxn + (isWal ? ", WAL" : ", non-WAL");
                        execute("DROP TABLE IF EXISTS pt");
                        execute("DROP TABLE IF EXISTS src");
                        createAttachedForeignParquetTable(symbolColumnNames, "s SYMBOL INDEX, t SYMBOL INDEX", isWal, "TIMESTAMP", "", SYM_ATTACHED_ROWS, foreignNameTxn, foreignColumnName);
                        final long otherColumnNameTxn = getColumnNameTxn("pt", 0, otherColumnName);
                        Assert.assertTrue(context, otherColumnNameTxn < 3);
                        final boolean isRewrite = foreignNameTxn >= 3;
                        final long rewriteCount = O3ParquetCounters.getRewriteCount();

                        execute(twoSymbolRowsInsert("pt", SYM_MERGE_ROWS));
                        drainWalQueue();
                        assertNotSuspended(context);
                        Assert.assertEquals(context, rewriteCount + (isRewrite ? 1 : 0), O3ParquetCounters.getRewriteCount());
                        Assert.assertEquals(context, isRewrite ? 3 : 2, getParquetPartitionNameTxn("pt", 0));
                        Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, foreignColumnName));
                        // a rewrite keeps the committed name of an index below the txn, an in-place update moves it to the txn
                        Assert.assertEquals(context, isRewrite ? otherColumnNameTxn : 3, getColumnNameTxn("pt", 0, otherColumnName));
                        assertIndexMatchesFullScan("s");
                        assertIndexMatchesFullScan("t");
                        assertQuery("SELECT t, v, ts FROM pt WHERE t = 'a' AND ts IN '2024-01-01'")
                                .noLeakCheck()
                                .timestamp("ts")
                                .returns(expectedStaleIndexQueryResult(0, false, SYM_ATTACHED_ROWS, SYM_MERGE_ROWS).replace("s\tv", "t\tv"));

                        engine.releaseInactive();
                        releaseSavePointHolds("pt");
                        runPurgeJobs();
                        assertIndexMatchesFullScan("s");
                        assertIndexMatchesFullScan("t");
                    }
                }
            }
        });
    }

    @Test
    public void testAttachedForeignNonIndexedSymbolStaysInPlace() throws Exception {
        // u, a SYMBOL column without an index, carries the foreign version 31 in the attached partition, the indexed
        // s the default version. The merge at txn 3 rebuilds no index of u: it updates the partition in place.
        setInPlaceParquetO3Properties();
        final String[] symbolColumnNames = {"s", "u"};
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable(symbolColumnNames, "s SYMBOL INDEX, u SYMBOL", isWal, "TIMESTAMP", "", SYM_ATTACHED_ROWS, 31, "u");
                final long inPlaceCount = O3ParquetCounters.getInPlaceCount();
                execute(symbolRowsInsert("pt", symbolColumnNames, "v", SYM_MERGE_ROWS));
                drainWalQueue();
                assertNotSuspended(context);
                Assert.assertEquals(context, inPlaceCount + 1, O3ParquetCounters.getInPlaceCount());
                Assert.assertEquals(context, 2, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 31, getColumnNameTxn("pt", 0, "u"));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                assertAttachedRows(context, SYM_MERGE_ROWS);
                assertQuery("SELECT u, v, ts FROM pt WHERE u = 'a' AND ts IN '2024-01-01'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expectedStaleIndexQueryResult(0, false, SYM_ATTACHED_ROWS, SYM_MERGE_ROWS).replace("s\tv", "u\tv"));
            }
        });
    }

    @Test
    public void testAttachedForeignIndexPostingRenames() throws Exception {
        // The merge at txn 3 into a partition whose POSTING index carries the foreign version 31 rewrites the
        // partition and names the index after txn 3 in the new directory. No cursor stays open across the merge: a
        // POSTING index copied from another table hides the rows its chain stamped with a txn above the reader's, a
        // separate bug.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String indexDefinition : new String[]{"INDEX TYPE POSTING", "INDEX TYPE POSTING INCLUDE (v)"}) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String context = indexDefinition + (isWal ? ", WAL" : ", non-WAL");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("DROP TABLE IF EXISTS src");
                    createAttachedForeignParquetTable(indexDefinition, isWal, 31);
                    final long rewriteCount = O3ParquetCounters.getRewriteCount();
                    execute(symRowsInsert(SYM_MERGE_ROWS));
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, rewriteCount + 1, O3ParquetCounters.getRewriteCount());
                    Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                    Assert.assertTrue(context, isIndexKeyFilePresent("pt", 0, IndexType.POSTING, 3));
                    Assert.assertFalse(context, isIndexKeyFilePresent("pt", 0, IndexType.POSTING, 31));
                    assertAttachedRows(context, SYM_MERGE_ROWS);
                    if (indexDefinition.contains("INCLUDE")) {
                        assertQuery(STALE_INDEX_QUERIES[0])
                                .noLeakCheck()
                                .timestamp("ts")
                                .noRandomAccess()
                                .expectSize()
                                .withPlanContaining("CoveringIndex on: s")
                                .withBatchPlanContaining("Index Scan", "covering index: s")
                                .returns(expectedStaleIndexQueryResult(0, false, SYM_ATTACHED_ROWS, SYM_MERGE_ROWS));
                    }
                }
            }
        });
    }

    @Test
    public void testAttachedForeignIndexCoveredColumnRenamed() throws Exception {
        // s carries the foreign version 31, and so does t, a POSTING index that INCLUDEs s: the UPDATE of s in the
        // source table rebuilt it. The merge at txn 3 rewrites the partition and names both indexes after txn 3. The
        // covering sidecars of t carry the name txn of the column they cover, so they must name s after txn 3 too.
        setInPlaceParquetO3Properties();
        final String[] symbolColumnNames = {"s", "t"};
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable(
                        symbolColumnNames,
                        "s SYMBOL INDEX, t SYMBOL INDEX TYPE POSTING INCLUDE (s, v)",
                        isWal,
                        "TIMESTAMP",
                        "",
                        SYM_ATTACHED_ROWS,
                        31,
                        "s"
                );
                // No query reads t before the merge rebuilds it: a POSTING index copied from another table hides the
                // rows its chain stamped with a txn above the reader's, a separate bug.
                Assert.assertEquals(context, 31, getColumnNameTxn("pt", 0, "t"));
                execute(twoSymbolRowsInsert("pt", SYM_MERGE_ROWS));
                drainWalQueue();
                assertNotSuspended(context);
                Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "t"));
                assertCoveredSymbolRows(context, SYM_ATTACHED_ROWS, SYM_MERGE_ROWS);
                engine.releaseInactive();
                releaseSavePointHolds("pt");
                runPurgeJobs();
                assertCoveredSymbolRows(context + ", after the purge", SYM_ATTACHED_ROWS, SYM_MERGE_ROWS);
            }
        });
    }

    @Test
    public void testAttachedForeignIndexCompiledFactoryAcrossRewrite() throws Exception {
        // A factory compiled before the merge that rewrites the attached partition, as a PostgreSQL wire prepared
        // statement is, reads the rewritten index, and the one the next merge updates in place
        setInPlaceParquetO3Properties();
        final SymRow[] secondMergeRows = {
                new SymRow("a", 111, "2024-01-01", "01:30"),
                new SymRow(null, 112, "2024-01-01", "07:30")
        };
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable("INDEX", isWal, 31);
                try (RecordCursorFactory factory = select(STALE_INDEX_QUERIES[0])) {
                    execute(symRowsInsert(SYM_MERGE_ROWS));
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertStaleCursor(context + ", after the rewrite", expectedStaleIndexQueryResult(0, false, SYM_ATTACHED_ROWS, SYM_MERGE_ROWS), factory, cursor);
                    }
                    execute(symRowsInsert(secondMergeRows));
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 4, getColumnNameTxn("pt", 0, "s"));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertStaleCursor(
                                context + ", after the in-place merge",
                                expectedStaleIndexQueryResult(0, false, SYM_ATTACHED_ROWS, SYM_MERGE_ROWS, secondMergeRows),
                                factory,
                                cursor
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testAttachedForeignIndexRewriteIndexOpenFailure() throws Exception {
        // The merge at txn 3 rewrites the attached partition with the foreign version 31 and fails to open the key
        // file of the index it names after txn 3 in the new directory. Nothing is committed: the partition keeps its
        // directory and its foreign version, the new directory goes, and the retry lands.
        setInPlaceParquetO3Properties();
        final ConvertToNativeFailingFacade ff = new ConvertToNativeFailingFacade("pt");
        assertMemoryLeak(ff, () -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable("INDEX", isWal, 31);
                ff.arm(false, "s.k.3");
                if (isWal) {
                    execute(symRowsInsert(SYM_MERGE_ROWS));
                    drainWalQueue();
                    Assert.assertTrue(context, engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
                } else {
                    try {
                        execute(symRowsInsert(SYM_MERGE_ROWS));
                        Assert.fail(context + ": the merge must fail");
                    } catch (CairoException e) {
                        TestUtils.assertContains(context, e.getFlyweightMessage(), "bulk update failed and will be rolled back");
                    }
                }
                Assert.assertTrue(context, ff.hasFired());
                engine.releaseInactive();
                Assert.assertEquals(context, 3, getTableTxn("pt"));
                Assert.assertEquals(context, 2, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 31, getColumnNameTxn("pt", 0, "s"));
                Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-01", 3)).exists());
                assertAttachedRows(context + ", after the failure");

                if (isWal) {
                    execute("ALTER TABLE pt RESUME WAL");
                    drainWalQueue();
                    assertNotSuspended(context);
                } else {
                    execute(symRowsInsert(SYM_MERGE_ROWS));
                }
                Assert.assertEquals(context, 4, getTableTxn("pt"));
                Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                assertAttachedRows(context + ", after the retry", SYM_MERGE_ROWS);
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDedupSkip() throws Exception {
        // DEDUP SKIP: a resend of rows the attached partition holds leaves it as it is, its foreign version 31
        // included. The resend plus one new row rewrites the partition and names the index after its txn.
        setInPlaceParquetO3Properties();
        final SymRow[] newRows = {new SymRow("a", 105, "2024-01-01", "05:30")};
        final SymRow[] resendAndNewRows = Arrays.copyOf(SYM_ATTACHED_ROWS, SYM_ATTACHED_ROWS.length + 1);
        resendAndNewRows[SYM_ATTACHED_ROWS.length] = newRows[0];
        assertMemoryLeak(() -> {
            createAttachedForeignParquetTable(new String[]{"s"}, "s SYMBOL INDEX", true, "TIMESTAMP", " DEDUP SKIP KEYS(ts, s)", SYM_ATTACHED_ROWS, 31, "s");
            final long rewriteCount = O3ParquetCounters.getRewriteCount();
            final long dedupIdenticalCount = O3ParquetCounters.getDedupIdenticalCount();
            execute(symRowsInsert(SYM_ATTACHED_ROWS));
            drainWalQueue();
            assertNotSuspended("resend");
            Assert.assertEquals(dedupIdenticalCount + 1, O3ParquetCounters.getDedupIdenticalCount());
            Assert.assertEquals(rewriteCount, O3ParquetCounters.getRewriteCount());
            Assert.assertEquals(2, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(31, getColumnNameTxn("pt", 0, "s"));
            Assert.assertEquals("[s.k.31, s.v.31]", listColumnFiles("pt", 0, "s"));
            assertAttachedRows("resend");

            final long txnBefore = getTableTxn("pt");
            execute(symRowsInsert(resendAndNewRows));
            drainWalQueue();
            assertNotSuspended("resend and a new row");
            Assert.assertEquals(rewriteCount + 1, O3ParquetCounters.getRewriteCount());
            Assert.assertEquals(txnBefore, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(txnBefore, getColumnNameTxn("pt", 0, "s"));
            assertAttachedRows("resend and a new row", newRows);
        });
    }

    @Test
    public void testAttachedForeignIndexReplaceRange() throws Exception {
        // A replace commit over [04:00, 07:59:59] of the attached partition with the foreign version 31, bringing one
        // row at 05:30: it rewrites the partition without the row group the range covers, and names the index after
        // its txn
        setInPlaceParquetO3Properties();
        final SymRow[] newRows = {new SymRow("a", 105, "2024-01-01", "05:30")};
        final SymRow[] keptRows = Arrays.stream(SYM_ATTACHED_ROWS)
                .filter(row -> row.time.compareTo("04:00") < 0 || row.time.compareTo("08:00") >= 0)
                .toArray(SymRow[]::new);
        final long dayStart = 1_704_067_200_000_000L; // 2024-01-01T00:00:00Z
        assertMemoryLeak(() -> {
            createAttachedForeignParquetTable("INDEX", true, 31);
            final long rewriteCount = O3ParquetCounters.getRewriteCount();
            ParquetCommitTestUtils.replace(
                    engine,
                    sqlExecutionContext,
                    "pt",
                    "SELECT 'a' s, 105 v FROM long_sequence(1)",
                    dayStart + 4 * Micros.HOUR_MICROS,
                    dayStart + 8 * Micros.HOUR_MICROS - Micros.SECOND_MICROS,
                    dayStart + 5 * Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS
            );
            drainWalQueue();
            assertNotSuspended("replace");
            Assert.assertEquals(rewriteCount + 1, O3ParquetCounters.getRewriteCount());
            Assert.assertEquals(3, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(3, getColumnNameTxn("pt", 0, "s"));
            assertStaleIndexQueryRows("replace", false, new SymRow[][]{keptRows, SYM_ATTACH_TARGET_ROWS, newRows});
            assertIndexMatchesFullScan("s");
        });
    }

    @Test
    public void testAttachedForeignIndexLastPartitionAppends() throws Exception {
        // The attached partition, with s at the foreign version 31, is the last partition of a WAL table, which
        // converts it to parquet. The first in-order append into it rewrites it and names the index after its txn,
        // the next one updates it in place.
        setInPlaceParquetO3Properties();
        // partition 2023-12-31, its symbols in the order SYM_ATTACHED_ROWS first uses them
        final SymRow[] firstDayRows = Arrays.stream(SYM_ATTACH_TARGET_ROWS)
                .map(row -> new SymRow(row.s, row.v, "2023-12-31", row.time))
                .toArray(SymRow[]::new);
        final SymRow[] firstAppendRows = Arrays.copyOf(SYM_APPEND_ROWS, 2);
        final SymRow[] secondAppendRows = Arrays.copyOfRange(SYM_APPEND_ROWS, 2, SYM_APPEND_ROWS.length);
        assertMemoryLeak(() -> {
            createAttachedForeignLastParquetPartition(firstDayRows, 31);
            final long rewriteCount = O3ParquetCounters.getRewriteCount();
            final long inPlaceCount = O3ParquetCounters.getInPlaceCount();
            final long firstAppendTxn = getTableTxn("pt");
            execute(symRowsInsert(firstAppendRows));
            drainWalQueue();
            assertNotSuspended("first append");
            Assert.assertEquals(rewriteCount + 1, O3ParquetCounters.getRewriteCount());
            Assert.assertEquals(firstAppendTxn, getParquetPartitionNameTxn("pt", 1));
            Assert.assertEquals(firstAppendTxn, getColumnNameTxn("pt", 1, "s"));

            final long secondAppendTxn = getTableTxn("pt");
            execute(symRowsInsert(secondAppendRows));
            drainWalQueue();
            assertNotSuspended("second append");
            Assert.assertEquals(rewriteCount + 1, O3ParquetCounters.getRewriteCount());
            Assert.assertEquals(inPlaceCount + 1, O3ParquetCounters.getInPlaceCount());
            Assert.assertEquals(firstAppendTxn, getParquetPartitionNameTxn("pt", 1));
            Assert.assertEquals(secondAppendTxn, getColumnNameTxn("pt", 1, "s"));
            assertStaleIndexQueryRows("appends", false, new SymRow[][]{SYM_ATTACHED_ROWS, firstDayRows, firstAppendRows, secondAppendRows});
            assertIndexMatchesFullScan("s");
        });
    }

    @Test
    public void testAttachedForeignIndexRenamedAcrossDetachAttach() throws Exception {
        // The merge that rewrites the attached partition names the index after its txn. The partition keeps that name
        // across DETACH and ATTACH, which brings _cv back with it, so the next merge updates it in place.
        setInPlaceParquetO3Properties();
        final SymRow[] secondMergeRows = {
                new SymRow("a", 111, "2024-01-01", "01:30"),
                new SymRow("d", 112, "2024-01-01", "07:30")
        };
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable("INDEX", isWal, 31);
                final long firstRewriteCount = O3ParquetCounters.getRewriteCount();
                execute(symRowsInsert(SYM_MERGE_ROWS));
                drainWalQueue();
                Assert.assertEquals(context, firstRewriteCount + 1, O3ParquetCounters.getRewriteCount());
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                reattachPartition("2024-01-01");
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                assertAttachedRows(context + ", after ATTACH", SYM_MERGE_ROWS);

                final long rewriteCount = O3ParquetCounters.getRewriteCount();
                final long txnBefore = getTableTxn("pt");
                execute(symRowsInsert(secondMergeRows));
                drainWalQueue();
                assertNotSuspended(context);
                Assert.assertEquals(context, rewriteCount, O3ParquetCounters.getRewriteCount());
                Assert.assertEquals(context, txnBefore, getColumnNameTxn("pt", 0, "s"));
                assertAttachedRows(context + ", after the merge", SYM_MERGE_ROWS, secondMergeRows);
            }
        });
    }

    @Test
    public void testAttachedForeignIndexTxnCommitFailureRollback() throws Exception {
        // Non-WAL, a partition attached with the foreign version 31: the _cv commit lands, the _txn commit
        // fails. rollback() restores _cv, the index answers as committed, and the next commit lands.
        setInPlaceParquetO3Properties();
        final TxnExtendFailingFacade ff = new TxnExtendFailingFacade("pt");
        final SymRow[] o3Rows = txnExtendingMergeRows();
        assertMemoryLeak(ff, () -> {
            createAttachedForeignParquetTable("INDEX", false, 31);
            ff.isArmed.set(true);
            assertExceptionNoLeakCheck(symRowsInsert(o3Rows), -1, "No space left");
            Assert.assertFalse(ff.isArmed.get());
            engine.releaseInactive();
            Assert.assertEquals(3, getTableTxn("pt"));
            // the rewrite did not land: the partition keeps its directory and the foreign version
            Assert.assertEquals(2, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(31, getColumnNameTxn("pt", 0, "s"));
            assertAttachedRows("after the rollback");

            execute(symRowsInsert(o3Rows));
            Assert.assertEquals(3, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(3, getColumnNameTxn("pt", 0, "s"));
            assertAttachedRows("after the retry", o3Rows);
        });
    }

    @Test
    public void testAttachedForeignIndexTxnMsyncFailureLands() throws Exception {
        // Non-WAL, a partition attached with the foreign version 31: the _txn commit switches its record
        // and then fails to msync it, so the commit landed. rollback() keeps the committed index.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setInPlaceParquetO3Properties();
        final TxnMsyncFailingFacade ff = new TxnMsyncFailingFacade("pt");
        final SymRow[] o3Rows = txnExtendingMergeRows();
        assertMemoryLeak(ff, () -> {
            createAttachedForeignParquetTable("INDEX", false, 31);
            ff.isArmed.set(true);
            assertExceptionNoLeakCheck(symRowsInsert(o3Rows), -1, "could not msync");
            Assert.assertFalse(ff.isArmed.get());
            Assert.assertEquals(4, getTableTxn("pt"));
            // the rewrite landed with the index named after its txn
            Assert.assertEquals(3, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(3, getColumnNameTxn("pt", 0, "s"));
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            assertAttachedRows("after the landed commit", o3Rows);
        });
    }

    @Test
    public void testAttachedForeignIndexTxnMsyncFailureWal() throws Exception {
        // WAL, a partition attached with the foreign version 31: the _txn commit switches its record and
        // then fails to msync it, so the commit landed. The apply job discards the writer; after RESUME
        // WAL the index answers, across VACUUM TABLE and later commits too.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setInPlaceParquetO3Properties();
        final TxnMsyncFailingFacade ff = new TxnMsyncFailingFacade("pt");
        assertMemoryLeak(ff, () -> {
            createAttachedForeignParquetTable("INDEX", true, 31);
            final TableToken tableToken = engine.verifyTableName("pt");
            ff.isArmed.set(true);
            execute(symRowsInsert(SYM_MERGE_ROWS));
            drainWalQueue();
            Assert.assertFalse(ff.isArmed.get());
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
            execute("ALTER TABLE pt RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            Assert.assertEquals(4, getTableTxn("pt"));
            // the rewrite landed with the index named after its txn
            Assert.assertEquals(3, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(3, getColumnNameTxn("pt", 0, "s"));
            assertAttachedRows("after RESUME WAL", SYM_MERGE_ROWS);

            execute("VACUUM TABLE pt");
            drainWalQueue();
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            Assert.assertEquals(4, getTableTxn("pt"));

            // appends to partition 2024-01-02 move the table txn above 31
            final SymRow[] appendRows = new SymRow[28];
            for (int i = 0; i < appendRows.length; i++) {
                appendRows[i] = new SymRow("b", 200 + i, "2024-01-02", String.format("05:%02d", i));
                execute(symRowsInsert(appendRows[i]));
                drainWalQueue();
            }
            Assert.assertEquals(32, getTableTxn("pt"));
            execute("VACUUM TABLE pt");
            drainWalQueue();
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            assertAttachedRows("after VACUUM TABLE at txn 32", SYM_MERGE_ROWS, appendRows);
        });
    }

    @Test
    public void testAttachedForeignIndexTwoMergesAcrossRestart() throws Exception {
        // The index a merge into the attached partition updated survives a writer and reader restart,
        // and the next merge updates it again.
        setInPlaceParquetO3Properties();
        final SymRow[] secondMergeRows = {
                new SymRow("d", 111, "2024-01-01", "01:30"),
                new SymRow(null, 112, "2024-01-01", "07:30")
        };
        assertMemoryLeak(() -> {
            createAttachedForeignParquetTable("INDEX", true, 31);
            execute(symRowsInsert(SYM_MERGE_ROWS));
            drainWalQueue();
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            // the first merge rewrote the partition and named the index after its txn
            Assert.assertEquals(3, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(3, getColumnNameTxn("pt", 0, "s"));
            assertAttachedRows("after the restart", SYM_MERGE_ROWS);

            Assert.assertEquals(4, getTableTxn("pt"));
            final long inPlaceCount = O3ParquetCounters.getInPlaceCount();
            execute(symRowsInsert(secondMergeRows));
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
            Assert.assertEquals(inPlaceCount + 1, O3ParquetCounters.getInPlaceCount());
            Assert.assertEquals(3, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(4, getColumnNameTxn("pt", 0, "s"));
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            assertAttachedRows("after two merges", SYM_MERGE_ROWS, secondMergeRows);
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndex() throws Exception {
        // DROP INDEX after a merge into the attached partition; the purge leaves the table readable
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            createAttachedForeignParquetTable("INDEX", true, 31);
            execute(symRowsInsert(SYM_MERGE_ROWS));
            drainWalQueue();
            execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
            drainWalQueue();
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
                setCurrentMicros(currentMicros + 1_000_000);
                purgeJob.run();
            }
            assertQuery(STALE_INDEX_QUERIES[0])
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedStaleIndexQueryResult(0, false, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS, SYM_MERGE_ROWS));
        });
    }

    @Test
    public void testAttachedForeignIndexConvertToNative() throws Exception {
        // CONVERT TO NATIVE after a merge into the attached partition writes s and its index into the
        // native directory and purges the parquet one. Native O3 commits into the middle and after the end
        // then maintain that index.
        setInPlaceParquetO3Properties();
        final SymRow[] nativeMergeRows = {
                new SymRow("d", 111, "2024-01-01", "01:30"),
                new SymRow(null, 112, "2024-01-01", "07:30")
        };
        assertMemoryLeak(() -> {
            for (String indexDefinition : new String[]{"INDEX", "INDEX TYPE POSTING"}) {
                final String context = indexDefinition;
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable(indexDefinition, true, 31);
                execute(symRowsInsert(SYM_MERGE_ROWS));
                drainWalQueue();
                final String parquetDir;
                try (Path path = new Path()) {
                    setPartitionPath("pt", 0, path);
                    parquetDir = path.toString();
                }
                execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                drainWalQueue();
                Assert.assertEquals(context, PartitionFormat.NATIVE, getPartitionFormat("pt"));
                assertAttachedRows(context + ", native", SYM_MERGE_ROWS);
                engine.releaseInactive();
                // under ADAPTIVE the parquet directory goes once no save point names it
                releaseSavePointHolds("pt");
                try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                    purgeJob.run();
                }
                Assert.assertFalse(context, new File(parquetDir).exists());

                execute(symRowsInsert(nativeMergeRows));
                execute(symRowsInsert(SYM_APPEND_ROWS));
                drainWalQueue();
                assertAttachedRows(context + ", native O3", SYM_MERGE_ROWS, nativeMergeRows, SYM_APPEND_ROWS);
            }
        });
    }

    @Test
    public void testAttachedForeignIndexAppendRewritesThenMergesInPlace() throws Exception {
        // The in-order commit at txn 3 into the attached partition finds the index at the foreign version 31, at
        // or above its txn: it rewrites the partition and names the index after txn 3 in the new directory. The
        // merge at txn 4 then updates the partition in place and rebuilds the index under txn 4. BITMAP only: a
        // POSTING index copied from another table hides the rows its chain stamped with a txn above the reader's, a
        // separate bug.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String indexDefinition : new String[]{"INDEX", "INDEX CAPACITY 2"}) {
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable(indexDefinition, true, 31);
                final long rewriteCount = O3ParquetCounters.getRewriteCount();
                execute(symRowsInsert(SYM_APPEND_ROWS));
                drainWalQueue();
                Assert.assertEquals(indexDefinition, rewriteCount + 1, O3ParquetCounters.getRewriteCount());
                Assert.assertEquals(indexDefinition, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(indexDefinition, 3, getColumnNameTxn("pt", 0, "s"));
                assertAttachedRows(indexDefinition + ", append", SYM_APPEND_ROWS);

                final long inPlaceCount = O3ParquetCounters.getInPlaceCount();
                execute(symRowsInsert(SYM_MERGE_ROWS));
                drainWalQueue();
                Assert.assertEquals(indexDefinition, inPlaceCount + 1, O3ParquetCounters.getInPlaceCount());
                Assert.assertEquals(indexDefinition, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(indexDefinition, 4, getColumnNameTxn("pt", 0, "s"));
                assertAttachedRows(indexDefinition + ", merge", SYM_APPEND_ROWS, SYM_MERGE_ROWS);
            }
        });
    }

    @Test
    public void testAttachedForeignIndexRewriteRenamesForeignVersion() throws Exception {
        // A single row group takes the rewrite: the index goes into the new partition directory under the txn of
        // the merge, not under the foreign version 31, which a later in-place commit at txn 31 would rebuild
        setInPlaceParquetO3Properties();
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        assertMemoryLeak(() -> {
            createAttachedForeignParquetTable("INDEX", true, 31);
            final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
            execute(symRowsInsert(SYM_MERGE_ROWS));
            drainWalQueue();
            Assert.assertNotEquals(partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(3, getColumnNameTxn("pt", 0, "s"));
            Assert.assertEquals("[s.k.3, s.v.3]", listColumnFiles("pt", 0, "s"));
            assertAttachedRows("rewrite", SYM_MERGE_ROWS);
        });
    }

    @Test
    public void testAttachedForeignIndexTwoPartitionsOneCommitWorkerPool() throws Exception {
        // One non-WAL commit, run by a worker pool, merges a row into two attached parquet partitions
        // whose s carries the foreign versions 10 and 20.
        setInPlaceParquetO3Properties();
        final SymRow[] thirdDayRows = {
                new SymRow("a", 91, "2024-01-03", "01:00"),
                new SymRow("b", 92, "2024-01-03", "02:00"),
                new SymRow("", 93, "2024-01-03", "03:00"),
                new SymRow("c", 94, "2024-01-03", "04:00")
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(symRowsInsert(SYM_ATTACHED_ROWS).replace("INSERT INTO pt ", "INSERT INTO src "));
            execute(symRowsInsert(SYM_SECOND_DAY_ROWS).replace("INSERT INTO pt ", "INSERT INTO src "));
            updateSourceColumnAtTxn(0, 10);
            updateSourceColumnAtTxn(1, 20);
            execute("CREATE TABLE pt (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(symRowsInsert(thirdDayRows));
            copyPartitionFromSource(0, "2024-01-01");
            copyPartitionFromSource(1, "2024-01-02");
            engine.releaseAllWriters();
            execute("ALTER TABLE pt ATTACH PARTITION LIST '2024-01-01', '2024-01-02'");
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            // a commit per attached and per converted partition
            Assert.assertEquals(5, getTableTxn("pt"));
            final String sql = "SELECT s, v, ts FROM pt WHERE s = 'a'";
            final WorkerPool pool = new TestWorkerPool(2);
            try {
                WorkerPoolUtils.setupWriterJobs(pool, engine);
                pool.start(LOG);
                // no cursor stays open across the commit
                execute(symRowsInsert(SYM_TWO_DAY_MERGE_ROWS));
            } finally {
                pool.halt();
            }
            // both foreign versions are at or above the txn: the commit rewrote both partitions and named their
            // indexes after its txn
            for (int partitionIndex = 0; partitionIndex < 2; partitionIndex++) {
                Assert.assertEquals(5, getParquetPartitionNameTxn("pt", partitionIndex));
                Assert.assertEquals(5, getColumnNameTxn("pt", partitionIndex, "s"));
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(symRowsText(false, row -> "a".equals(row.s), SYM_ROW_BY_TS, SYM_ATTACHED_ROWS, SYM_SECOND_DAY_ROWS, thirdDayRows, SYM_TWO_DAY_MERGE_ROWS));
            assertIndexMatchesFullScan("s");
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
        });
    }

    @Test
    public void testAttachedForeignIndexAllNullSymbol() throws Exception {
        // the attached partition holds no s value but NULL
        setInPlaceParquetO3Properties();
        final SymRow[] nullRows = new SymRow[8];
        for (int i = 0; i < nullRows.length; i++) {
            nullRows[i] = new SymRow(null, i + 1, "2024-01-01", "0" + i + ":00");
        }
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(symRowsInsert(nullRows).replace("INSERT INTO pt ", "INSERT INTO src "));
            updateSourceColumnAtTxn(0, 31);
            execute("CREATE TABLE pt (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(symRowsInsert(SYM_ATTACH_TARGET_ROWS));
            attachFromSource(0, "2024-01-01");
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute(symRowsInsert(SYM_MERGE_ROWS));
            Assert.assertEquals(3, getColumnNameTxn("pt", 0, "s"));
            assertQuery(STALE_INDEX_QUERIES[1])
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(symRowsText(false, row -> row.s == null && row.day.equals("2024-01-01"), SYM_ROW_BY_TS, nullRows, SYM_MERGE_ROWS));
            assertQuery(STALE_INDEX_QUERIES[0])
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("s\tv\tts\na\t101\t2024-01-01T00:30:00.000000Z\n");
            assertIndexMatchesFullScan("s");
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
        });
    }

    @Test
    public void testAttachedForeignIndexAtServerDefaults() throws Exception {
        // Server default row group size (100_000) and rewrite thresholds: a merge into a 200_001-row
        // partition attached with foreign version 31 rewrites it once, naming the index after its txn, and
        // the next commit into it updates it in place
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            // s cycles through k1..k6, k0, one row every 100 ms from the start of the day
            execute("INSERT INTO src SELECT 'k' || (x % 7), x, '2024-01-01'::TIMESTAMP + (x - 1) * 100_000L FROM long_sequence(200_001)");
            updateSourceColumnAtTxn(0, 31);
            execute("CREATE TABLE pt (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // the symbols in the order src first uses them, so that they take the keys the copied s.d holds
            execute("INSERT INTO pt SELECT 'k' || (x % 7), 0, '2024-01-02'::TIMESTAMP + x * 1_000_000L FROM long_sequence(7)");
            drainWalQueue();
            attachFromSource(0, "2024-01-01");
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            Assert.assertEquals(3, getTableTxn("pt"));
            execute("INSERT INTO pt VALUES ('k3', 300_001, '2024-01-01T01:00:00.050000Z')");
            drainWalQueue();
            Assert.assertEquals(3, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(3, getColumnNameTxn("pt", 0, "s"));
            // k3 rows: x = 3, 10, ..., 200_000, i.e. 28_572 rows summing to 3 * 28_572 + 7 * (28_571 * 28_572 / 2), plus 300_001
            assertQuery("SELECT count(), min(v), max(v), sum(v) FROM pt WHERE s = 'k3' AND ts IN '2024-01-01'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\tmin\tmax\tsum\n28573\t3\t300001\t2857542859\n");
            assertSqlCursors(
                    "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'k3'",
                    "SELECT s, v, ts FROM pt WHERE s = 'k3'"
            );

            // past the last row of the partition, 05:33:20
            execute("INSERT INTO pt VALUES ('k3', 300_002, '2024-01-01T06:00:00.000000Z')");
            drainWalQueue();
            Assert.assertEquals(3, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(4, getColumnNameTxn("pt", 0, "s"));
            // plus 300_002
            assertQuery("SELECT count(), min(v), max(v), sum(v) FROM pt WHERE s = 'k3' AND ts IN '2024-01-01'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\tmin\tmax\tsum\n28574\t3\t300002\t2857842861\n");
            assertSqlCursors(
                    "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'k3'",
                    "SELECT s, v, ts FROM pt WHERE s = 'k3'"
            );
        });
    }

    @Test
    public void testAttachedForeignIndexOneCommitAtForeignVersionAdaptive() throws Exception {
        assertAttachedForeignIndexOneCommitAtForeignVersion("adaptive");
    }

    @Test
    public void testAttachedForeignIndexOneCommitAtForeignVersionNosync() throws Exception {
        assertAttachedForeignIndexOneCommitAtForeignVersion("nosync");
    }

    @Test
    public void testAttachedForeignIndexTwoCommitsThenPurgeAdaptive() throws Exception {
        assertAttachedForeignIndexTwoCommitsThenPurge("adaptive");
    }

    @Test
    public void testAttachedForeignIndexTwoCommitsThenPurgeNosync() throws Exception {
        assertAttachedForeignIndexTwoCommitsThenPurge("nosync");
    }

    @Test
    public void testAttachedForeignIndexTwoCommitsThenPurgeSync() throws Exception {
        assertAttachedForeignIndexTwoCommitsThenPurge("sync");
    }

    @Test
    public void testAttachedForeignIndexVersionBoundary() throws Exception {
        // The merge at txn 3 into the attached partition rewrites it when the committed version of the index is at
        // or above txn 3, and names the index after txn 3. Version 2, the name txn of the partition directory, is
        // below it: the merge updates the partition in place. Either way the next merge updates it in place.
        setInPlaceParquetO3Properties();
        final SymRow[] secondMergeRows = {
                new SymRow("d", 111, "2024-01-01", "01:30"),
                new SymRow(null, 112, "2024-01-01", "07:30")
        };
        assertMemoryLeak(() -> {
            for (long foreignNameTxn : new long[]{3, 4, 31, 2}) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String context = "foreign version " + foreignNameTxn + (isWal ? ", WAL" : ", non-WAL");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("DROP TABLE IF EXISTS src");
                    createAttachedForeignParquetTable("INDEX", isWal, foreignNameTxn);
                    final boolean isRewrite = foreignNameTxn >= 3;
                    long rewriteCount = O3ParquetCounters.getRewriteCount();
                    long inPlaceCount = O3ParquetCounters.getInPlaceCount();
                    execute(symRowsInsert(SYM_MERGE_ROWS));
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, rewriteCount + (isRewrite ? 1 : 0), O3ParquetCounters.getRewriteCount());
                    Assert.assertEquals(context, inPlaceCount + (isRewrite ? 0 : 1), O3ParquetCounters.getInPlaceCount());
                    Assert.assertEquals(context, isRewrite ? 3 : 2, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                    assertAttachedRows(context + ", first merge", SYM_MERGE_ROWS);

                    rewriteCount = O3ParquetCounters.getRewriteCount();
                    inPlaceCount = O3ParquetCounters.getInPlaceCount();
                    execute(symRowsInsert(secondMergeRows));
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, rewriteCount, O3ParquetCounters.getRewriteCount());
                    Assert.assertEquals(context, inPlaceCount + 1, O3ParquetCounters.getInPlaceCount());
                    Assert.assertEquals(context, isRewrite ? 3 : 2, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 4, getColumnNameTxn("pt", 0, "s"));
                    engine.releaseInactive();
                    releaseSavePointHolds("pt");
                    runPurgeJobs();
                    Assert.assertEquals(context, "[s.k.4, s.v.4]", listColumnFiles("pt", 0, "s"));
                    assertAttachedRows(context + ", second merge", SYM_MERGE_ROWS, secondMergeRows);
                }
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDropAddIndexThenMergeAdaptive() throws Exception {
        assertAttachedForeignIndexDdlPairThenMerge("adaptive", true);
    }

    @Test
    public void testAttachedForeignIndexDropAddIndexThenMergeNosync() throws Exception {
        assertAttachedForeignIndexDdlPairThenMerge("nosync", true);
    }

    @Test
    public void testAttachedForeignIndexRenameRoundTripThenMergeAdaptive() throws Exception {
        assertAttachedForeignIndexDdlPairThenMerge("adaptive", false);
    }

    @Test
    public void testAttachedForeignIndexRenameRoundTripThenMergeNosync() throws Exception {
        assertAttachedForeignIndexDdlPairThenMerge("nosync", false);
    }

    @Test
    public void testAttachedForeignIndexDropIndexMovesPartition() throws Exception {
        // DROP INDEX at txn 3 on the attached partition. A foreign version at or above txn 3 leaves with the partition
        // directory: DROP INDEX moves the partition to a directory named after its txn and queues no purge of the
        // version, so the cursors opened before it keep reading it until they let go. Version 2, the name txn of the
        // partition directory, is below txn 3: its purge waits for the cursors, as for any superseded version.
        // Version 3, the txn of DROP INDEX itself, is left out: DROP INDEX at the txn of an attached version deletes
        // the index ADD INDEX then builds, a separate bug.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (long foreignNameTxn : new long[]{4, 31, 2}) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String context = "foreign version " + foreignNameTxn + (isWal ? ", WAL" : ", non-WAL");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("DROP TABLE IF EXISTS src");
                    createAttachedForeignParquetTable("INDEX", isWal, foreignNameTxn);
                    final boolean isMoved = foreignNameTxn >= 3;
                    final String oldDir = partitionDir("pt", "2024-01-01", 2);
                    final long nativePartitionNameTxn = getPartitionNameTxn("pt", 1);
                    final ObjList<RecordCursorFactory> factories = new ObjList<>();
                    final ObjList<RecordCursor> cursors = new ObjList<>();
                    try {
                        openStaleIndexCursors(factories, cursors);
                        execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                        drainWalQueue();
                        assertNotSuspended(context);
                        runPurgeJobs();
                        assertStaleIndexCursors(context + ", after DROP INDEX", factories, cursors, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS);
                        // the cursors hold the version they read
                        Assert.assertEquals(context, "[s.k." + foreignNameTxn + ", s.v." + foreignNameTxn + "]", listColumnFiles(oldDir, "s"));
                        Assert.assertEquals(context, isMoved ? 3 : 2, getParquetPartitionNameTxn("pt", 0));
                        Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                        if (isMoved) {
                            Assert.assertEquals(context, "[]", listColumnFiles("pt", 0, "s"));
                        }
                        // the native partition keeps its directory
                        Assert.assertEquals(context, nativePartitionNameTxn, getPartitionNameTxn("pt", 1));
                    } finally {
                        Misc.freeObjList(cursors);
                        Misc.freeObjList(factories);
                    }
                    engine.releaseInactive();
                    releaseSavePointHolds("pt");
                    runPurgeJobs();
                    Assert.assertEquals(context, isMoved, !new File(oldDir).exists());
                    Assert.assertEquals(context, "[]", listColumnFiles("pt", 0, "s"));

                    execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX");
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, "[s.k.3, s.v.3]", listColumnFiles("pt", 0, "s"));
                    assertAttachedRows(context + ", after ADD INDEX");
                }
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndexMovesPartitionsAtOrAboveTxn() throws Exception {
        // Two attached parquet partitions with s at foreign versions, and DROP INDEX at txn 5: the partitions whose
        // version is at or above the txn move to new directories, the one at version 3 keeps its own. u, a SYMBOL
        // column without an index, has no index to rebuild in a moved partition.
        setInPlaceParquetO3Properties();
        final String[] symbolColumnNames = {"s", "u"};
        final SymRow[] thirdDayRows = {
                new SymRow("a", 91, "2024-01-03", "01:00"),
                new SymRow("b", 92, "2024-01-03", "02:00"),
                new SymRow("", 93, "2024-01-03", "03:00"),
                new SymRow("c", 94, "2024-01-03", "04:00")
        };
        assertMemoryLeak(() -> {
            for (long firstForeignNameTxn : new long[]{3, 10}) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String context = "first partition at foreign version " + firstForeignNameTxn + (isWal ? ", WAL" : ", non-WAL");
                    final boolean isFirstPartitionMoved = firstForeignNameTxn >= 5;
                    execute("DROP TABLE IF EXISTS pt");
                    execute("DROP TABLE IF EXISTS src");
                    execute("CREATE TABLE src (s SYMBOL INDEX, u SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute(symbolRowsInsert("src", symbolColumnNames, "v", SYM_ATTACHED_ROWS));
                    execute(symbolRowsInsert("src", symbolColumnNames, "v", SYM_SECOND_DAY_ROWS));
                    updateSourceColumnAtTxn(0, firstForeignNameTxn);
                    updateSourceColumnAtTxn(1, 20);
                    execute("CREATE TABLE pt (s SYMBOL INDEX, u SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
                    execute(symbolRowsInsert("pt", symbolColumnNames, "v", thirdDayRows));
                    drainWalQueue();
                    copyPartitionFromSource(0, "2024-01-01");
                    copyPartitionFromSource(1, "2024-01-02");
                    engine.releaseAllWriters();
                    execute("ALTER TABLE pt ATTACH PARTITION LIST '2024-01-01', '2024-01-02'");
                    drainWalQueue();
                    execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
                    drainWalQueue();
                    // a commit per attached and per converted partition
                    Assert.assertEquals(context, 5, getTableTxn("pt"));
                    final long firstPartitionNameTxn = getParquetPartitionNameTxn("pt", 0);
                    final long secondPartitionNameTxn = getParquetPartitionNameTxn("pt", 1);
                    final long lastPartitionNameTxn = getPartitionNameTxn("pt", 2);

                    execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, isFirstPartitionMoved ? 5 : firstPartitionNameTxn, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 5, getParquetPartitionNameTxn("pt", 1));
                    Assert.assertEquals(context, lastPartitionNameTxn, getPartitionNameTxn("pt", 2));
                    Assert.assertEquals(context, 5, getColumnNameTxn("pt", 0, "s"));
                    Assert.assertEquals(context, 5, getColumnNameTxn("pt", 1, "s"));
                    engine.releaseInactive();
                    releaseSavePointHolds("pt");
                    runPurgeJobs();
                    Assert.assertEquals(context, isFirstPartitionMoved, !new File(partitionDir("pt", "2024-01-01", firstPartitionNameTxn)).exists());
                    Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-02", secondPartitionNameTxn)).exists());
                    Assert.assertEquals(context, "[]", listColumnFiles("pt", 0, "s"));
                    Assert.assertEquals(context, "[]", listColumnFiles("pt", 1, "s"));
                    Assert.assertEquals(context, "[]", listColumnFiles("pt", 0, "u"));
                    Assert.assertEquals(context, "[]", listColumnFiles("pt", 1, "u"));

                    execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX");
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, "[s.k.5, s.v.5]", listColumnFiles("pt", 0, "s"));
                    Assert.assertEquals(context, "[s.k.5, s.v.5]", listColumnFiles("pt", 1, "s"));
                    assertQuery("SELECT s, v, ts FROM pt WHERE s = 'a'")
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns(symRowsText(false, row -> "a".equals(row.s), SYM_ROW_BY_TS, SYM_ATTACHED_ROWS, SYM_SECOND_DAY_ROWS, thirdDayRows));
                    assertIndexMatchesFullScan("s");
                    assertQuery("SELECT u, v, ts FROM pt WHERE u = 'a'")
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns(symRowsText(false, row -> "a".equals(row.s), SYM_ROW_BY_TS, SYM_ATTACHED_ROWS, SYM_SECOND_DAY_ROWS, thirdDayRows).replace("s\tv\tts", "u\tv\tts"));
                }
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndexMovesAllNullPartition() throws Exception {
        // the attached partition holds no s value but NULL, at the foreign version 31
        setInPlaceParquetO3Properties();
        final SymRow[] nullRows = new SymRow[8];
        for (int i = 0; i < nullRows.length; i++) {
            nullRows[i] = new SymRow(null, i + 1, "2024-01-01", "0" + i + ":00");
        }
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable(new String[]{"s"}, "s SYMBOL INDEX", isWal, "TIMESTAMP", "", nullRows, 31, "s");
                execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                drainWalQueue();
                assertNotSuspended(context);
                Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX");
                drainWalQueue();
                assertNotSuspended(context);
                Assert.assertEquals(context, "[s.k.3, s.v.3]", listColumnFiles("pt", 0, "s"));
                assertQuery(STALE_INDEX_QUERIES[1])
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(symRowsText(false, row -> row.s == null && row.day.equals("2024-01-01"), SYM_ROW_BY_TS, nullRows));
                assertIndexMatchesFullScan("s");
                engine.releaseInactive();
                releaseSavePointHolds("pt");
                runPurgeJobs();
                Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-01", 2)).exists());
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndexMovesPartitionNanos() throws Exception {
        // a TIMESTAMP_NS table, the attached partition's s at the foreign version 31
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable(new String[]{"s"}, "s SYMBOL INDEX", isWal, "TIMESTAMP_NS", "", SYM_ATTACHED_ROWS, 31, "s");
                execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                drainWalQueue();
                assertNotSuspended(context);
                Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX");
                drainWalQueue();
                assertNotSuspended(context);
                Assert.assertEquals(context, "[s.k.3, s.v.3]", listColumnFiles("pt", 0, "s"));
                assertStaleIndexQueryRows(context, true, new SymRow[][]{SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS});
                assertIndexMatchesFullScan("s");
                engine.releaseInactive();
                releaseSavePointHolds("pt");
                runPurgeJobs();
                Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-01", 2)).exists());
            }
        });
    }

    @Test
    public void testAttachedForeignIndexRenameMovesPartition() throws Exception {
        // RENAME COLUMN s TO s2 at txn 3 on the attached partition. A foreign version of s at or above txn 3, the
        // txn of RENAME itself included, leaves with the partition directory: RENAME moves the partition to a
        // directory named after its txn, builds the index there under the new name, and queues no purge of the
        // version. Version 2, the name txn of the partition directory, is linked under the new name in place, and
        // its purge waits for the cursors opened before RENAME.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (long foreignNameTxn : new long[]{3, 4, 31, 2}) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String context = "foreign version " + foreignNameTxn + (isWal ? ", WAL" : ", non-WAL");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("DROP TABLE IF EXISTS src");
                    createAttachedForeignParquetTable("INDEX", isWal, foreignNameTxn);
                    final boolean isMoved = foreignNameTxn >= 3;
                    final String oldDir = partitionDir("pt", "2024-01-01", 2);
                    final ObjList<RecordCursorFactory> factories = new ObjList<>();
                    final ObjList<RecordCursor> cursors = new ObjList<>();
                    try {
                        openStaleIndexCursors(factories, cursors);
                        execute("ALTER TABLE pt RENAME COLUMN s TO s2");
                        drainWalQueue();
                        assertNotSuspended(context);
                        runPurgeJobs();
                        assertStaleIndexCursors(context + ", after RENAME", factories, cursors, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS);
                        // the cursors hold the version they read
                        Assert.assertEquals(context, "[s.k." + foreignNameTxn + ", s.v." + foreignNameTxn + "]", listColumnFiles(oldDir, "s"));
                        Assert.assertEquals(context, isMoved ? 3 : 2, getParquetPartitionNameTxn("pt", 0));
                        Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s2"));
                        Assert.assertEquals(context, "[s2.k.3, s2.v.3]", listColumnFiles("pt", 0, "s2"));
                        if (isMoved) {
                            Assert.assertEquals(context, "[]", listColumnFiles("pt", 0, "s"));
                        }
                    } finally {
                        Misc.freeObjList(cursors);
                        Misc.freeObjList(factories);
                    }
                    engine.releaseInactive();
                    releaseSavePointHolds("pt");
                    runPurgeJobs();
                    Assert.assertEquals(context, isMoved, !new File(oldDir).exists());
                    Assert.assertEquals(context, "[]", listColumnFiles("pt", 0, "s"));
                    Assert.assertEquals(context, "[s2.k.3, s2.v.3]", listColumnFiles("pt", 0, "s2"));
                    assertRenamedAttachedRows(context + ", after RENAME", "s2");
                }
            }
        });
    }

    @Test
    public void testAttachedForeignIndexRenameMovesPostingPartition() throws Exception {
        // As testAttachedForeignIndexRenameMovesPartition, for POSTING indexes and the foreign version 31. No cursor
        // stays open across RENAME: a POSTING index copied from another table hides the rows its chain stamped with
        // a txn above the reader's, a separate bug.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String indexDefinition : new String[]{"INDEX TYPE POSTING", "INDEX TYPE POSTING INCLUDE (v)"}) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String context = indexDefinition + (isWal ? ", WAL" : ", non-WAL");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("DROP TABLE IF EXISTS src");
                    createAttachedForeignParquetTable(indexDefinition, isWal, 31);
                    execute("ALTER TABLE pt RENAME COLUMN s TO s2");
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s2"));
                    Assert.assertTrue(context, isIndexKeyFilePresent("pt", 0, IndexType.POSTING, "s2", 3));
                    Assert.assertEquals(context, "[]", listColumnFiles("pt", 0, "s"));
                    assertRenamedAttachedRows(context + ", after RENAME", "s2");
                    if (indexDefinition.contains("INCLUDE")) {
                        assertQuery(renameSymbolColumn(STALE_INDEX_QUERIES[0], "s2"))
                                .noLeakCheck()
                                .timestamp("ts")
                                .noRandomAccess()
                                .expectSize()
                                .withPlanContaining("CoveringIndex on: s2")
                                .withBatchPlanContaining("Index Scan", "covering index: s2")
                                .returns(expectedStaleIndexQueryResult(0, false, SYM_ATTACHED_ROWS).replace("s\tv\tts", "s2\tv\tts"));
                    }
                    engine.releaseInactive();
                    releaseSavePointHolds("pt");
                    runPurgeJobs();
                    Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-01", 2)).exists());
                    assertRenamedAttachedRows(context + ", after the purge", "s2");
                }
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndexRebuildsOtherIndexes() throws Exception {
        // s carries the foreign version 31, and so does t, a POSTING index that INCLUDEs s: the UPDATE of s in the
        // source table rebuilt it. DROP INDEX on s at txn 3 moves the partition to a new directory and rebuilds t
        // there, under its own name, with covering sidecars that name s after txn 3. No cursor stays open across
        // DROP INDEX, and no query reads t before it: a POSTING index copied from another table hides the rows its
        // chain stamped with a txn above the reader's, a separate bug.
        setInPlaceParquetO3Properties();
        final String[] symbolColumnNames = {"s", "t"};
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable(
                        symbolColumnNames,
                        "s SYMBOL INDEX, t SYMBOL INDEX TYPE POSTING INCLUDE (s, v)",
                        isWal,
                        "TIMESTAMP",
                        "",
                        SYM_ATTACHED_ROWS,
                        31,
                        "s"
                );
                execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                drainWalQueue();
                assertNotSuspended(context);
                Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                Assert.assertEquals(context, 31, getColumnNameTxn("pt", 0, "t"));
                Assert.assertEquals(context, "[]", listColumnFiles("pt", 0, "s"));
                Assert.assertTrue(context, isIndexKeyFilePresent("pt", 0, IndexType.POSTING, "t", 31));
                assertCoveredSymbolRows(context, SYM_ATTACHED_ROWS);
                assertIndexMatchesFullScan("t");
                engine.releaseInactive();
                releaseSavePointHolds("pt");
                runPurgeJobs();
                Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-01", 2)).exists());
                assertCoveredSymbolRows(context + ", after the purge", SYM_ATTACHED_ROWS);
                assertIndexMatchesFullScan("t");
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndexMoveRepairsStaleColumnTop() throws Exception {
        // QuestDB 9.3.4 - 10.0.1 kept the _cv column top of a column across an in-place merge that wrote its values
        // into the rows below the top, see StaleParquetColumnTopTest. Here t has such a top, 6 of the 12 rows of the
        // attached partition, whose s carries the foreign version 31. No statement leaves such a top now, and no
        // fixture has a foreign version, so the test writes the top through the writer. DROP INDEX on s moves the
        // partition and rebuilds the index of t in the new directory: it zeroes the stale tops first, as ADD INDEX
        // does, and the index covers the rows below the old top.
        setInPlaceParquetO3Properties();
        final String[] symbolColumnNames = {"s", "t"};
        assertMemoryLeak(() -> {
            createAttachedForeignParquetTable(symbolColumnNames, "s SYMBOL INDEX, t SYMBOL INDEX", false, "TIMESTAMP", "", SYM_ATTACHED_ROWS, 31, "s");
            try (TableWriter writer = getWriter("pt")) {
                writer.getColumnVersionWriter().upsertColumnTop(writer.getPartitionTimestamp(0), writer.getMetadata().getColumnIndex("t"), 6);
                writer.commit();
            }
            Assert.assertEquals(4, getTableTxn("pt"));
            Assert.assertEquals(6, getColumnTop("pt", 0, "t"));
            assertExceptionNoLeakCheck(
                    "SELECT t, v, ts FROM pt WHERE t = 'a'",
                    -1,
                    STALE_PARQUET_INDEX_ERROR + ", rebuild it with ALTER TABLE pt FORCE REINDEX PARQUET PARTITION LIST '2024-01-01'"
                            + " [table=pt, partition=2024-01-01, index=t, column=t]"
            );

            execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
            Assert.assertEquals(4, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(4, getColumnNameTxn("pt", 0, "s"));
            for (String columnName : new String[]{"s", "t", "v", "ts"}) {
                Assert.assertEquals(columnName, 0, getColumnTop("pt", 0, columnName));
            }
            Assert.assertEquals("[]", listColumnFiles("pt", 0, "s"));
            Assert.assertEquals("[t.k, t.v]", listColumnFiles("pt", 0, "t"));
            // rows 0 and 3, v 1 and 4, are below the old top
            assertQuery("SELECT t, v, ts FROM pt WHERE t = 'a'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Index forward scan on: t")
                    .withBatchPlanContaining("Frame Scan", "filter: t = 'a'")
                    .returns(symRowsText(false, row -> "a".equals(row.s), SYM_ROW_BY_TS, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS).replace("s\tv\tts", "t\tv\tts"));
            assertIndexMatchesFullScan("t");
        });
    }

    @Test
    public void testAttachedForeignIndexRenameCoveredByPosting() throws Exception {
        // As testAttachedForeignIndexDropIndexRebuildsOtherIndexes, RENAME COLUMN s TO s2 at txn 3: the partition
        // moves to a new directory, which holds the index of s2 under txn 3, and t's covering sidecars name s2 after
        // txn 3.
        setInPlaceParquetO3Properties();
        final String[] symbolColumnNames = {"s", "t"};
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable(
                        symbolColumnNames,
                        "s SYMBOL INDEX, t SYMBOL INDEX TYPE POSTING INCLUDE (s, v)",
                        isWal,
                        "TIMESTAMP",
                        "",
                        SYM_ATTACHED_ROWS,
                        31,
                        "s"
                );
                execute("ALTER TABLE pt RENAME COLUMN s TO s2");
                drainWalQueue();
                assertNotSuspended(context);
                Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s2"));
                Assert.assertEquals(context, "[s2.k.3, s2.v.3]", listColumnFiles("pt", 0, "s2"));
                assertRenamedCoveredSymbolRows(context);
                engine.releaseInactive();
                releaseSavePointHolds("pt");
                runPurgeJobs();
                Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-01", 2)).exists());
                assertRenamedCoveredSymbolRows(context + ", after the purge");
                assertIndexMatchesFullScan("s2");
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndexMoveLinkFailure() throws Exception {
        // DROP INDEX at txn 3 fails to link data.parquet into the new directory of the attached partition, whose s
        // carries the foreign version 31. Nothing is committed, the new directory goes, and the retry moves the
        // partition.
        assertAttachedForeignIndexDropIndexMoveFailure("data.parquet", "could not create hard link");
    }

    @Test
    public void testAttachedForeignIndexDropIndexMoveNativeLinkFailure() throws Exception {
        // DROP INDEX at txn 3 moves the attached partition, whose s carries the foreign version 31, and then fails to
        // link the data of s under txn 3 in the native partition 2024-01-02. DROP INDEX removes the new directory of
        // the moved partition and reloads _txn and _cv, and the retry moves the partition.
        assertAttachedForeignIndexDropIndexMoveFailure("s.d", "cannot hardLink");
    }

    @Test
    public void testAttachedForeignIndexDropIndexMoveFailureOnBusyWriter() throws Exception {
        // DROP INDEX on s runs on the command queue of a writer the test holds, and no rollback follows a failed
        // command there: the writer goes on with what DROP INDEX left. In table pt of
        // testAttachedForeignIndexDropIndexMoveNativeLinkFailure, DROP INDEX at txn 3 moves the attached partition,
        // whose s carries the foreign version 31, then fails to link the data of s under txn 3 in the native partition
        // 2024-01-02. In an all-native table, it fails to link that of 2024-01-01, which no move precedes. DROP INDEX
        // removes the new directory and reloads _txn and _cv either way, so the writer commits its next row on the
        // state of before it.
        setInPlaceParquetO3Properties();
        final ConvertToNativeFailingFacade ff = new ConvertToNativeFailingFacade("pt");
        final String[] symbolColumnNames = {"s", "t"};
        final SymRow[] newRows = {new SymRow("a", 95, "2024-01-02", "05:00")};
        assertMemoryLeak(ff, () -> {
            for (boolean isParquet : new boolean[]{true, false}) {
                final String context = isParquet ? "attached parquet partition" : "all-native";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                if (isParquet) {
                    createAttachedForeignParquetTable(symbolColumnNames, "s SYMBOL INDEX, t SYMBOL INDEX", false, "TIMESTAMP", "", SYM_ATTACHED_ROWS, 31, "s");
                } else {
                    execute("CREATE TABLE pt (s SYMBOL INDEX, t SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute(twoSymbolRowsInsert("pt", SYM_ATTACHED_ROWS));
                    execute(twoSymbolRowsInsert("pt", SYM_ATTACH_TARGET_ROWS));
                }
                final long txn = getTableTxn("pt");
                final long partitionNameTxn = getPartitionNameTxn("pt", 0);
                final long columnNameTxn = getColumnNameTxn("pt", 0, "s");
                Assert.assertEquals(context, isParquet ? 31 : -1, columnNameTxn);
                try (TableWriter writer = getWriter("pt")) {
                    final int columnIndex = writer.getMetadata().getColumnIndex("s");
                    ff.arm(false, "s.d");
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        final CompiledQuery cq = compiler.compile("ALTER TABLE pt ALTER COLUMN s DROP INDEX", sqlExecutionContext);
                        try (OperationFuture fut = cq.execute(eventSubSequence)) {
                            writer.tick();
                            fut.await();
                        }
                        Assert.fail(context + ": DROP INDEX must fail");
                    } catch (SqlException | CairoException e) {
                        TestUtils.assertContains(context, e.getMessage(), "cannot remove index for [txn=" + txn + ", table=pt, column=s]");
                        TestUtils.assertContains(context, e.getMessage(), "cannot hardLink");
                    }
                    Assert.assertTrue(context, ff.hasFired());
                    Assert.assertEquals(context, txn, writer.getTxn());
                    Assert.assertEquals(context, partitionNameTxn, writer.getPartitionNameTxn(0));
                    Assert.assertEquals(context, columnNameTxn, writer.getColumnNameTxn(writer.getPartitionTimestamp(0), columnIndex));
                    Assert.assertEquals(context, -1, writer.getColumnNameTxn(writer.getPartitionTimestamp(1), columnIndex));
                    if (isParquet) {
                        Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-01", txn)).exists());
                    }
                    // 2024-01-02T05:00
                    final TableWriter.Row row = writer.newRow(1_704_153_600_000_000L + 5 * Micros.HOUR_MICROS);
                    row.putSym(columnIndex, "a");
                    row.putSym(writer.getMetadata().getColumnIndex("t"), "a");
                    row.putInt(writer.getMetadata().getColumnIndex("v"), 95);
                    row.append();
                    writer.commit();
                }
                Assert.assertEquals(context, txn + 1, getTableTxn("pt"));
                Assert.assertEquals(context, partitionNameTxn, getPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, columnNameTxn, getColumnNameTxn("pt", 0, "s"));
                assertSColumnIndexed(context, true);
                assertAttachedRows(context + ", after the commit", newRows);
                assertIndexMatchesFullScan("t");
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndexMoveRebuildFailure() throws Exception {
        // DROP INDEX on s at txn 3 moves the attached partition, whose s carries the foreign version 31, and fails to
        // open the key file of t when it rebuilds the index of t in the new directory
        assertAttachedForeignIndexDropIndexMoveFailure("t.k", "could not open");
    }

    @Test
    public void testAttachedForeignIndexDropIndexMoveDirectoryFailures() throws Exception {
        // DROP INDEX at txn 3 moves the attached partition, whose s carries the foreign version 31, to a new directory
        // and fails on the way: data.parquet or _pm of the partition is missing, the new directory cannot be created,
        // or, after the link of data.parquet failed, it cannot be removed. Nothing is committed, and the retry moves
        // the partition, into the directory the failed attempt could not remove too.
        setInPlaceParquetO3Properties();
        final PartitionMoveFailingFacade ff = new PartitionMoveFailingFacade();
        final String[] faults = {"missing data.parquet", "missing _pm", "mkdirs", "rmdir"};
        assertMemoryLeak(ff, () -> {
            for (String fault : faults) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String context = fault + (isWal ? ", WAL" : ", non-WAL");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("DROP TABLE IF EXISTS src");
                    createAttachedForeignParquetTable("INDEX", isWal, 31);
                    final String error;
                    switch (fault) {
                        case "missing data.parquet" -> {
                            ff.missingFileName.set("2024-01-01.2" + Files.SEPARATOR + TableUtils.PARQUET_PARTITION_NAME);
                            error = "could not link parquet partition file";
                        }
                        case "missing _pm" -> {
                            ff.missingFileName.set("2024-01-01.2" + Files.SEPARATOR + TableUtils.PARQUET_METADATA_FILE_NAME);
                            error = "could not link parquet partition file";
                        }
                        case "mkdirs" -> {
                            ff.failingMkdirsDir.set("2024-01-01.3");
                            error = "could not create directories";
                        }
                        default -> {
                            ff.failingHardLinkFileName.set("2024-01-01.2" + Files.SEPARATOR + TableUtils.PARQUET_PARTITION_NAME);
                            ff.failingRmdirDir.set("2024-01-01.3");
                            error = "could not create hard link";
                        }
                    }
                    if (isWal) {
                        execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                        drainWalQueue();
                        final TableToken tableToken = engine.verifyTableName("pt");
                        Assert.assertTrue(context, engine.getTableSequencerAPI().isSuspended(tableToken));
                        TestUtils.assertContains(context, engine.getTableSequencerAPI().getTxnTracker(tableToken).getErrorMessage(), error);
                    } else {
                        try {
                            execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                            Assert.fail(context + ": DROP INDEX must fail");
                        } catch (CairoException e) {
                            TestUtils.assertContains(context, e.getFlyweightMessage(), "cannot remove index for [txn=3, table=pt, column=s]");
                            TestUtils.assertContains(context, e.getFlyweightMessage(), error);
                        }
                    }
                    Assert.assertTrue(context, ff.hasFired());
                    Assert.assertEquals(context, 3, getTableTxn("pt"));
                    Assert.assertEquals(context, 2, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 31, getColumnNameTxn("pt", 0, "s"));
                    // a directory the failed attempt could not remove stays until the retry takes it
                    Assert.assertEquals(context, fault.equals("rmdir"), new File(partitionDir("pt", "2024-01-01", 3)).exists());
                    assertSColumnIndexed(context, true);
                    assertAttachedRows(context + ", after the failure");

                    if (isWal) {
                        execute("ALTER TABLE pt RESUME WAL");
                        drainWalQueue();
                        assertNotSuspended(context);
                    } else {
                        execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                    }
                    Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                    assertSColumnIndexed(context, false);
                    execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX");
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, "[s.k.3, s.v.3]", listColumnFiles("pt", 0, "s"));
                    assertAttachedRows(context + ", after the retry and ADD INDEX");
                }
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndexMoveTxnMsyncFailure() throws Exception {
        // DROP INDEX at txn 3 moves the attached partition, whose s carries the foreign version 31, and the msync of
        // _txn fails after the commit switched its record: DROP INDEX landed, with the partition in its new directory
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setInPlaceParquetO3Properties();
        final TxnMsyncFailingFacade ff = new TxnMsyncFailingFacade("pt");
        assertMemoryLeak(ff, () -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable("INDEX", isWal, 31);
                ff.isArmed.set(true);
                if (isWal) {
                    execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                    drainWalQueue();
                    Assert.assertTrue(context, engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
                    execute("ALTER TABLE pt RESUME WAL");
                    drainWalQueue();
                    assertNotSuspended(context);
                } else {
                    try {
                        execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                        Assert.fail(context + ": the _txn msync must fail");
                    } catch (CairoError e) {
                        // the writer is distressed
                        TestUtils.assertContains(context, e.getMessage(), "could not msync");
                    }
                }
                Assert.assertFalse(context, ff.isArmed.get());
                // the distressed writer goes; the next one removes the directory version _txn does not name
                engine.releaseInactive();
                try (TableWriter writer = getWriter("pt")) {
                    Assert.assertEquals(context, 4, writer.getTxn());
                }
                Assert.assertEquals(context, 4, getTableTxn("pt"));
                Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                assertSColumnIndexed(context, false);
                releaseSavePointHolds("pt");
                runPurgeJobs();
                Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-01", 2)).exists());
                assertQuery("SELECT s, v, ts FROM pt")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns(symRowsText(false, row -> true, SYM_ROW_BY_TS, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS));
            }
        });
    }

    @Test
    public void testAttachedForeignIndexRenameMoveFailure() throws Exception {
        // RENAME COLUMN s TO s2 at txn 3 fails to link data.parquet into the new directory of the attached partition,
        // whose s carries the foreign version 31. The writer reopens with the column named s, its foreign version and
        // its directory, and the retry moves the partition.
        setInPlaceParquetO3Properties();
        final ConvertToNativeFailingFacade ff = new ConvertToNativeFailingFacade("pt");
        assertMemoryLeak(ff, () -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable("INDEX", isWal, 31);
                ff.arm(false, "data.parquet");
                if (isWal) {
                    execute("ALTER TABLE pt RENAME COLUMN s TO s2");
                    drainWalQueue();
                    Assert.assertTrue(context, engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
                } else {
                    try {
                        execute("ALTER TABLE pt RENAME COLUMN s TO s2");
                        Assert.fail(context + ": RENAME must fail");
                    } catch (CairoError e) {
                        // the writer is distressed
                        TestUtils.assertContains(context, e.getMessage(), "could not create hard link");
                    }
                }
                Assert.assertTrue(context, ff.hasFired());
                // the reopened writer brings _meta back from _todo
                engine.releaseInactive();
                try (TableWriter writer = getWriter("pt")) {
                    Assert.assertEquals(context, 3, writer.getTxn());
                }
                Assert.assertEquals(context, 3, getTableTxn("pt"));
                assertSColumnIndexed(context, true);
                Assert.assertEquals(context, 2, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 31, getColumnNameTxn("pt", 0, "s"));
                Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-01", 3)).exists());
                assertAttachedRows(context + ", after the failure");

                if (isWal) {
                    execute("ALTER TABLE pt RESUME WAL");
                    drainWalQueue();
                    assertNotSuspended(context);
                } else {
                    execute("ALTER TABLE pt RENAME COLUMN s TO s2");
                }
                Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s2"));
                assertRenamedAttachedRows(context + ", after the retry", "s2");
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndexOnLastPartition() throws Exception {
        // The attached partition is the last partition of a WAL table, with s at the foreign version 5, the txn of
        // the append after DROP INDEX at txn 3 and ADD INDEX at txn 4. DROP INDEX moves the partition to a new
        // directory, and the appends at txns 5 and 6 update it in place.
        assertAttachedForeignIndexDdlOnLastPartition(true);
    }

    @Test
    public void testAttachedForeignIndexRenameOnLastPartition() throws Exception {
        // As testAttachedForeignIndexDropIndexOnLastPartition, with RENAME COLUMN s TO s2 at txn 3
        assertAttachedForeignIndexDdlOnLastPartition(false);
    }

    @Test
    public void testAttachedForeignIndexDropIndexColdPartitionStays() throws Exception {
        // A cold partition has no local data to link into a new directory version: DROP INDEX leaves it in its
        // directory, as REINDEX does
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            createAttachedForeignParquetTable("INDEX", false, 31);
            try (TableWriter writer = getWriter("pt")) {
                writer.getTxWriter().setPartitionParquetGenerated(0, false);
                writer.getTxWriter().setPartitionRemote(0, true);
                writer.bumpPartitionTableVersion();
                writer.commit();
            }
            Assert.assertEquals(4, getTableTxn("pt"));
            execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
            Assert.assertEquals(2, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(4, getColumnNameTxn("pt", 0, "s"));
            Assert.assertFalse(new File(partitionDir("pt", "2024-01-01", 4)).exists());
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndexRemotePartitionKeepsRemoteBit() throws Exception {
        // A partition uploaded to the object store that keeps its local data moves to a new directory version as any
        // other, and stays marked remote: its parquet file does not change
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            createAttachedForeignParquetTable("INDEX", false, 31);
            try (TableWriter writer = getWriter("pt")) {
                writer.getTxWriter().setPartitionRemote(0, true);
                writer.bumpPartitionTableVersion();
                writer.commit();
            }
            Assert.assertEquals(4, getTableTxn("pt"));
            execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
            Assert.assertEquals(4, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(4, getColumnNameTxn("pt", 0, "s"));
            try (TableReader reader = getReader("pt")) {
                Assert.assertTrue(reader.getTxFile().isPartitionRemote(0));
            }
            assertQuery("SELECT s, v, ts FROM pt")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(symRowsText(false, row -> true, SYM_ROW_BY_TS, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS));
        });
    }

    @Test
    public void testAttachedForeignIndexDdlReadOnlyPartitionStays() throws Exception {
        // The attached partition, detached and attached back through a soft link, is read-only and keeps the foreign
        // version 31 of s. It cannot move off its volume, and no in-place commit reaches it: DROP INDEX and RENAME
        // COLUMN leave it in its directory. Windows has no soft-linked partitions: Files.softLink() creates a file
        // link there, which ATTACH cannot read as a directory.
        Assume.assumeFalse(Os.isWindows());
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (boolean isDropIndex : new boolean[]{true, false}) {
                final String context = isDropIndex ? "DROP INDEX" : "RENAME";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable("INDEX", false, 31);
                reattachPartitionFromSoftLink("2024-01-01", isDropIndex ? "read-only-drop-index" : "read-only-rename");
                final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
                final long txn = getTableTxn("pt");
                try (TableReader reader = getReader("pt")) {
                    Assert.assertTrue(context, reader.getTxFile().isPartitionReadOnly(0));
                }
                Assert.assertEquals(context, 31, getColumnNameTxn("pt", 0, "s"));

                execute(isDropIndex ? "ALTER TABLE pt ALTER COLUMN s DROP INDEX" : "ALTER TABLE pt RENAME COLUMN s TO s2");
                Assert.assertEquals(context, partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, txn, getColumnNameTxn("pt", 0, isDropIndex ? "s" : "s2"));
                try (TableReader reader = getReader("pt")) {
                    Assert.assertTrue(context, reader.getTxFile().isPartitionReadOnly(0));
                }
                engine.releaseInactive();
                runPurgeJobs();
                assertQuery("SELECT * FROM pt")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns(symRowsText(false, row -> true, SYM_ROW_BY_TS, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS).replace("s\tv\tts", (isDropIndex ? "s" : "s2") + "\tv\tts"));
            }
        });
    }

    @Test
    public void testAttachedForeignIndexDropIndexMoveAcrossRestartAndReattach() throws Exception {
        // DROP INDEX moves the attached partition with the foreign version 31 to a new directory version. The move
        // survives a writer and reader restart, ADD INDEX builds the index there, and after DETACH and ATTACH the
        // next merge updates the partition in place.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            createAttachedForeignParquetTable("INDEX", true, 31);
            execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
            drainWalQueue();
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            Assert.assertEquals(3, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(3, getColumnNameTxn("pt", 0, "s"));
            assertSColumnIndexed("after the restart", false);

            execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX");
            drainWalQueue();
            Assert.assertEquals("[s.k.3, s.v.3]", listColumnFiles("pt", 0, "s"));
            reattachPartition("2024-01-01");
            Assert.assertEquals(3, getColumnNameTxn("pt", 0, "s"));

            final long rewriteCount = O3ParquetCounters.getRewriteCount();
            final long txnBefore = getTableTxn("pt");
            execute(symRowsInsert(SYM_MERGE_ROWS));
            drainWalQueue();
            assertNotSuspended("merge");
            Assert.assertEquals(rewriteCount, O3ParquetCounters.getRewriteCount());
            Assert.assertEquals(txnBefore, getColumnNameTxn("pt", 0, "s"));
            assertAttachedRows("after the merge", SYM_MERGE_ROWS);
        });
    }

    @Test
    public void testAttachedForeignNativeDdlKeepsDirectory() throws Exception {
        // The attached partition stays native, with s at the foreign version 31. DROP INDEX and RENAME COLUMN link its
        // column files under their txn in place, as for any native partition: a native directory version that
        // hard-links the live column files would let a later in-place write change the rows readers of the old one
        // see. No reader stays open: the column purge of the foreign version would not wait for one pinned since the
        // attach, a separate bug.
        assertMemoryLeak(() -> {
            for (boolean isDropIndex : new boolean[]{true, false}) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String context = (isDropIndex ? "DROP INDEX" : "RENAME") + (isWal ? ", WAL" : ", non-WAL");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("DROP TABLE IF EXISTS src");
                    execute("CREATE TABLE src (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute(symbolRowsInsert("src", new String[]{"s"}, "v", SYM_ATTACHED_ROWS));
                    updateSourceColumnAtTxn(0, 31);
                    execute("CREATE TABLE pt (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
                    execute(symRowsInsert(SYM_ATTACH_TARGET_ROWS));
                    drainWalQueue();
                    attachFromSource(0, "2024-01-01");
                    Assert.assertEquals(context, 31, getColumnNameTxn("pt", 0, "s"));
                    final long partitionNameTxn = getPartitionNameTxn("pt", 0);
                    final long txn = getTableTxn("pt");

                    execute(isDropIndex ? "ALTER TABLE pt ALTER COLUMN s DROP INDEX" : "ALTER TABLE pt RENAME COLUMN s TO s2");
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, partitionNameTxn, getPartitionNameTxn("pt", 0));
                    Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-01", txn)).exists());
                    final String columnName = isDropIndex ? "s" : "s2";
                    Assert.assertEquals(context, txn, getColumnNameTxn("pt", 0, columnName));
                    engine.releaseInactive();
                    releaseSavePointHolds("pt");
                    runPurgeJobs();
                    if (isDropIndex) {
                        // s.d, s.k and s.v are the version the source table's UPDATE superseded, copied with the directory
                        Assert.assertEquals(context, "[s.d, s.d." + txn + ", s.k, s.v]", listColumnFiles("pt", 0, "s"));
                    } else {
                        Assert.assertEquals(context, "[s2.d." + txn + ", s2.k." + txn + ", s2.v." + txn + "]", listColumnFiles("pt", 0, "s2"));
                    }
                    final String expectedRows = symRowsText(false, row -> true, SYM_ROW_BY_TS, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS);
                    assertQuery("SELECT " + columnName + ", v, ts FROM pt")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns(expectedRows.replace("s\tv\tts", columnName + "\tv\tts"));
                    if (!isDropIndex) {
                        assertRenamedAttachedRows(context, "s2");
                    }
                }
            }
        });
    }

    @Test
    public void testAttachedForeignNonIndexedRenameQueuesNoPurge() throws Exception {
        // u (SYMBOL, not indexed) and v (INT) of the attached partition carry the foreign version 31, and a parquet
        // partition directory holds no file of them. RENAME of such a column queues no purge of the version, which
        // would delete the index a later in-place commit at txn 31 builds under that name once the column has its
        // name back and an index: RENAME u TO u2, RENAME v TO v2, RENAME u2 TO u, ADD INDEX on u, commits up to txn
        // 31 and a merge into the partition at txn 31, all under a reader pinned at txn 3
        setInPlaceParquetO3Properties();
        final String[] symbolColumnNames = {"s", "u"};
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = isWal ? "WAL" : "non-WAL";
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable(symbolColumnNames, "s SYMBOL INDEX, u SYMBOL", isWal, "TIMESTAMP", "", SYM_ATTACHED_ROWS, 31, "u", "v");
                // after the 3 RENAMEs and ADD INDEX at txns 3 to 6, appends to partition 2024-01-02 move the table to txn 31
                final SymRow[] appendRows = new SymRow[24];
                try (TableReader ignore = getReader("pt")) {
                    execute("ALTER TABLE pt RENAME COLUMN u TO u2");
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, 2, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "u2"));
                    execute("ALTER TABLE pt RENAME COLUMN v TO v2");
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, 2, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 4, getColumnNameTxn("pt", 0, "v2"));
                    execute("ALTER TABLE pt RENAME COLUMN u2 TO u");
                    drainWalQueue();
                    execute("ALTER TABLE pt ALTER COLUMN u ADD INDEX");
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, "[u.k.5, u.v.5]", listColumnFiles("pt", 0, "u"));
                    for (int i = 0; i < appendRows.length; i++) {
                        appendRows[i] = new SymRow("b", 200 + i, "2024-01-02", String.format("05:%02d", i));
                        execute(symbolRowsInsert("pt", symbolColumnNames, "v2", appendRows[i]));
                        drainWalQueue();
                    }
                    Assert.assertEquals(context, 31, getTableTxn("pt"));
                    execute(symbolRowsInsert("pt", symbolColumnNames, "v2", SYM_MERGE_ROWS));
                    drainWalQueue();
                    assertNotSuspended(context);
                    Assert.assertEquals(context, 2, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 31, getColumnNameTxn("pt", 0, "u"));
                }
                engine.releaseInactive();
                releaseSavePointHolds("pt");
                runPurgeJobs();
                Assert.assertEquals(context, "[u.k.31, u.v.31]", listColumnFiles("pt", 0, "u"));
                assertQuery("SELECT u, v2, ts FROM pt WHERE u = 'a' AND ts IN '2024-01-01'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expectedStaleIndexQueryResult(0, false, SYM_ATTACHED_ROWS, SYM_MERGE_ROWS).replace("s\tv\tts", "u\tv2\tts"));
                assertSqlCursors("SELECT u, v2, ts FROM pt WHERE u::VARCHAR = 'a'", "SELECT u, v2, ts FROM pt WHERE u = 'a'");
                assertQuery("SELECT s, v2, ts FROM pt WHERE ts IN '2024-01-01'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(symRowsText(false, row -> true, SYM_ROW_BY_TS, SYM_ATTACHED_ROWS, SYM_MERGE_ROWS).replace("s\tv\tts", "s\tv2\tts"));
                assertSqlCursors("SELECT s, v2, ts FROM pt WHERE s::VARCHAR = 'a'", "SELECT s, v2, ts FROM pt WHERE s = 'a'");
            }
        });
    }

    @Test
    public void testAttachedMissingIndexAppendBuildsIndex() throws Exception {
        // ATTACH does not build an index added while the partition was detached (a separate bug): s keeps
        // top 0, column version -1 and no index files. An append into the parquet partition must build the
        // index from row 0, not extend files that do not exist. A factory compiled before the append, as a
        // PostgreSQL wire prepared statement is, returns the new rows.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String indexDefinition : ATTACH_INDEX_DEFINITIONS) {
                final byte indexType = indexDefinition.contains("POSTING") ? IndexType.POSTING : IndexType.BITMAP;
                for (boolean isWal : new boolean[]{false, true}) {
                    for (String timestampType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                        final boolean isNanos = timestampType.equals("TIMESTAMP_NS");
                        final String context = indexDefinition + (isWal ? ", WAL, " : ", non-WAL, ") + timestampType;
                        execute("DROP TABLE IF EXISTS pt");
                        createReattachedMissingIndexTable(indexDefinition, isWal, timestampType, SYM_BASE_ROWS);
                        final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
                        final long txnBefore = getTableTxn("pt");
                        try (RecordCursorFactory factory = select(STALE_INDEX_QUERIES[0])) {
                            execute(symRowsInsert(SYM_APPEND_ROWS));
                            drainWalQueue();
                            Assert.assertFalse(context, engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                assertStaleCursor(
                                        context + ", compiled before the append",
                                        expectedStaleIndexQueryResult(0, isNanos, SYM_BASE_ROWS, SYM_APPEND_ROWS),
                                        factory,
                                        cursor
                                );
                            }
                        }
                        Assert.assertEquals(context, txnBefore + 1, getTableTxn("pt"));
                        // the append updates the partition in place
                        Assert.assertEquals(context, partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
                        Assert.assertEquals(context, 0, getColumnTop("pt", 0, "s"));
                        assertReattachedRows(context, isNanos, SYM_APPEND_ROWS);
                        // the queries read the index the append built
                        assertQuery(STALE_INDEX_QUERIES[0])
                                .noLeakCheck()
                                .inferTimestamp()
                                .inferRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining(indexDefinition.contains("INCLUDE") ? "CoveringIndex on: s" : "Index forward scan on: s")
                                .withBatchPlanContaining(indexDefinition.contains("INCLUDE")
                                        ? new String[]{"Index Scan", "covering index: s"}
                                        : new String[]{"Frame Scan", "filter: s = 'a'"})
                                .returns(expectedStaleIndexQueryResult(0, isNanos, SYM_BASE_ROWS, SYM_APPEND_ROWS));
                        assertQuery(STALE_INDEX_QUERIES[5])
                                .noLeakCheck()
                                .inferTimestamp()
                                .inferRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining(indexDefinition.contains("INCLUDE") ? "CoveringIndex on: s" : "Index backward scan on: s")
                                .withBatchPlanContaining(indexDefinition.contains("INCLUDE")
                                        ? new String[]{"Index Scan", "covering index: s", "order: ts desc"}
                                        : new String[]{"Frame Scan", "filter: s = 'a'", "order: ts desc"})
                                .returns(expectedStaleIndexQueryResult(5, isNanos, SYM_BASE_ROWS, SYM_APPEND_ROWS));
                    }
                }
            }
        });
    }

    @Test
    public void testAttachedMissingIndexSecondAppendRebuildsIndexUnderNewVersion() throws Exception {
        // The append that builds the missing index builds it under the txn it commits over. Its single row
        // starts a new row group after the 3 full ones. The next append merges into that small row group
        // and rebuilds the index under its own txn, leaving the files the healing append built as they are.
        setInPlaceParquetO3Properties();
        final LiveIndexTruncateCounter ff = new LiveIndexTruncateCounter();
        final SymRow[] healingRows = {SYM_APPEND_ROWS[0]};
        final SymRow[] secondRows = Arrays.copyOfRange(SYM_APPEND_ROWS, 1, SYM_APPEND_ROWS.length);
        assertMemoryLeak(ff, () -> {
            createReattachedMissingIndexTable("INDEX", true, "TIMESTAMP", SYM_BASE_ROWS);
            final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);

            final long healingTxn = getTableTxn("pt");
            execute(symRowsInsert(healingRows));
            drainWalQueue();
            Assert.assertEquals(partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(healingTxn, getColumnNameTxn("pt", 0, "s"));
            assertReattachedRows("healing append", false, healingRows);

            final String keyFileName = "s.k." + healingTxn;
            final String valueFileName = "s.v." + healingTxn;
            try (Path path = new Path()) {
                setPartitionPath("pt", 0, path);
                ff.track(path.toString(), keyFileName, valueFileName);
            }
            final long secondTxn = getTableTxn("pt");
            execute(symRowsInsert(secondRows));
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
            Assert.assertEquals(secondTxn + 1, getTableTxn("pt"));
            Assert.assertEquals(partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(secondTxn, getColumnNameTxn("pt", 0, "s"));
            // the rebuild never opens the files of the committed version for write
            Assert.assertEquals(0, ff.getOpenCount(keyFileName));
            Assert.assertEquals(0, ff.getOpenCount(valueFileName));
            assertReattachedRows("second append", false, healingRows, secondRows);
        });
    }

    @Test
    public void testAttachedMissingIndexTypeChangedWhileDetached() throws Exception {
        // The index of s changes type while partition 2024-01-01 is detached: ATTACH leaves the files of the
        // old type and none of the new one. The append must look for the key file of the current type, and
        // build the index of that type.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String[] change : new String[][]{{"INDEX", "INDEX TYPE POSTING"}, {"INDEX TYPE POSTING", "INDEX"}}) {
                final byte oldIndexType = change[0].contains("POSTING") ? IndexType.POSTING : IndexType.BITMAP;
                final byte newIndexType = change[1].contains("POSTING") ? IndexType.POSTING : IndexType.BITMAP;
                for (boolean isWal : new boolean[]{false, true}) {
                    final String context = change[0] + " to " + change[1] + (isWal ? ", WAL" : ", non-WAL");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("CREATE TABLE pt (s SYMBOL " + change[0] + ", v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
                    execute(symRowsInsert(SYM_BASE_ROWS));
                    drainWalQueue();
                    execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                    drainWalQueue();
                    reattachPartition("2024-01-01", "ALTER TABLE pt ALTER COLUMN s DROP INDEX", "ALTER TABLE pt ALTER COLUMN s ADD " + change[1]);
                    Assert.assertEquals(context, 0, getColumnTop("pt", 0, "s"));

                    execute(symRowsInsert(SYM_APPEND_ROWS));
                    drainWalQueue();
                    Assert.assertFalse(context, engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
                    assertReattachedRows(context, false, SYM_APPEND_ROWS);
                }
            }
        });
    }

    @Test
    public void testAttachedMissingIndexTwoPartitionsOneCommitWorkerPool() throws Exception {
        // One non-WAL commit, run by a worker pool, appends to two parquet partitions. 2024-01-01, re-attached
        // without the index added while it was detached, builds the index. 2024-01-02, whose index ADD INDEX
        // built, rebuilds its index under the txn the commit goes over. Opening the new key file fails on the
        // first attempt, and the retry builds both.
        setInPlaceParquetO3Properties();
        final SymRow[] o3Rows = {
                new SymRow("a", 101, "2024-01-01", "11:30"),
                new SymRow("a", 121, "2024-01-02", "11:30")
        };
        final AtomicBoolean isArmed = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (
                        Utf8s.containsAscii(name, Files.SEPARATOR + "2024-01-02.")
                                && Utf8s.containsAscii(name, Files.SEPARATOR + "s.k.")
                                && isArmed.compareAndSet(true, false)
                ) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE pt (s SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(symRowsInsert(SYM_FIRST_DAY_ROWS));
            execute(symRowsInsert(SYM_SECOND_DAY_ROWS));
            execute(symRowsInsert(SYM_LAST_DAY_ROWS));
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            reattachPartition("2024-01-01", "ALTER TABLE pt ALTER COLUMN s ADD INDEX");
            assertReattachedIndexMissing(0);
            final long firstDayNameTxn = getParquetPartitionNameTxn("pt", 0);
            final long secondDayNameTxn = getParquetPartitionNameTxn("pt", 1);
            final long txnBefore = getTableTxn("pt");
            final String sql = "SELECT s, v, ts FROM pt WHERE s = 'a'";
            final WorkerPool pool = new TestWorkerPool(2);
            try {
                WorkerPoolUtils.setupWriterJobs(pool, engine);
                pool.start(LOG);
                isArmed.set(true);
                assertExceptionNoLeakCheck(symRowsInsert(o3Rows), -1, "bulk update failed and will be rolled back");
                Assert.assertFalse(isArmed.get());
                Assert.assertEquals(txnBefore, getTableTxn("pt"));

                execute(symRowsInsert(o3Rows));
            } finally {
                pool.halt();
            }
            Assert.assertEquals(txnBefore + 1, getTableTxn("pt"));
            Assert.assertEquals(firstDayNameTxn, getParquetPartitionNameTxn("pt", 0));
            Assert.assertEquals(secondDayNameTxn, getParquetPartitionNameTxn("pt", 1));
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(symRowsText(false, row -> "a".equals(row.s), SYM_ROW_BY_TS, SYM_FIRST_DAY_ROWS, SYM_SECOND_DAY_ROWS, SYM_LAST_DAY_ROWS, o3Rows));
            assertIndexMatchesFullScan("s");
        });
    }

    @Test
    public void testAttachedMissingIndexSequenceAfterHealing() throws Exception {
        // After the append that builds the missing index, a second DETACH and ATTACH, with the index files
        // present, brings the partition back with that index, and the next append extends it in place.
        // Then DROP INDEX, CONVERT TO NATIVE and ADD INDEX give the rows a full scan does.
        setInPlaceParquetO3Properties();
        final SymRow[] secondAppendRows = {
                new SymRow("d", 111, "2024-01-01", "11:50"),
                new SymRow(null, 112, "2024-01-01", "11:55")
        };
        assertMemoryLeak(() -> {
            createReattachedMissingIndexTable("INDEX", true, "TIMESTAMP", SYM_BASE_ROWS);
            final TableToken tableToken = engine.verifyTableName("pt");
            execute(symRowsInsert(SYM_APPEND_ROWS));
            drainWalQueue();

            reattachPartition("2024-01-01");
            assertReattachedRows("reattached with the index", false, SYM_APPEND_ROWS);
            execute(symRowsInsert(secondAppendRows));
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertReattachedRows("append after the second ATTACH", false, SYM_APPEND_ROWS, secondAppendRows);

            execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
            drainWalQueue();
            Assert.assertEquals(PartitionFormat.NATIVE, getPartitionFormat("pt"));
            execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertReattachedRows("native, index added again", false, SYM_APPEND_ROWS, secondAppendRows);
        });
    }

    @Test
    public void testAttachedMissingIndexRewriteAtServerDefaults() throws Exception {
        // Server default row group size (100_000) and rewrite thresholds: the append rewrites the 12-row
        // partition into a new directory and builds the index there under the live name
        assertMemoryLeak(() -> {
            for (String indexDefinition : new String[]{"INDEX", "INDEX TYPE POSTING"}) {
                final byte indexType = indexDefinition.contains("POSTING") ? IndexType.POSTING : IndexType.BITMAP;
                execute("DROP TABLE IF EXISTS pt");
                createReattachedMissingIndexTable(indexDefinition, true, "TIMESTAMP", SYM_BASE_ROWS);
                final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
                execute(symRowsInsert(SYM_APPEND_ROWS));
                drainWalQueue();
                Assert.assertFalse(indexDefinition, engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
                Assert.assertNotEquals(indexDefinition, partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(indexDefinition, -1, getColumnNameTxn("pt", 0, "s"));
                Assert.assertTrue(indexDefinition, isIndexKeyFilePresent("pt", 0, indexType, -1));
                assertReattachedRows(indexDefinition, false, SYM_APPEND_ROWS);
            }
        });
    }

    @Test
    public void testAttachedMissingIndexTwoIndexedColumns() throws Exception {
        // t, indexed before partition 2024-01-01 was detached, keeps its index files across ATTACH; s,
        // indexed while it was detached, has none. The append rebuilds the index of t and builds the index
        // of s from row 0.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (s SYMBOL, t SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(twoSymbolRowsInsert("pt", SYM_BASE_ROWS));
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            reattachPartition("2024-01-01", "ALTER TABLE pt ALTER COLUMN s ADD INDEX");
            assertReattachedIndexMissing(0);

            execute(twoSymbolRowsInsert("pt", SYM_APPEND_ROWS));
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            assertReattachedRows("s", false, SYM_APPEND_ROWS);
            assertIndexMatchesFullScan("t");
            assertQuery("SELECT t, v, ts FROM pt WHERE t = 'a' AND ts IN '2024-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, SYM_APPEND_ROWS).replace("s\tv", "t\tv"));
        });
    }

    @Test
    public void testAttachedMissingIndexAllNullSymbol() throws Exception {
        // the re-attached partition holds no s value but NULL: the append builds its index from row 0
        setInPlaceParquetO3Properties();
        final SymRow[] nullRows = new SymRow[9];
        for (int i = 0; i < 8; i++) {
            nullRows[i] = new SymRow(null, i + 1, "2024-01-01", "0" + i + ":00");
        }
        nullRows[8] = new SymRow("a", 99, "2024-01-02", "00:00");
        assertMemoryLeak(() -> {
            createReattachedMissingIndexTable("INDEX", false, "TIMESTAMP", nullRows);
            execute(symRowsInsert(SYM_APPEND_ROWS));
            for (int q = 0; q < 4; q++) {
                assertQuery(STALE_INDEX_QUERIES[q])
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expectedStaleIndexQueryResult(q, false, nullRows, SYM_APPEND_ROWS));
            }
            assertIndexMatchesFullScan("s");
        });
    }

    @Test
    public void testAttachedMissingIndexHealingWithPinnedReader() throws Exception {
        // A cursor over partition 2024-01-01 opened before the append that builds the missing index keeps
        // returning its rows while a worker pool runs the commit.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            createReattachedMissingIndexTable("INDEX", true, "TIMESTAMP", SYM_BASE_ROWS);
            final String fullScanSql = "SELECT s, v, ts FROM pt WHERE ts IN '2024-01-01'";
            final String rowsBefore = symRowsText(false, row -> row.day.equals("2024-01-01"), SYM_ROW_BY_TS, SYM_BASE_ROWS);
            final MessageBus messageBus = engine.getMessageBus();
            try (RecordCursorFactory factory = select(fullScanSql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final WorkerPool pool = new TestWorkerPool(2);
                try {
                    pool.assign(new O3PartitionPurgeJob(engine));
                    pool.assign(new ColumnIndexerJob(messageBus));
                    pool.assign(new O3PartitionJob(messageBus));
                    pool.assign(new O3OpenColumnJob(messageBus));
                    pool.assign(new O3CopyJob(messageBus));
                    pool.assign(new ColumnTaskJob(messageBus));
                    pool.start(LOG);
                    execute(symRowsInsert(SYM_APPEND_ROWS));
                    drainWalQueue();
                } finally {
                    pool.halt();
                }
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
                assertStaleCursor("pinned full scan", rowsBefore, factory, cursor);
            }
            assertReattachedRows("after the append", false, SYM_APPEND_ROWS);
        });
    }

    @Test
    public void testAttachedMissingIndexAcrossRestart() throws Exception {
        // A writer and reader restart between ATTACH and the append, and after it: the append builds the
        // missing index, which persists
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String indexDefinition : new String[]{"INDEX", "INDEX TYPE POSTING"}) {
                execute("DROP TABLE IF EXISTS pt");
                createReattachedMissingIndexTable(indexDefinition, true, "TIMESTAMP", SYM_BASE_ROWS);
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                assertReattachedIndexMissing(0);
                execute(symRowsInsert(SYM_APPEND_ROWS));
                drainWalQueue();
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                assertReattachedRows(indexDefinition + ", after the restart", false, SYM_APPEND_ROWS);
            }
        });
    }

    @Test
    public void testAttachedMissingIndexFormatParquetTable() throws Exception {
        // FORMAT PARQUET table: partition 2024-01-01 is parquet from the start, and the append into it
        // after the ATTACH builds the index added while it was detached
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (s SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
            execute(symRowsInsert(SYM_BASE_ROWS));
            drainWalQueue();
            reattachPartition("2024-01-01", "ALTER TABLE pt ALTER COLUMN s ADD INDEX");
            assertReattachedIndexMissing(0);
            execute(symRowsInsert(SYM_APPEND_ROWS));
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
            assertReattachedRows("FORMAT PARQUET", false, SYM_APPEND_ROWS);
        });
    }

    private static int findParquetPartitionIndex(TableReader reader) {
        for (int i = 0, n = reader.getPartitionCount(); i < n; i++) {
            if (reader.getPartitionFormat(i) == PartitionFormat.PARQUET) {
                return i;
            }
        }
        return -1;
    }

    private static long getColumnNameTxn(String tableName, int partitionIndex, String columnName) {
        try (TableReader reader = getReader(tableName)) {
            final int columnIndex = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex(columnName));
            return reader.getColumnVersionReader().getColumnNameTxn(reader.getPartitionTimestampByIndex(partitionIndex), columnIndex);
        }
    }

    private static long getColumnTop(String tableName, int partitionIndex, String columnName) {
        try (TableReader reader = getReader(tableName)) {
            final int columnIndex = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex(columnName));
            return reader.getColumnVersionReader().getColumnTop(reader.getPartitionTimestampByIndex(partitionIndex), columnIndex);
        }
    }

    private static byte getPartitionFormat(String tableName) {
        try (TableReader reader = getReader(tableName)) {
            return reader.getPartitionFormat(0);
        }
    }

    private static long getParquetPartitionNameTxn(String tableName, int partitionIndex) {
        try (TableReader reader = getReader(tableName)) {
            Assert.assertTrue("partition " + partitionIndex + " must be parquet", reader.getTxFile().isPartitionParquet(partitionIndex));
            return reader.getTxFile().getPartitionNameTxn(partitionIndex);
        }
    }

    private static long getPartitionNameTxn(String tableName, int partitionIndex) {
        try (TableReader reader = getReader(tableName)) {
            return reader.getTxFile().getPartitionNameTxn(partitionIndex);
        }
    }

    private static long readColumnVersionFileVersion(String tableName) {
        try (ColumnVersionReader columnVersionReader = new ColumnVersionReader(); Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(engine.verifyTableName(tableName)).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
            columnVersionReader.ofRO(configuration.getFilesFacade(), path.$());
            return columnVersionReader.readUnsafe();
        }
    }

    private static long getTableTxn(String tableName) {
        try (TableReader reader = getReader(tableName)) {
            return reader.getTxn();
        }
    }

    /**
     * Whether the key file of the index on column {@code s} exists for the given column version,
     * in the directory of partition {@code partitionIndex}.
     */
    private static boolean isIndexKeyFilePresent(String tableName, int partitionIndex, byte indexType, long columnNameTxn) {
        return isIndexKeyFilePresent(tableName, partitionIndex, indexType, "s", columnNameTxn);
    }

    private static boolean isIndexKeyFilePresent(String tableName, int partitionIndex, byte indexType, String columnName, long columnNameTxn) {
        try (Path path = new Path()) {
            setPartitionPath(tableName, partitionIndex, path);
            return configuration.getFilesFacade().exists(IndexFactory.keyFileName(indexType, path, columnName, columnNameTxn));
        }
    }

    /**
     * The names of the files of column {@code columnName} in the directory of partition
     * {@code partitionIndex}, sorted.
     */
    private static String listColumnFiles(String tableName, int partitionIndex, String columnName) {
        try (Path path = new Path()) {
            setPartitionPath(tableName, partitionIndex, path);
            return listColumnFiles(path.toString(), columnName);
        }
    }

    // the names of the files of column columnName in directory partitionDir, sorted
    private static String listColumnFiles(String partitionDir, String columnName) {
        final String[] names = new File(partitionDir).list((dir, name) -> name.startsWith(columnName + '.'));
        Assert.assertNotNull(partitionDir, names);
        Arrays.sort(names);
        return Arrays.toString(names);
    }

    private static void setPartitionPath(String tableName, int partitionIndex, Path path) {
        final TableToken tableToken = engine.verifyTableName(tableName);
        try (TableReader reader = getReader(tableName)) {
            path.of(configuration.getDbRoot()).concat(tableToken);
            TableUtils.setPathForNativePartition(
                    path,
                    reader.getMetadata().getTimestampType(),
                    reader.getPartitionedBy(),
                    reader.getPartitionTimestampByIndex(partitionIndex),
                    reader.getTxFile().getPartitionNameTxn(partitionIndex)
            );
        }
    }

    /**
     * The text each query, run on {@code table}, returns. The queries name the table {t}.
     */
    private static String[] snapshotQueries(String table, String[] queries) throws SqlException {
        final String[] results = new String[queries.length];
        for (int i = 0; i < queries.length; i++) {
            try {
                printSql(queries[i].replace("{t}", table));
                results[i] = queries[i] + '\n' + sink;
            } catch (CairoException e) {
                // an index query on a parquet partition whose index misses the rows of a stale column top
                if (!Chars.contains(e.getFlyweightMessage(), STALE_PARQUET_INDEX_ERROR)) {
                    throw e;
                }
                results[i] = queries[i] + '\n' + e.getFlyweightMessage();
            }
        }
        return results;
    }

    private static String symRowsText(boolean isNanos, Predicate<SymRow> filter, Comparator<SymRow> order, SymRow[]... rowSets) {
        final ObjList<SymRow> rows = new ObjList<>();
        for (SymRow[] rowSet : rowSets) {
            for (SymRow row : rowSet) {
                if (filter.test(row)) {
                    rows.add(row);
                }
            }
        }
        rows.sort(order);
        final StringSink text = new StringSink();
        text.put("s\tv\tts\n");
        for (int i = 0, n = rows.size(); i < n; i++) {
            final SymRow row = rows.getQuick(i);
            text.put(row.s == null ? "" : row.s).put('\t').put(row.v).put('\t').put(row.timestampText(isNanos)).put('\n');
        }
        return text.toString();
    }

    private static String symRowsInsert(SymRow... rows) {
        final StringSink sql = new StringSink();
        sql.put("INSERT INTO pt (s, v, ts) VALUES ");
        for (int i = 0; i < rows.length; i++) {
            if (i > 0) {
                sql.put(", ");
            }
            final SymRow row = rows[i];
            sql.put('(').put(row.s == null ? "NULL" : "'" + row.s + "'").put(", ").put(row.v).put(", '").put(row.timestampText(false)).put("')");
        }
        return sql.toString();
    }

    // inserts the rows into a table with two SYMBOL columns, s and t, both taking the row's symbol
    private static String twoSymbolRowsInsert(String tableName, SymRow... rows) {
        final StringSink sql = new StringSink();
        sql.put("INSERT INTO ").put(tableName).put(" (s, t, v, ts) VALUES ");
        for (int i = 0; i < rows.length; i++) {
            final SymRow row = rows[i];
            final String symbol = row.s == null ? "NULL" : "'" + row.s + "'";
            sql.put(i > 0 ? ", (" : "(").put(symbol).put(", ").put(symbol).put(", ").put(row.v).put(", '").put(row.timestampText(false)).put("')");
        }
        return sql.toString();
    }

    /**
     * Latest row of every distinct symbol among the rows, ordered by timestamp, the model of
     * LATEST ON ts PARTITION BY s.
     */
    private static String symRowsLatestText(boolean isNanos, Predicate<SymRow> filter, SymRow[]... rowSets) {
        final ObjList<SymRow> latest = new ObjList<>();
        for (SymRow[] rowSet : rowSets) {
            for (SymRow row : rowSet) {
                if (!filter.test(row)) {
                    continue;
                }
                int found = -1;
                for (int i = 0, n = latest.size(); i < n; i++) {
                    if (Objects.equals(latest.getQuick(i).s, row.s)) {
                        found = i;
                        break;
                    }
                }
                if (found < 0) {
                    latest.add(row);
                } else if (SYM_ROW_BY_TS.compare(row, latest.getQuick(found)) > 0) {
                    latest.setQuick(found, row);
                }
            }
        }
        final SymRow[] latestRows = new SymRow[latest.size()];
        for (int i = 0; i < latestRows.length; i++) {
            latestRows[i] = latest.getQuick(i);
        }
        return symRowsText(isNanos, row -> true, SYM_ROW_BY_TS, latestRows);
    }

    private void assertFormatParquetInOrderAppendKeepsCursorSnapshot(String indexDefinition) throws Exception {
        // On a FORMAT PARQUET table every commit into the last partition updates its parquet file in
        // place. Each in-order commit rebuilds the indexes under the txn it commits over, and the cursor
        // opened before the commits keeps reading the versions of its snapshot.
        setInPlaceParquetO3Properties();
        final String keyFileSuffix = indexDefinition.contains("POSTING") ? ".pk." : ".k.";
        final IndexFileOpenCounter ff = new IndexFileOpenCounter();
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE pt (s SYMBOL " + indexDefinition + ", k SYMBOL " + indexDefinition + ", v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
            execute(symRowsInsert(Arrays.copyOf(SYM_BASE_ROWS, 12)));
            drainWalQueue();
            final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
            try (
                    RecordCursorFactory factory = select(STALE_INDEX_QUERIES[0]);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                for (int i = 0; i < SYM_APPEND_ROWS.length; i++) {
                    final long txn = getTableTxn("pt");
                    ff.clear();
                    execute(symRowsInsert(SYM_APPEND_ROWS[i]));
                    drainWalQueue();
                    Assert.assertEquals(txn + 1, getTableTxn("pt"));
                    Assert.assertEquals(partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(txn, getColumnNameTxn("pt", 0, "s"));
                    Assert.assertEquals(txn, getColumnNameTxn("pt", 0, "k"));
                    // the append creates the index files named after the txn it commits over
                    Assert.assertTrue(ff.getOpenCount("s" + keyFileSuffix + txn) > 0);
                    Assert.assertTrue(ff.getOpenCount("k" + keyFileSuffix + txn) > 0);
                }
                assertStaleCursor("in-order appends", expectedStaleIndexQueryResult(0, false, Arrays.copyOf(SYM_BASE_ROWS, 12)), factory, cursor);
            }
            assertQuery(STALE_INDEX_QUERIES[0])
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expectedStaleIndexQueryResult(0, false, Arrays.copyOf(SYM_BASE_ROWS, 12), SYM_APPEND_ROWS));
        });
    }

    private void assertStaleIndexCursorsAcrossInPlaceO3(String indexDefinition) throws Exception {
        setInPlaceParquetO3Properties();
        final byte indexType = indexDefinition.contains("POSTING") ? IndexType.POSTING : IndexType.BITMAP;
        assertMemoryLeak(() -> {
            for (String timestampType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                for (boolean isAppend : new boolean[]{true, false}) {
                    final String context = indexDefinition + ", " + timestampType + (isAppend ? ", append" : ", merge");
                    final boolean isNanos = "TIMESTAMP_NS".equals(timestampType);
                    final SymRow[] o3Rows = isAppend ? SYM_APPEND_ROWS : SYM_MERGE_ROWS;
                    execute("DROP TABLE IF EXISTS pt");
                    createIndexedParquetTable(indexDefinition, timestampType);

                    final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
                    final long txnBefore = getTableTxn("pt");
                    final ObjList<RecordCursorFactory> factories = new ObjList<>();
                    final ObjList<RecordCursor> cursors = new ObjList<>();
                    try {
                        for (int q = 0; q < STALE_INDEX_QUERIES.length; q++) {
                            final RecordCursorFactory factory = select(STALE_INDEX_QUERIES[q]);
                            factories.add(factory);
                            cursors.add(factory.getCursor(sqlExecutionContext));
                        }

                        execute(symRowsInsert(o3Rows));
                        drainWalQueue();

                        // the cursors opened before the commit return the rows of their snapshot
                        for (int q = 0; q < STALE_INDEX_QUERIES.length; q++) {
                            assertStaleCursor(
                                    context + ", stale " + STALE_INDEX_QUERIES[q],
                                    expectedStaleIndexQueryResult(q, isNanos, SYM_BASE_ROWS),
                                    factories.getQuick(q),
                                    cursors.getQuick(q)
                            );
                        }

                        Assert.assertEquals(context, partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
                        Assert.assertEquals(context, txnBefore + 1, getTableTxn("pt"));
                        // a merge moves the index to the version named after the commit's txn, an append keeps it
                    } finally {
                        Misc.freeObjList(cursors);
                        Misc.freeObjList(factories);
                    }

                    // queries that start after the commit see the merged rows
                    for (int q = 0; q < STALE_INDEX_QUERIES.length; q++) {
                        assertQuery(STALE_INDEX_QUERIES[q])
                                .noLeakCheck()
                                .inferTimestamp()
                                .inferRandomAccess()
                                .sizeMayVary()
                                .returns(expectedStaleIndexQueryResult(q, isNanos, SYM_BASE_ROWS, o3Rows));
                    }
                    for (String key : new String[]{"'a'", "''", "'d'"}) {
                        assertSqlCursors(
                                "SELECT s, v, ts FROM pt WHERE s::VARCHAR = " + key,
                                "SELECT s, v, ts FROM pt WHERE s = " + key
                        );
                    }

                    // with the cursors closed, and under ADAPTIVE with the save points past the merge, the purge
                    // removes the version the merge replaced
                    engine.releaseInactive();
                    releaseSavePointHolds("pt");
                    try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                        purgeJob.run();
                    }
                    assertQuery(STALE_INDEX_QUERIES[0])
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(expectedStaleIndexQueryResult(0, isNanos, SYM_BASE_ROWS, o3Rows));
                }
            }
        });
    }

    /**
     * Every STALE_INDEX_QUERIES query over table pt, built by createAttachedForeignParquetTable(),
     * returns the model rows of the attached partition, partition 2024-01-02 and {@code rowSets}, and
     * the index of s returns the rows a full scan does.
     */
    private void assertAttachedRows(String context, SymRow[]... rowSets) throws Exception {
        final SymRow[][] allRowSets = new SymRow[rowSets.length + 2][];
        allRowSets[0] = SYM_ATTACHED_ROWS;
        allRowSets[1] = SYM_ATTACH_TARGET_ROWS;
        System.arraycopy(rowSets, 0, allRowSets, 2, rowSets.length);
        assertStaleIndexQueryRows(context, false, allRowSets);
        assertIndexMatchesFullScan("s");
    }

    /**
     * Table pt with t SYMBOL INDEX TYPE POSTING INCLUDE (s, v), t taking the symbol of s in every row: the query
     * on t = 'a' over partition 2024-01-01 returns the 'a' rows of {@code rowSets} there, reading s and v from the
     * covering sidecars of t.
     */
    private void assertCoveredSymbolRows(String context, SymRow[]... rowSets) throws Exception {
        assertCoveredSymbolRows(context, "s", rowSets);
    }

    // As assertCoveredSymbolRows(), with column s renamed to s2
    private void assertRenamedCoveredSymbolRows(String context) throws Exception {
        assertCoveredSymbolRows(context, "s2", SYM_ATTACHED_ROWS);
    }

    private void assertCoveredSymbolRows(String context, String coveredColumnName, SymRow[]... rowSets) throws Exception {
        final String[] rows = symRowsText(false, row -> "a".equals(row.s) && row.day.equals("2024-01-01"), SYM_ROW_BY_TS, rowSets).split("\n");
        final StringSink expected = new StringSink();
        expected.put("t\t").put(coveredColumnName).put("\tv\tts\n");
        // the first line is the header of s, v, ts
        for (int i = 1; i < rows.length; i++) {
            expected.put("a\t").put(rows[i]).put('\n');
        }
        try {
            assertQuery("SELECT t, " + coveredColumnName + ", v, ts FROM pt WHERE t = 'a' AND ts IN '2024-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("CoveringIndex on: t")
                    .withBatchPlanContaining("Index Scan", "covering index: t")
                    .returns(expected.toString());
        } catch (AssertionError e) {
            throw new AssertionError(context, e);
        }
    }

    /**
     * As assertAttachedRows(), with column s of table pt renamed to {@code newColumnName}.
     */
    private void assertRenamedAttachedRows(String context, String newColumnName, SymRow[]... rowSets) throws Exception {
        final SymRow[][] allRowSets = new SymRow[rowSets.length + 2][];
        allRowSets[0] = SYM_ATTACHED_ROWS;
        allRowSets[1] = SYM_ATTACH_TARGET_ROWS;
        System.arraycopy(rowSets, 0, allRowSets, 2, rowSets.length);
        assertRenamedStaleIndexQueryRows(context, newColumnName, allRowSets);
        assertIndexMatchesFullScan(newColumnName);
    }

    // As assertStaleIndexQueryRows(), with column s of table pt renamed to newColumnName
    private void assertRenamedStaleIndexQueryRows(String context, String newColumnName, SymRow[][] rowSets) throws Exception {
        for (int q = 0; q < STALE_INDEX_QUERIES.length; q++) {
            final String sql = renameSymbolColumn(STALE_INDEX_QUERIES[q], newColumnName);
            try {
                assertQuery(sql)
                        .noLeakCheck()
                        .inferTimestamp()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expectedStaleIndexQueryResult(q, false, rowSets).replace("s\tv\tts", newColumnName + "\tv\tts"));
            } catch (AssertionError e) {
                throw new AssertionError(context + ", " + sql, e);
            }
        }
    }

    // whether the _meta of table pt, which a reader loads, gives column s an index
    private static void assertSColumnIndexed(String context, boolean isIndexed) {
        try (TableReader reader = getReader("pt")) {
            Assert.assertEquals(context, isIndexed, reader.getMetadata().isColumnIndexed(reader.getMetadata().getColumnIndex("s")));
        }
    }

    /**
     * DROP INDEX on s at txn 3, over table pt with s at the foreign version 31 in its attached partition and t
     * SYMBOL INDEX at the default version, fails once to open or link {@code failingFileName}. Nothing is committed:
     * the partition keeps its directory and the foreign version, s keeps its index, and the moved partition's new
     * directory goes. The retry moves the partition.
     */
    private void assertAttachedForeignIndexDropIndexMoveFailure(String failingFileName, String error) throws Exception {
        setInPlaceParquetO3Properties();
        final ConvertToNativeFailingFacade ff = new ConvertToNativeFailingFacade("pt");
        final String[] symbolColumnNames = {"s", "t"};
        assertMemoryLeak(ff, () -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = failingFileName + (isWal ? ", WAL" : ", non-WAL");
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable(symbolColumnNames, "s SYMBOL INDEX, t SYMBOL INDEX", isWal, "TIMESTAMP", "", SYM_ATTACHED_ROWS, 31, "s");
                ff.arm(false, failingFileName);
                if (isWal) {
                    execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                    drainWalQueue();
                    final TableToken tableToken = engine.verifyTableName("pt");
                    Assert.assertTrue(context, engine.getTableSequencerAPI().isSuspended(tableToken));
                    TestUtils.assertContains(context, engine.getTableSequencerAPI().getTxnTracker(tableToken).getErrorMessage(), error);
                } else {
                    try {
                        execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                        Assert.fail(context + ": DROP INDEX must fail");
                    } catch (CairoException e) {
                        TestUtils.assertContains(context, e.getFlyweightMessage(), "cannot remove index for [txn=3, table=pt, column=s]");
                        TestUtils.assertContains(context, e.getFlyweightMessage(), error);
                    }
                }
                Assert.assertTrue(context, ff.hasFired());
                // the writer that failed stays: it retries the DDL
                Assert.assertEquals(context, 3, getTableTxn("pt"));
                Assert.assertEquals(context, 2, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 31, getColumnNameTxn("pt", 0, "s"));
                Assert.assertFalse(context, new File(partitionDir("pt", "2024-01-01", 3)).exists());
                assertSColumnIndexed(context, true);
                assertAttachedRows(context + ", after the failure");
                assertIndexMatchesFullScan("t");

                if (isWal) {
                    execute("ALTER TABLE pt RESUME WAL");
                    drainWalQueue();
                    assertNotSuspended(context);
                } else {
                    execute("ALTER TABLE pt ALTER COLUMN s DROP INDEX");
                }
                Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                assertSColumnIndexed(context, false);
                execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX");
                drainWalQueue();
                assertNotSuspended(context);
                assertAttachedRows(context + ", after the retry and ADD INDEX");
                assertIndexMatchesFullScan("t");
            }
        });
    }

    /**
     * The attached partition is the last partition of a WAL table, with s at the foreign version 5: the txn of the
     * append after DROP INDEX at txn 3 and ADD INDEX at txn 4, or of the second append after RENAME COLUMN s TO s2 at
     * txn 3. The DDL at txn 3 moves the partition to a new directory, and the appends update it in place.
     */
    private void assertAttachedForeignIndexDdlOnLastPartition(boolean isDropIndex) throws Exception {
        setInPlaceParquetO3Properties();
        // partition 2023-12-31, its symbols in the order SYM_ATTACHED_ROWS first uses them
        final SymRow[] firstDayRows = Arrays.stream(SYM_ATTACH_TARGET_ROWS)
                .map(row -> new SymRow(row.s, row.v, "2023-12-31", row.time))
                .toArray(SymRow[]::new);
        final SymRow[] firstAppendRows = Arrays.copyOf(SYM_APPEND_ROWS, 2);
        final SymRow[] secondAppendRows = Arrays.copyOfRange(SYM_APPEND_ROWS, 2, SYM_APPEND_ROWS.length);
        final String columnName = isDropIndex ? "s" : "s2";
        final String[] symbolColumnNames = {columnName};
        assertMemoryLeak(() -> {
            createAttachedForeignLastParquetPartition(firstDayRows, 5);
            Assert.assertEquals(3, getTableTxn("pt"));
            Assert.assertEquals(2, getParquetPartitionNameTxn("pt", 1));
            execute(isDropIndex ? "ALTER TABLE pt ALTER COLUMN s DROP INDEX" : "ALTER TABLE pt RENAME COLUMN s TO s2");
            drainWalQueue();
            assertNotSuspended("DDL");
            Assert.assertEquals(3, getParquetPartitionNameTxn("pt", 1));
            Assert.assertEquals(3, getColumnNameTxn("pt", 1, columnName));
            if (isDropIndex) {
                execute("ALTER TABLE pt ALTER COLUMN s ADD INDEX");
                drainWalQueue();
                assertNotSuspended("ADD INDEX");
                Assert.assertEquals("[s.k.3, s.v.3]", listColumnFiles("pt", 1, "s"));
            }
            final long rewriteCount = O3ParquetCounters.getRewriteCount();
            final long inPlaceCount = O3ParquetCounters.getInPlaceCount();
            for (SymRow[] appendRows : new SymRow[][]{firstAppendRows, secondAppendRows}) {
                final long txnBefore = getTableTxn("pt");
                execute(symbolRowsInsert("pt", symbolColumnNames, "v", appendRows));
                drainWalQueue();
                assertNotSuspended("append at txn " + txnBefore);
                Assert.assertEquals(3, getParquetPartitionNameTxn("pt", 1));
                Assert.assertEquals(txnBefore, getColumnNameTxn("pt", 1, columnName));
            }
            Assert.assertEquals(rewriteCount, O3ParquetCounters.getRewriteCount());
            Assert.assertEquals(inPlaceCount + 2, O3ParquetCounters.getInPlaceCount());
            engine.releaseInactive();
            releaseSavePointHolds("pt");
            runPurgeJobs();
            Assert.assertFalse(new File(partitionDir("pt", "2024-01-01", 2)).exists());
            final SymRow[][] rowSets = {SYM_ATTACHED_ROWS, firstDayRows, firstAppendRows, secondAppendRows};
            if (isDropIndex) {
                assertStaleIndexQueryRows("after the appends", false, rowSets);
            } else {
                assertRenamedStaleIndexQueryRows("after the appends", "s2", rowSets);
            }
            assertIndexMatchesFullScan(columnName);
        });
    }

    /**
     * Detaches partition {@code day} of table pt, copies its directory to another volume and attaches it back
     * through a soft link: the partition becomes read-only.
     */
    private static void reattachPartitionFromSoftLink(String day, String volumeName) throws Exception {
        execute("ALTER TABLE pt DETACH PARTITION LIST '" + day + "'");
        drainWalQueue();
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        final TableToken tableToken = engine.verifyTableName("pt");
        final String volume = temp.newFolder(volumeName).getAbsolutePath();
        try (Path from = new Path(); Path to = new Path(); Path link = new Path()) {
            from.of(configuration.getDbRoot()).concat(tableToken).concat(day).put(TableUtils.DETACHED_DIR_MARKER).slash$();
            to.of(volume).concat(day).put(TableUtils.DETACHED_DIR_MARKER).slash$();
            TestUtils.copyDirectory(from, to, configuration.getMkDirMode());
            to.of(volume).concat(day).put(TableUtils.DETACHED_DIR_MARKER).$();
            link.of(configuration.getDbRoot()).concat(tableToken).concat(day).put(configuration.getAttachPartitionSuffix()).$();
            Assert.assertEquals(0, Files.softLink(to.$(), link.$()));
        }
        execute("ALTER TABLE pt ATTACH PARTITION LIST '" + day + "'");
        drainWalQueue();
    }

    /**
     * The attached partition's s carries the foreign version 3, the txn of the merge. An in-place rebuild of the
     * index under that txn would re-initialize the committed files under the cursors opened before the merge. The
     * merge rewrites the partition into a new directory instead and names the index after its txn there: the
     * cursors keep their snapshot, and the old directory goes once they let go.
     */
    private void assertAttachedForeignIndexOneCommitAtForeignVersion(String commitMode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{true, false}) {
                final String context = commitMode + (isWal ? ", WAL" : ", non-WAL");
                execute("DROP TABLE IF EXISTS pt");
                execute("DROP TABLE IF EXISTS src");
                createAttachedForeignParquetTable("INDEX", isWal, 3);
                final String oldDir = partitionDir("pt", "2024-01-01", 2);
                final long rewriteCount = O3ParquetCounters.getRewriteCount();
                final ObjList<RecordCursorFactory> factories = new ObjList<>();
                final ObjList<RecordCursor> cursors = new ObjList<>();
                try {
                    openStaleIndexCursors(factories, cursors);
                    execute(symRowsInsert(SYM_MERGE_ROWS));
                    drainWalQueue();
                    assertNotSuspended(context);
                    assertStaleIndexCursors(context + ", after the merge", factories, cursors, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS);
                    // the purge jobs keep the directory the cursors read
                    runPurgeJobs();
                    Assert.assertEquals(context, "[s.k.3, s.v.3]", listColumnFiles(oldDir, "s"));
                    assertStaleIndexCursors(context + ", after the purge jobs", factories, cursors, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS);
                } finally {
                    Misc.freeObjList(cursors);
                    Misc.freeObjList(factories);
                }
                Assert.assertEquals(context, 4, getTableTxn("pt"));
                Assert.assertEquals(context, rewriteCount + 1, O3ParquetCounters.getRewriteCount());
                Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                Assert.assertEquals(context, "[s.k.3, s.v.3]", listColumnFiles("pt", 0, "s"));
                assertAttachedRows(context + ", after the merge", SYM_MERGE_ROWS);

                engine.releaseInactive();
                releaseSavePointHolds("pt");
                runPurgeJobs();
                Assert.assertFalse(context, new File(oldDir).exists());
                Assert.assertEquals(context, "[s.k.3, s.v.3]", listColumnFiles("pt", 0, "s"));
                assertAttachedRows(context + ", after the purge", SYM_MERGE_ROWS);
            }
        });
    }

    /**
     * The attached partition's s carries the foreign version 4. The append at txn 3 supersedes it, and the merge at
     * txn 4 would rebuild the index in place under that name, which the purge of the superseded version then deletes.
     * The append rewrites the partition instead and names the index after txn 3, so the merge updates it in place
     * under txn 4 beside a version no purge targets. With and without cursors opened before the commits.
     */
    private void assertAttachedForeignIndexTwoCommitsThenPurge(String commitMode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (boolean isPinned : new boolean[]{true, false}) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String context = commitMode + (isWal ? ", WAL" : ", non-WAL") + (isPinned ? ", cursors pinned" : "");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("DROP TABLE IF EXISTS src");
                    createAttachedForeignParquetTable("INDEX", isWal, 4);
                    final String oldDir = partitionDir("pt", "2024-01-01", 2);
                    final long rewriteCount = O3ParquetCounters.getRewriteCount();
                    final long inPlaceCount = O3ParquetCounters.getInPlaceCount();
                    final long appendPartitionNameTxn;
                    final long appendColumnNameTxn;
                    final long appendRewriteCount;
                    final String mergeFiles;
                    final ObjList<RecordCursorFactory> factories = new ObjList<>();
                    final ObjList<RecordCursor> cursors = new ObjList<>();
                    try {
                        if (isPinned) {
                            openStaleIndexCursors(factories, cursors);
                        }
                        execute(symRowsInsert(SYM_APPEND_ROWS));
                        drainWalQueue();
                        assertNotSuspended(context);
                        appendPartitionNameTxn = getParquetPartitionNameTxn("pt", 0);
                        appendColumnNameTxn = getColumnNameTxn("pt", 0, "s");
                        appendRewriteCount = O3ParquetCounters.getRewriteCount() - rewriteCount;
                        execute(symRowsInsert(SYM_MERGE_ROWS));
                        drainWalQueue();
                        assertNotSuspended(context);
                        mergeFiles = listColumnFiles("pt", 0, "s");
                        if (isPinned) {
                            assertStaleIndexCursors(context + ", after the commits", factories, cursors, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS);
                            runPurgeJobs();
                            assertStaleIndexCursors(context + ", after the purge jobs", factories, cursors, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS);
                        }
                    } finally {
                        Misc.freeObjList(cursors);
                        Misc.freeObjList(factories);
                    }
                    engine.releaseInactive();
                    releaseSavePointHolds("pt");
                    runPurgeJobs();
                    assertAttachedRows(context + ", after the purge", SYM_APPEND_ROWS, SYM_MERGE_ROWS);

                    // the append rewrote the partition into the directory of txn 3 and named the index after txn 3
                    Assert.assertEquals(context, 1, appendRewriteCount);
                    Assert.assertEquals(context, 3, appendPartitionNameTxn);
                    Assert.assertEquals(context, 3, appendColumnNameTxn);
                    // the merge updated it in place under txn 4
                    Assert.assertEquals(context, rewriteCount + 1, O3ParquetCounters.getRewriteCount());
                    Assert.assertEquals(context, inPlaceCount + 1, O3ParquetCounters.getInPlaceCount());
                    Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 4, getColumnNameTxn("pt", 0, "s"));
                    // The merge deletes version 3 at once, unless a reader below its txn holds it or the table is an
                    // adaptive WAL table: the purge job deletes it then.
                    final boolean isPurgeDeferred = isPinned || (isWal && commitMode.equals("adaptive"));
                    Assert.assertEquals(context, isPurgeDeferred ? "[s.k.3, s.k.4, s.v.3, s.v.4]" : "[s.k.4, s.v.4]", mergeFiles);
                    Assert.assertEquals(context, "[s.k.4, s.v.4]", listColumnFiles("pt", 0, "s"));
                    Assert.assertFalse(context, new File(oldDir).exists());
                }
            }
        });
    }

    /**
     * The attached partition's s carries the foreign version 5. A pair of DDLs at txns 3 and 4 supersedes it and
     * gives s an index again, DROP INDEX and ADD INDEX, or RENAME COLUMN s TO s2 and back. The merge at txn 5 then
     * updates the partition in place and builds the index under txn 5. The first DDL moves the partition to a new
     * directory and queues no purge of version 5, which would delete that index, or the files of the cursors opened
     * before it. With and without such cursors.
     */
    private void assertAttachedForeignIndexDdlPairThenMerge(String commitMode, boolean isDropIndex) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
        setInPlaceParquetO3Properties();
        final String firstDdl = isDropIndex ? "ALTER TABLE pt ALTER COLUMN s DROP INDEX" : "ALTER TABLE pt RENAME COLUMN s TO s2";
        final String secondDdl = isDropIndex ? "ALTER TABLE pt ALTER COLUMN s ADD INDEX" : "ALTER TABLE pt RENAME COLUMN s2 TO s";
        assertMemoryLeak(() -> {
            for (boolean isPinned : new boolean[]{true, false}) {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String context = commitMode + (isDropIndex ? ", DROP INDEX" : ", RENAME") + (isWal ? ", WAL" : ", non-WAL")
                            + (isPinned ? ", cursors pinned" : "");
                    execute("DROP TABLE IF EXISTS pt");
                    execute("DROP TABLE IF EXISTS src");
                    createAttachedForeignParquetTable("INDEX", isWal, 5);
                    final String oldDir = partitionDir("pt", "2024-01-01", 2);
                    final long inPlaceCount = O3ParquetCounters.getInPlaceCount();
                    final ObjList<RecordCursorFactory> factories = new ObjList<>();
                    final ObjList<RecordCursor> cursors = new ObjList<>();
                    try {
                        if (isPinned) {
                            openStaleIndexCursors(factories, cursors);
                        }
                        execute(firstDdl);
                        drainWalQueue();
                        assertNotSuspended(context);
                        runPurgeJobs();
                        if (isPinned) {
                            assertStaleIndexCursors(context + ", after the first DDL", factories, cursors, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS);
                            // the cursors hold the directory with the version they read
                            Assert.assertEquals(context, "[s.k.5, s.v.5]", listColumnFiles(oldDir, "s"));
                        }
                        // the first DDL moved the partition to the directory of its txn
                        Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                        Assert.assertEquals(context, "[]", listColumnFiles("pt", 0, "s"));
                        if (isDropIndex) {
                            Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s"));
                        } else {
                            Assert.assertEquals(context, 3, getColumnNameTxn("pt", 0, "s2"));
                            Assert.assertEquals(context, "[s2.k.3, s2.v.3]", listColumnFiles("pt", 0, "s2"));
                        }

                        execute(secondDdl);
                        drainWalQueue();
                        assertNotSuspended(context);
                        Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                        Assert.assertEquals(context, isDropIndex ? 3 : 4, getColumnNameTxn("pt", 0, "s"));
                        Assert.assertTrue(context, isIndexKeyFilePresent("pt", 0, IndexType.BITMAP, isDropIndex ? 3 : 4));

                        execute(symRowsInsert(SYM_MERGE_ROWS));
                        drainWalQueue();
                        assertNotSuspended(context);
                        if (isPinned) {
                            assertStaleIndexCursors(context + ", after the merge", factories, cursors, SYM_ATTACHED_ROWS, SYM_ATTACH_TARGET_ROWS);
                        }
                    } finally {
                        Misc.freeObjList(cursors);
                        Misc.freeObjList(factories);
                    }
                    // the merge updated the partition in place under its txn
                    Assert.assertEquals(context, inPlaceCount + 1, O3ParquetCounters.getInPlaceCount());
                    Assert.assertEquals(context, 3, getParquetPartitionNameTxn("pt", 0));
                    Assert.assertEquals(context, 5, getColumnNameTxn("pt", 0, "s"));
                    engine.releaseInactive();
                    releaseSavePointHolds("pt");
                    runPurgeJobs();
                    Assert.assertFalse(context, new File(oldDir).exists());
                    Assert.assertEquals(context, "[s.k.5, s.v.5]", listColumnFiles("pt", 0, "s"));
                    assertAttachedRows(context + ", after the purge", SYM_MERGE_ROWS);
                }
            }
        });
    }

    /**
     * Every STALE_INDEX_QUERIES query over table pt, built by createReattachedMissingIndexTable() from
     * SYM_BASE_ROWS, returns the model rows of SYM_BASE_ROWS and {@code rowSets}, the index of s returns
     * the rows a full scan does, and a key no row holds returns no row.
     */
    private void assertReattachedRows(String context, boolean isNanos, SymRow[]... rowSets) throws Exception {
        final SymRow[][] allRowSets = new SymRow[rowSets.length + 1][];
        allRowSets[0] = SYM_BASE_ROWS;
        System.arraycopy(rowSets, 0, allRowSets, 1, rowSets.length);
        assertStaleIndexQueryRows(context, isNanos, allRowSets);
        assertIndexMatchesFullScan("s");
        assertQuery("SELECT s, v, ts FROM pt WHERE s = 'zz'")
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns("s\tv\tts\n");
    }

    private void assertStaleIndexQueryRows(String context, boolean isNanos, SymRow[][] rowSets) throws Exception {
        for (int q = 0; q < STALE_INDEX_QUERIES.length; q++) {
            try {
                assertQuery(STALE_INDEX_QUERIES[q])
                        .noLeakCheck()
                        .inferTimestamp()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expectedStaleIndexQueryResult(q, isNanos, rowSets));
            } catch (AssertionError e) {
                throw new AssertionError(context + ", " + STALE_INDEX_QUERIES[q], e);
            }
        }
    }

    /**
     * Table pt holding {@code rows}, with s SYMBOL unindexed while its partition 2024-01-01, converted to
     * parquet, is attached. ALTER COLUMN s ADD {@code indexDefinition} runs while that partition is
     * detached, and ATTACH brings it back with s at top 0 and column version -1, but no index files.
     */
    private static void createReattachedMissingIndexTable(String indexDefinition, boolean isWal, String timestampType, SymRow[] rows) throws Exception {
        execute("CREATE TABLE pt (s SYMBOL, v INT, ts " + timestampType + ") TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
        execute(symRowsInsert(rows));
        drainWalQueue();
        execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        drainWalQueue();
        reattachPartition("2024-01-01", "ALTER TABLE pt ALTER COLUMN s ADD " + indexDefinition);
        assertReattachedIndexMissing(0);
    }

    // the partition of table pt is parquet, and s has top 0, column version -1 and no index file there
    private static void assertReattachedIndexMissing(int partitionIndex) {
        getParquetPartitionNameTxn("pt", partitionIndex);
        Assert.assertEquals(0, getColumnTop("pt", partitionIndex, "s"));
    }

    // detaches partition {@code day} of table pt, runs {@code alterSqls} while it is detached, and attaches it back
    private static void reattachPartition(String day, String... alterSqls) throws SqlException {
        execute("ALTER TABLE pt DETACH PARTITION LIST '" + day + "'");
        drainWalQueue();
        for (String alterSql : alterSqls) {
            execute(alterSql);
            drainWalQueue();
        }
        final TableToken tableToken = engine.verifyTableName("pt");
        try (Path from = new Path(); Path to = new Path()) {
            from.of(configuration.getDbRoot()).concat(tableToken).concat(day).put(TableUtils.DETACHED_DIR_MARKER).$();
            to.of(configuration.getDbRoot()).concat(tableToken).concat(day).put(configuration.getAttachPartitionSuffix()).$();
            Assert.assertEquals(0, Files.rename(from.$(), to.$()));
        }
        execute("ALTER TABLE pt ATTACH PARTITION LIST '" + day + "'");
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
    }

    // the index of column {@code columnName} of table pt returns the rows a full scan does, for each key class
    private void assertIndexMatchesFullScan(String columnName) throws SqlException {
        for (String predicate : new String[]{" = 'a'", " = ''", " = 'd'", " IS NULL"}) {
            assertSqlCursors(
                    "SELECT " + columnName + ", v, ts FROM pt WHERE " + columnName + "::VARCHAR" + predicate,
                    "SELECT " + columnName + ", v, ts FROM pt WHERE " + columnName + predicate
            );
        }
    }

    /**
     * Table pt with parquet partition 2024-01-01 attached from table src: it holds SYM_ATTACHED_ROWS,
     * and its s carries the foreign column version {@code foreignNameTxn}. Partition 2024-01-02 holds
     * SYM_ATTACH_TARGET_ROWS, and pt is at txn 3.
     */
    private void createAttachedForeignParquetTable(String indexDefinition, boolean isWal, long foreignNameTxn) throws Exception {
        createAttachedForeignParquetTable(new String[]{"s"}, "s SYMBOL " + indexDefinition, isWal, "TIMESTAMP", "", SYM_ATTACHED_ROWS, foreignNameTxn, "s");
    }

    /**
     * Table pt with parquet partition 2024-01-01 attached from table src. Both tables have the columns
     * {@code symbolColumnDefinitions}, v INT and ts of {@code timestampType}, and {@code tableSuffix} follows the
     * PARTITION BY clause of pt. The partition holds {@code attachedRows}, every column of {@code symbolColumnNames}
     * taking the row's symbol, and {@code foreignColumnNames} carry the foreign column version {@code foreignNameTxn}
     * there. Partition 2024-01-02 holds SYM_ATTACH_TARGET_ROWS. pt is at txn 3, and the attached partition is in
     * directory 2024-01-01.2.
     */
    private static void createAttachedForeignParquetTable(
            String[] symbolColumnNames,
            String symbolColumnDefinitions,
            boolean isWal,
            String timestampType,
            String tableSuffix,
            SymRow[] attachedRows,
            long foreignNameTxn,
            String... foreignColumnNames
    ) throws Exception {
        execute("CREATE TABLE src (" + symbolColumnDefinitions + ", v INT, ts " + timestampType + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute(symbolRowsInsert("src", symbolColumnNames, "v", attachedRows));
        updateSourceColumnsAtTxn(0, foreignNameTxn, foreignColumnNames);
        execute("CREATE TABLE pt (" + symbolColumnDefinitions + ", v INT, ts " + timestampType + ") TIMESTAMP(ts) PARTITION BY DAY "
                + (isWal ? "WAL" : "BYPASS WAL") + tableSuffix);
        execute(symbolRowsInsert("pt", symbolColumnNames, "v", SYM_ATTACH_TARGET_ROWS));
        drainWalQueue();
        attachFromSource(0, "2024-01-01");
        execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        drainWalQueue();
        Assert.assertEquals(3, getTableTxn("pt"));
        Assert.assertEquals(2, getParquetPartitionNameTxn("pt", 0));
        for (String columnName : foreignColumnNames) {
            Assert.assertEquals(columnName, foreignNameTxn, getColumnNameTxn("pt", 0, columnName));
        }
    }

    /**
     * WAL table pt with partition 2023-12-31 holding {@code firstDayRows}, and parquet partition 2024-01-01, the
     * last one, attached from table src: it holds SYM_ATTACHED_ROWS, and its s carries the foreign column version
     * {@code foreignNameTxn}.
     */
    private static void createAttachedForeignLastParquetPartition(SymRow[] firstDayRows, long foreignNameTxn) throws Exception {
        execute("CREATE TABLE src (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute(symbolRowsInsert("src", new String[]{"s"}, "v", SYM_ATTACHED_ROWS));
        updateSourceColumnAtTxn(0, foreignNameTxn);
        execute("CREATE TABLE pt (s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute(symRowsInsert(firstDayRows));
        drainWalQueue();
        attachFromSource(0, "2024-01-01");
        execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        drainWalQueue();
        Assert.assertEquals(2, getPartitionCount("pt"));
        Assert.assertEquals(foreignNameTxn, getColumnNameTxn("pt", 1, "s"));
    }

    private static int getPartitionCount(String tableName) {
        try (TableReader reader = getReader(tableName)) {
            return reader.getPartitionCount();
        }
    }

    // inserts the rows into table tableName: every column of symbolColumnNames takes the row's symbol, valueColumnName its v
    private static String symbolRowsInsert(String tableName, String[] symbolColumnNames, String valueColumnName, SymRow... rows) {
        final StringSink sql = new StringSink();
        sql.put("INSERT INTO ").put(tableName).put(" (");
        for (String columnName : symbolColumnNames) {
            sql.put(columnName).put(", ");
        }
        sql.put(valueColumnName).put(", ts) VALUES ");
        for (int i = 0; i < rows.length; i++) {
            final SymRow row = rows[i];
            final String symbol = row.s == null ? "NULL" : "'" + row.s + "'";
            sql.put(i > 0 ? ", (" : "(");
            for (int c = 0; c < symbolColumnNames.length; c++) {
                sql.put(symbol).put(", ");
            }
            sql.put(row.v).put(", '").put(row.timestampText(false)).put("')");
        }
        return sql.toString();
    }

    /**
     * A cursor of every STALE_INDEX_QUERIES query over table pt, opened now. The caller frees both lists.
     */
    private static void openStaleIndexCursors(ObjList<RecordCursorFactory> factories, ObjList<RecordCursor> cursors) throws SqlException {
        for (String sql : STALE_INDEX_QUERIES) {
            final RecordCursorFactory factory = select(sql);
            factories.add(factory);
            cursors.add(factory.getCursor(sqlExecutionContext));
        }
    }

    /**
     * The cursors openStaleIndexCursors() opened return the model rows of {@code rowSets}, the snapshot they were
     * opened at, and go back to the top, so the next call reads them again.
     */
    private void assertStaleIndexCursors(String context, ObjList<RecordCursorFactory> factories, ObjList<RecordCursor> cursors, SymRow[]... rowSets) {
        for (int q = 0, n = cursors.size(); q < n; q++) {
            final RecordCursor cursor = cursors.getQuick(q);
            assertStaleCursor(context + ", stale " + STALE_INDEX_QUERIES[q], expectedStaleIndexQueryResult(q, false, rowSets), factories.getQuick(q), cursor);
            cursor.toTop();
        }
    }

    /**
     * Runs ColumnPurgeJob, then O3PartitionPurgeJob until its queue is empty. A version that a reader or a save
     * point still holds stays.
     */
    private static void runPurgeJobs() throws SqlException {
        try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
            purgeJob.run();
        }
        try (O3PartitionPurgeJob purgeJob = new O3PartitionPurgeJob(engine, 1)) {
            //noinspection StatementWithEmptyBody
            while (purgeJob.run()) {
            }
        }
    }

    // the directory of partition day of table tableName under name txn partitionNameTxn
    private static String partitionDir(String tableName, String day, long partitionNameTxn) {
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(engine.verifyTableName(tableName)).concat(day).put('.').put(partitionNameTxn);
            return path.toString();
        }
    }

    private static void assertNotSuspended(String context) {
        Assert.assertFalse(context, engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
    }

    // the query on column s with s renamed to newColumnName
    private static String renameSymbolColumn(String sql, String newColumnName) {
        return SYMBOL_COLUMN_S.matcher(sql).replaceAll(newColumnName);
    }

    /**
     * Copies the directory of partition {@code srcPartitionIndex} of table src, with every column
     * version it holds, to partition {@code day} of table pt, and attaches it.
     */
    private static void attachFromSource(int srcPartitionIndex, String day) throws SqlException {
        copyPartitionFromSource(srcPartitionIndex, day);
        engine.releaseAllWriters();
        execute("ALTER TABLE pt ATTACH PARTITION LIST '" + day + "'");
        drainWalQueue();
    }

    // copies the directory of partition srcPartitionIndex of table src to the attachable directory of partition day of table pt
    private static void copyPartitionFromSource(int srcPartitionIndex, String day) {
        try (Path from = new Path(); Path to = new Path()) {
            setPartitionPath("src", srcPartitionIndex, from);
            from.slash$();
            to.of(configuration.getDbRoot()).concat(engine.verifyTableName("pt")).concat(day).put(configuration.getAttachPartitionSuffix()).slash$();
            TestUtils.copyDirectory(from, to, configuration.getMkDirMode());
        }
    }

    /**
     * Moves table src to txn {@code foreignNameTxn} with commits into partition 2024-01-09, then
     * updates column s of partition {@code partitionIndex} under a pinned reader: s takes column
     * version {@code foreignNameTxn} there, and the previous version stays on disk beside it.
     */
    private static void updateSourceColumnAtTxn(int partitionIndex, long foreignNameTxn) throws SqlException {
        updateSourceColumnsAtTxn(partitionIndex, foreignNameTxn, "s");
    }

    /**
     * Moves table src to txn {@code foreignNameTxn} with commits into partition 2024-01-09, then updates the columns
     * {@code columnNames} of partition {@code partitionIndex} under a pinned reader: they take column version
     * {@code foreignNameTxn} there, and the previous version stays on disk beside it.
     */
    private static void updateSourceColumnsAtTxn(int partitionIndex, long foreignNameTxn, String... columnNames) throws SqlException {
        while (getTableTxn("src") < foreignNameTxn) {
            execute("INSERT INTO src (ts) VALUES ('2024-01-09T00:00:00.000000Z')");
        }
        Assert.assertEquals(foreignNameTxn, getTableTxn("src"));
        final StringSink sql = new StringSink();
        sql.put("UPDATE src SET ");
        for (int i = 0; i < columnNames.length; i++) {
            sql.put(i > 0 ? ", " : "").put(columnNames[i]).put(" = ").put(columnNames[i]);
        }
        try (TableReader reader = getReader("src")) {
            final long partitionTimestamp = ColumnType.getTimestampDriver(reader.getMetadata().getTimestampType())
                    .toMicros(reader.getPartitionTimestampByIndex(partitionIndex));
            sql.put(" WHERE ts IN '").put(Micros.toString(partitionTimestamp).substring(0, 10)).put('\'');
            execute(sql);
        }
        for (String columnName : columnNames) {
            Assert.assertEquals(columnName, foreignNameTxn, getColumnNameTxn("src", partitionIndex, columnName));
        }
    }

    private static void assertStaleCursor(String context, String expected, RecordCursorFactory factory, RecordCursor cursor) {
        try {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
        } catch (AssertionError e) {
            throw new AssertionError(context, e);
        }
    }

    /**
     * The merge rows plus one row in each of 300 new partitions: the partition table grows past the
     * size of the _txn file, so the _txn commit extends the file.
     */
    private static SymRow[] txnExtendingMergeRows() {
        final SymRow[] rows = new SymRow[SYM_MERGE_ROWS.length + 300];
        System.arraycopy(SYM_MERGE_ROWS, 0, rows, 0, SYM_MERGE_ROWS.length);
        for (int i = 0; i < 300; i++) {
            rows[SYM_MERGE_ROWS.length + i] = new SymRow("z", 1000 + i, LocalDate.of(2024, 1, 3).plusDays(i).toString(), "00:00");
        }
        return rows;
    }

    /**
     * STALE_INDEX_QUERIES[0] over table pt returns {@code expected}, with ts as designated timestamp. A
     * covering index answers it from the index: no random access, known size.
     */
    private void assertFirstDayRowsOfA(String indexDefinition, String expected) throws Exception {
        final boolean isCovering = indexDefinition.contains("INCLUDE");
        assertQuery(STALE_INDEX_QUERIES[0])
                .noLeakCheck()
                .timestamp("ts")
                .supportsRandomAccess(!isCovering)
                .expectSize(isCovering)
                .returns(expected);
    }

    /**
     * Non-WAL: the _txn commit switches its record and then fails to msync it, so the commit has
     * landed. rollback(), run when the writer returns to the pool, keeps the committed index. The next
     * merge updates it again, and the index answers after a restart and through CONVERT TO NATIVE.
     */
    private void assertInPlaceIndexTxnMsyncFailureLands(String indexDefinition, String timestampType) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setInPlaceParquetO3Properties();
        final boolean isNanos = "TIMESTAMP_NS".equals(timestampType);
        final TxnMsyncFailingFacade ff = new TxnMsyncFailingFacade("pt");
        final SymRow[] o3Rows = txnExtendingMergeRows();
        final SymRow[] nextMergeRows = {new SymRow("a", 201, "2024-01-01", "02:30")};
        final String referenceSql = "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'a'";
        final String indexSql = "SELECT s, v, ts FROM pt WHERE s = 'a'";
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE pt (s SYMBOL " + indexDefinition + ", v INT, ts " + timestampType + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(symRowsInsert(SYM_BASE_ROWS));
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            final long txnBefore = getTableTxn("pt");
            ff.isArmed.set(true);
            assertExceptionNoLeakCheck(symRowsInsert(o3Rows), -1, "could not msync");
            Assert.assertFalse(ff.isArmed.get());
            assertFirstDayRowsOfA(indexDefinition, expectedStaleIndexQueryResult(0, isNanos, SYM_BASE_ROWS, o3Rows));
            assertSqlCursors(referenceSql, indexSql);
            Assert.assertEquals(txnBefore + 1, getTableTxn("pt"));
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }

            // the next merge moves the index to the next version and purges the one the landed commit built
            execute(symRowsInsert(nextMergeRows));
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            final String expectedRows = expectedStaleIndexQueryResult(0, isNanos, SYM_BASE_ROWS, o3Rows, nextMergeRows);
            assertFirstDayRowsOfA(indexDefinition, expectedRows);

            engine.releaseAllWriters();
            engine.releaseAllReaders();
            assertFirstDayRowsOfA(indexDefinition, expectedRows);
            execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
            assertFirstDayRowsOfA(indexDefinition, expectedRows);
            assertSqlCursors(referenceSql, indexSql);
        });
    }

    /**
     * WAL: the _txn msync fails after the commit landed. The apply job marks the writer distressed and
     * suspends the table; after RESUME WAL the committed index answers and the commit is not applied
     * twice, across a reopen and VACUUM TABLE too.
     */
    private void assertInPlaceIndexTxnMsyncFailureWal(String indexDefinition) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setInPlaceParquetO3Properties();
        final byte indexType = indexDefinition.contains("POSTING") ? IndexType.POSTING : IndexType.BITMAP;
        final TxnMsyncFailingFacade ff = new TxnMsyncFailingFacade("pt");
        final String referenceSql = "SELECT s, v, ts FROM pt WHERE s::VARCHAR = 'a'";
        final String indexSql = "SELECT s, v, ts FROM pt WHERE s = 'a'";
        final String expectedRows = expectedStaleIndexQueryResult(0, false, SYM_BASE_ROWS, SYM_MERGE_ROWS);
        assertMemoryLeak(ff, () -> {
            createIndexedParquetTable(indexDefinition, "TIMESTAMP");
            final TableToken tableToken = engine.verifyTableName("pt");
            final long txnBefore = getTableTxn("pt");
            ff.isArmed.set(true);
            execute(symRowsInsert(SYM_MERGE_ROWS));
            drainWalQueue();
            Assert.assertFalse(ff.isArmed.get());
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));

            execute("ALTER TABLE pt RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            Assert.assertEquals(txnBefore + 1, getTableTxn("pt"));
            if (indexType == IndexType.BITMAP) {
            }
            assertFirstDayRowsOfA(indexDefinition, expectedRows);
            assertQuery("SELECT count() FROM pt")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" + (SYM_BASE_ROWS.length + SYM_MERGE_ROWS.length) + "\n");
            assertSqlCursors(referenceSql, indexSql);

            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }

            execute("VACUUM TABLE pt");
            drainWalQueue();
            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }
            assertFirstDayRowsOfA(indexDefinition, expectedRows);
            assertSqlCursors(referenceSql, indexSql);
        });
    }

    private static void setInPlaceParquetO3Properties() {
        // small row groups and permissive rewrite thresholds keep the O3 merge in place
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);
    }

    private static void assertColumnTopsZero(String context) {
        for (String column : COLUMN_TOP_SHAPE_COLUMN_NAMES) {
            Assert.assertEquals(context + ", column " + column, 0, getColumnTop("pt", 0, column));
        }
    }

    private static void assertColumnTopShapeQueriesMatchTwin(String context) throws Exception {
        assertQueriesMatchTwin("pt", context, COLUMN_TOP_SHAPE_QUERIES);
    }

    /**
     * Every query, run on {@code table}, returns what it returns on the native twin table tw, which
     * received the same DDL and rows but never became parquet. The queries name the table {t}.
     */
    private static void assertQueriesMatchTwin(String table, String context, String[] queries) throws Exception {
        for (String sql : queries) {
            try {
                assertSqlCursors(sql.replace("{t}", "tw"), sql.replace("{t}", table));
            } catch (AssertionError e) {
                throw new AssertionError(context + ": " + sql, e);
            }
        }
    }

    private void assertInPlaceColumnTopShapes(String indexSuffix) throws Exception {
        // For each start shape of the column tops of s and of the columns added with it, an append and
        // a merge in place. CONVERT TO PARQUET writes the rows of a column top as NULLs, so the parquet
        // partition starts with top 0 in every shape. Afterwards _cv says what the parquet file holds,
        // every column from row 0, and every index query and CONVERT TO NATIVE agree with the native twin
        // table.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                for (ColumnTopShape shape : ColumnTopShape.values()) {
                    for (boolean isAppend : new boolean[]{true, false}) {
                        final String context = "index " + indexSuffix + ", " + walMode + ", " + shape + (isAppend ? ", append" : ", merge");
                        execute("DROP TABLE IF EXISTS pt");
                        execute("DROP TABLE IF EXISTS tw");
                        createColumnTopShapeTable("pt", shape, indexSuffix, walMode, COLUMN_TOP_SHAPE_P1_ROWS, true);
                        createColumnTopShapeTable("tw", shape, indexSuffix, walMode, COLUMN_TOP_SHAPE_P1_ROWS, false);
                        assertColumnTopsZero(context + ", converted");
                        final long partitionNameTxn = getParquetPartitionNameTxn("pt", 0);
                        final String[] o3Rows = isAppend ? COLUMN_TOP_SHAPE_APPEND_ROWS : COLUMN_TOP_SHAPE_MERGE_ROWS;
                        try (
                                RecordCursorFactory factory = select(COLUMN_TOP_SHAPE_NULL_SQL);
                                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                        ) {
                            execute(columnTopShapeInsert("pt", o3Rows));
                            execute(columnTopShapeInsert("tw", o3Rows));
                            drainWalQueue();
                            assertStaleCursor(context, COLUMN_TOP_SHAPE_P1_NULL_ROWS, factory, cursor);
                        }
                        Assert.assertEquals(context, partitionNameTxn, getParquetPartitionNameTxn("pt", 0));
                        assertColumnTopsZero(context);
                        assertQuery("SELECT v, ts, s FROM pt WHERE s = 'x'")
                                .noLeakCheck()
                                .timestamp("ts")
                                .returns(isAppend
                                        ? """
                                        v\tts\ts
                                        101\t2024-01-01T08:10:00.000000Z\tx
                                        105\t2024-01-01T08:50:00.000000Z\tx
                                        """
                                        : """
                                        v\tts\ts
                                        101\t2024-01-01T00:30:00.000000Z\tx
                                        105\t2024-01-01T09:30:00.000000Z\tx
                                        """);
                        assertQuery("SELECT v, ts, s FROM pt WHERE s = 'x'")
                                .noLeakCheck()
                                .withBatchPlanContaining("Index Scan", "keys: s = 'x'")
                                .assertsPlanContaining("Index forward scan on: s");
                        assertColumnTopShapeQueriesMatchTwin(context);
                        assertQueriesMatchTwin("pt", context, COLUMN_TOP_SHAPE_COVERED_QUERIES);
                        execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                        drainWalQueue();
                        assertColumnTopShapeQueriesMatchTwin(context + ", native");
                        // in the ZERO shape s is the first column added to the empty table, so its column
                        // name txn is 0, which its covering .pc file names share with txn NONE
                        assertQueriesMatchTwin("pt", context + ", native", COLUMN_TOP_SHAPE_COVERED_QUERIES);
                    }
                }
            }
        });
    }

    private void assertLegacyColumnTopInsidePartition(String o3Timestamp) throws Exception {
        // Fixtures legacy_live_top and legacy_live_top_posting: an earlier version left top 8 of 9 rows
        // for s, d and vc in parquet partition 2024-01-01, so readers use the index of s with 8 implicit
        // NULL rows. k has top 0. The next commit, an append or a merge, zeroes the tops, and rebuilding
        // the index of s under its live name would change what those readers read: the commit rewrites
        // the partition into a new directory instead, see O3PartitionJob.hasLiveIndexUnderColumnTop().
        // Cursors opened before it keep their rows.
        setInPlaceParquetO3Properties();
        assertMemoryLeak(() -> {
            for (String table : new String[]{"legacy_live_top", "legacy_live_top_posting"}) {
                final boolean isPosting = table.endsWith("_posting");
                final byte indexType = isPosting ? IndexType.POSTING : IndexType.BITMAP;
                final String context = table + ", O3 row at " + o3Timestamp;
                execute("DROP TABLE IF EXISTS tw");
                loadStaleColumnTopFixture(table);
                createLegacyLiveTopTwin(isPosting);
                for (String column : new String[]{"s", "d", "vc"}) {
                    Assert.assertEquals(context + ", column " + column, 8, getColumnTop(table, 0, column));
                }
                Assert.assertEquals(context, 0, getColumnTop(table, 0, "k"));
                final long partitionNameTxn = getParquetPartitionNameTxn(table, 0);
                final String o3Insert = "INSERT INTO " + table + " (k, v, ts, d, vc, s) VALUES ('a', 101, '" + o3Timestamp + "', 1.5, 'x101', 'x')";
                try (
                        RecordCursorFactory nullFactory = select("SELECT v, ts, s FROM " + table + " WHERE s IS NULL AND ts IN '2024-01-01'");
                        RecordCursor nullCursor = nullFactory.getCursor(sqlExecutionContext);
                        RecordCursorFactory valueFactory = select("SELECT v, ts, s FROM " + table + " WHERE s = 'y'");
                        RecordCursor valueCursor = valueFactory.getCursor(sqlExecutionContext);
                        RecordCursorFactory kFactory = select("SELECT v, ts, k FROM " + table + " WHERE k = 'a' AND ts IN '2024-01-01'");
                        RecordCursor kCursor = kFactory.getCursor(sqlExecutionContext)
                ) {
                    execute(o3Insert);
                    execute(o3Insert.replace("INSERT INTO " + table + " ", "INSERT INTO tw "));
                    assertStaleCursor(context + ", s IS NULL", COLUMN_TOP_SHAPE_P1_NULL_ROWS, nullFactory, nullCursor);
                    assertStaleCursor(
                            context + ", s = 'y'",
                            """
                                    v\tts\ts
                                    9\t2024-01-01T08:00:00.000000Z\ty
                                    """,
                            valueFactory,
                            valueCursor
                    );
                    assertStaleCursor(
                            context + ", k = 'a'",
                            """
                                    v\tts\tk
                                    1\t2024-01-01T00:00:00.000000Z\ta
                                    3\t2024-01-01T02:00:00.000000Z\ta
                                    5\t2024-01-01T04:00:00.000000Z\ta
                                    7\t2024-01-01T06:00:00.000000Z\ta
                                    """,
                            kFactory,
                            kCursor
                    );
                }
                Assert.assertNotEquals(context, partitionNameTxn, getParquetPartitionNameTxn(table, 0));
                for (String column : new String[]{"s", "d", "vc", "k"}) {
                    Assert.assertEquals(context + ", column " + column, 0, getColumnTop(table, 0, column));
                }
                assertQuery("SELECT v, ts, s FROM " + table + " WHERE s = 'x'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("v\tts\ts\n101\t" + o3Timestamp + "\tx\n");
                assertQueriesMatchTwin(table, context, LEGACY_LIVE_TOP_QUERIES);

                engine.releaseInactive();
                try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                    purgeJob.run();
                }
                assertQueriesMatchTwin(table, context + ", after purge", LEGACY_LIVE_TOP_QUERIES);

                execute("ALTER TABLE " + table + " CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                assertQueriesMatchTwin(table, context + ", native", LEGACY_LIVE_TOP_QUERIES);
            }
        });
    }

    /**
     * After a failed CONVERT TO NATIVE, the _cv file, the column tops and the partition are those of
     * before, the new partition directory is gone, and the queries return what they did before.
     */
    private static void assertConvertFailureKeptState(
            String table,
            String context,
            long columnVersion,
            String[] columns,
            long[] tops,
            String[] querySnapshot
    ) throws Exception {
        Assert.assertEquals(context, columnVersion, readColumnVersionFileVersion(table));
        // asserts the partition is parquet
        getParquetPartitionNameTxn(table, 0);
        for (int i = 0; i < columns.length; i++) {
            Assert.assertEquals(context + ", column " + columns[i], tops[i], getColumnTop(table, 0, columns[i]));
        }
        final File tableDir = new File(configuration.getDbRoot().toString(), engine.verifyTableName(table).getDirName());
        final String[] partitionDirs = tableDir.list((_, name) -> name.startsWith("2024-01-01"));
        Assert.assertNotNull(partitionDirs);
        Assert.assertEquals(context + ": " + Arrays.toString(partitionDirs), 1, partitionDirs.length);
        Assert.assertArrayEquals(context, querySnapshot, snapshotQueries(table, CONVERT_FAILURE_QUERIES));
    }

    /**
     * Table pt of the failure tests, converted: s and st start at row group 1, bt keeps its top of 5.
     */
    private void assertConvertFailureTableConverted(String table, String context) throws Exception {
        Assert.assertEquals(context, PartitionFormat.NATIVE, getPartitionFormat(table));
        Assert.assertEquals(context, 4, getColumnTop(table, 0, "s"));
        Assert.assertEquals(context, 5, getColumnTop(table, 0, "bt"));
        Assert.assertEquals(context, 4, getColumnTop(table, 0, "st"));
        assertQuery("SELECT v, ts, s, bt, st FROM " + table + " WHERE ts IN '2024-01-01'")
                .noLeakCheck()
                .timestamp("ts")
                .returns("""
                        v\tts\ts\tbt\tst
                        1\t2024-01-01T00:00:00.000000Z\t\t0\t
                        2\t2024-01-01T01:00:00.000000Z\t\t0\t
                        3\t2024-01-01T02:00:00.000000Z\t\t0\t
                        4\t2024-01-01T03:00:00.000000Z\t\t0\t
                        5\t2024-01-01T04:00:00.000000Z\t\t0\t
                        6\t2024-01-01T05:00:00.000000Z\tx\t6\t\u00e9\ud834\udd1e6
                        7\t2024-01-01T06:00:00.000000Z\t\t-7\t
                        8\t2024-01-01T07:00:00.000000Z\ta\t0\t
                        """);
        assertQueriesMatchTwin(table, context, CONVERT_FAILURE_QUERIES);
        assertQueriesMatchTwin(table, context, new String[]{"SELECT * FROM {t}", "SELECT v, ts, s FROM {t} WHERE s IS NULL", "SELECT v, ts, s FROM {t} WHERE s = 'a'"});
    }

    private void assertConvertToNativeFailureKeepsColumnTops(boolean isLegacy, boolean isAsync) throws Exception {
        // Three failures of CONVERT TO NATIVE in a row on one table, each through the writer pool or the
        // command queue of a writer the test holds: the _txn commit after the _cv commit, the index
        // rebuild of s, and the open of the last column file. The conversion changes the column top of s,
        // which starts at row group 1 of pt and has a stale top in the legacy fixture, so it rebuilds the
        // index. Each failure leaves the committed state of before the CONVERT, in the files and in the
        // writer, which then commits a row of another partition. A last CONVERT succeeds. Index queries on
        // the legacy parquet partition fail, see TableReader.checkParquetIndexes(), before and after each
        // failure.
        setInPlaceParquetO3Properties();
        final String table = isLegacy ? "legacy_absent_merged" : "pt";
        final ConvertToNativeFailingFacade ff = new ConvertToNativeFailingFacade(table);
        assertMemoryLeak(ff, () -> {
            final String[] columns;
            final long[] tops;
            if (isLegacy) {
                loadStaleColumnTopFixture(table);
                createLegacyAbsentMergedTwin();
                columns = new String[]{"s", "d"};
                tops = new long[]{-1, -1};
            } else {
                createConvertFailureTable(table, "BYPASS WAL", true);
                createConvertFailureTable("tw", "BYPASS WAL", false);
                columns = CONVERT_FAILURE_COLUMNS;
                tops = new long[]{0, 0, 0};
            }
            for (String t : new String[]{table, "tw"}) {
                execute(CONVERT_FAILURE_PARTITIONS_INSERT.replace("{t}", t));
            }
            final long columnVersion = readColumnVersionFileVersion(table);
            final String[] querySnapshot = snapshotQueries(table, CONVERT_FAILURE_QUERIES);
            Assert.assertEquals(isLegacy, querySnapshot[1].contains(STALE_PARQUET_INDEX_ERROR));
            final String convertSql = "ALTER TABLE " + table + " CONVERT PARTITION TO NATIVE LIST '2024-01-01'";
            final String[] failures = {"_txn commit", "index rebuild", "column file open"};
            final String[] failingFileNames = {null, "s.k", isLegacy ? "d.d" : "st.d"};
            final String[] errors = {"No space left", "could not open read-write", "could not open"};
            if (isAsync) {
                try (TableWriter writer = getWriter(table)) {
                    final int partitionColumnIndex = writer.getMetadata().getColumnIndex("s");
                    for (int i = 0; i < failures.length; i++) {
                        final String context = "async writer, failed " + failures[i];
                        ff.arm(i == 0, failingFileNames[i]);
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            final CompiledQuery cq = compiler.compile(convertSql, sqlExecutionContext);
                            try (OperationFuture fut = cq.execute(eventSubSequence)) {
                                writer.tick();
                                fut.await();
                            }
                            Assert.fail(context + ": the CONVERT must fail");
                        } catch (SqlException | CairoException e) {
                            TestUtils.assertContains(context, e.getMessage(), errors[i]);
                        }
                        Assert.assertTrue(context, ff.hasFired());
                        Assert.assertEquals(context, PartitionFormat.PARQUET, writer.getPartitionFormat(0));
                        Assert.assertEquals(context, tops[0], writer.columnVersionReader().getColumnTop(writer.getPartitionTimestamp(0), partitionColumnIndex));
                        assertConvertFailureKeptState(table, context, columnVersion, columns, tops, querySnapshot);
                        // the writer commits a row of partition 2024-01-02 on the committed state of before the CONVERT
                        final TableWriter.Row row = writer.newRow(1_704_153_600_000_000L + 5 * Micros.HOUR_MICROS + i * Micros.MINUTE_MICROS);
                        row.putInt(0, 500 + i);
                        row.append();
                        writer.commit();
                        execute("INSERT INTO tw (v, ts) VALUES (" + (500 + i) + ", '2024-01-02T05:0" + i + ":00.000000Z')");
                        assertConvertFailureKeptState(table, context + ", after commit", columnVersion, columns, tops, querySnapshot);
                    }
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        final CompiledQuery cq = compiler.compile(convertSql, sqlExecutionContext);
                        try (OperationFuture fut = cq.execute(eventSubSequence)) {
                            writer.tick();
                            fut.await();
                        }
                    }
                }
            } else {
                for (int i = 0; i < failures.length; i++) {
                    final String context = "pooled writer, failed " + failures[i];
                    ff.arm(i == 0, failingFileNames[i]);
                    try {
                        execute(convertSql);
                        Assert.fail(context + ": the CONVERT must fail");
                    } catch (CairoException e) {
                        TestUtils.assertContains(context, e.getFlyweightMessage(), errors[i]);
                    }
                    Assert.assertTrue(context, ff.hasFired());
                    assertConvertFailureKeptState(table, context, columnVersion, columns, tops, querySnapshot);
                    for (String t : new String[]{table, "tw"}) {
                        execute("INSERT INTO " + t + " (v, ts) VALUES (" + (500 + i) + ", '2024-01-02T05:0" + i + ":00.000000Z')");
                    }
                    assertConvertFailureKeptState(table, context + ", after commit", columnVersion, columns, tops, querySnapshot);
                }
                if (!isLegacy) {
                    // the parquet -> native pre-pass of ALTER COLUMN TYPE fails the same way
                    ff.arm(false, "st.d");
                    assertExceptionNoLeakCheck("ALTER TABLE pt ALTER COLUMN v TYPE SYMBOL", -1, "could not open");
                    Assert.assertTrue(ff.hasFired());
                    engine.releaseAllWriters();
                    assertConvertFailureKeptState(table, "failed pre-pass", columnVersion, columns, tops, querySnapshot);
                }
                execute(convertSql);
            }
            if (isLegacy) {
                assertLegacyAbsentMergedNative(table, "converted");
            } else {
                assertConvertFailureTableConverted(table, "converted");
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            if (isLegacy) {
                assertLegacyAbsentMergedNative(table, "converted, reopen");
            } else {
                assertConvertFailureTableConverted(table, "converted, reopen");
            }
        });
    }

    private void assertLegacyAbsentMergedNative(String table, String context) throws Exception {
        Assert.assertEquals(context, PartitionFormat.NATIVE, getPartitionFormat(table));
        Assert.assertEquals(context, 0, getColumnTop(table, 0, "s"));
        Assert.assertEquals(context, 0, getColumnTop(table, 0, "d"));
        assertQuery("SELECT v, ts, s, d FROM " + table + " WHERE s = 'x'")
                .noLeakCheck()
                .timestamp("ts")
                .returns("""
                        v\tts\ts\td
                        101\t2024-01-01T04:30:00.000000Z\tx\t1.5
                        """);
        assertQuery("SELECT v, ts, s FROM " + table + " WHERE s IS NULL AND ts IN '2024-01-01'")
                .noLeakCheck()
                .timestamp("ts")
                .returns(COLUMN_TOP_SHAPE_P1_NULL_ROWS);
        assertQuery("SELECT v, ts, s FROM " + table + " WHERE s = 'x'")
                .noLeakCheck()
                .withBatchPlanContaining("Index Scan", "keys: s = 'x'")
                .assertsPlanContaining("Index forward scan on: s");
        assertQueriesMatchTwin(table, context, LEGACY_ABSENT_NATIVE_QUERIES);
    }

    private void assertLegacyLiveTopNative(String table, String context) throws Exception {
        Assert.assertEquals(context, PartitionFormat.NATIVE, getPartitionFormat(table));
        for (String column : new String[]{"s", "d", "vc", "k"}) {
            Assert.assertEquals(context + ", column " + column, 0, getColumnTop(table, 0, column));
        }
        assertQuery("SELECT v, ts, s, d, vc FROM " + table + " WHERE s = 'y'")
                .noLeakCheck()
                .timestamp("ts")
                .returns("""
                        v\tts\ts\td\tvc
                        9\t2024-01-01T08:00:00.000000Z\ty\t2.5\ty9
                        """);
        assertQuery("SELECT v, ts, s FROM " + table + " WHERE s IS NULL AND ts IN '2024-01-01'")
                .noLeakCheck()
                .timestamp("ts")
                .returns(COLUMN_TOP_SHAPE_P1_NULL_ROWS);
        assertQueriesMatchTwin(table, context, LEGACY_LIVE_TOP_QUERIES);
    }

    private static void assertLegacyQueriesMatchTwin(String table, String context) throws Exception {
        assertQueriesMatchTwin(table, context, LEGACY_ABSENT_QUERIES);
    }

    private static String columnTopShapeInsert(String table, String... rows) {
        return "INSERT INTO " + table + " (v, ts, s, d, i, l, vc, st, ch, bo, bt, sh, u, ip, l256, g, d18, d38, arr, sy, tn) VALUES " + String.join(", ", rows);
    }

    /**
     * A row with a value derived from {@code v} in every column added with s, or NULL in all of them
     * when {@code s} is null.
     */
    private static String columnTopShapeRow(int v, String timestamp, String s) {
        if (s == null) {
            return "(" + v + ", '" + timestamp + "'" + ", NULL".repeat(COLUMN_TOP_SHAPE_COLUMN_NAMES.length) + ")";
        }
        return "(" + v + ", '" + timestamp + "', '" + s + "', " + v + ".5, " + v + ", " + v + "000000000, 'vc" + v + "', 'st" + v + "', 'q', true, "
                + (v % 100) + "::BYTE, " + v + "::SHORT, '00000000-0000-0000-0000-" + String.format("%012d", v) + "', '10.0.0." + (v % 250) + "', '0x"
                + Integer.toHexString(v) + "'::LONG256, #9v1s, '" + v + ".25'::DECIMAL(18, 2), '" + v + ".1234'::DECIMAL(38, 4), ARRAY[" + v + ".0, 1.5], 'k"
                + (v % 3) + "', '2024-01-01T00:00:00." + String.format("%09d", v) + "Z'::TIMESTAMP_NS)";
    }

    /**
     * Partition 2024-01-01 gets {@code p1Rows} and 2024-01-02 two rows. s, with the index
     * {@code indexSuffix}, and the other columns of {@link #COLUMN_TOP_SHAPE_COLUMNS} are added at the
     * point of the {@code shape}.
     */
    private static void createColumnTopShapeTable(
            String table,
            ColumnTopShape shape,
            String indexSuffix,
            String walMode,
            String p1Rows,
            boolean isParquet
    ) throws Exception {
        execute("CREATE TABLE " + table + " (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
        if (shape == ColumnTopShape.ZERO) {
            addColumnTopShapeColumns(table, indexSuffix);
        }
        execute("INSERT INTO " + table + " (v, ts) VALUES " + p1Rows);
        if (shape == ColumnTopShape.AT_ROW_COUNT) {
            addColumnTopShapeColumns(table, indexSuffix);
        }
        execute("INSERT INTO " + table + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
        if (shape == ColumnTopShape.ABSENT) {
            addColumnTopShapeColumns(table, indexSuffix);
        }
        execute(columnTopShapeInsert(table, columnTopShapeRow(100, "2024-01-02T01:00:00.000000Z", "a")));
        drainWalQueue();
        if (isParquet) {
            execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
        }
    }

    private static void addColumnTopShapeColumns(String table, String indexSuffix) throws Exception {
        // one column per statement: a WAL table takes one structure change per ALTER
        for (String column : COLUMN_TOP_SHAPE_COLUMNS) {
            execute("ALTER TABLE " + table + " ADD COLUMN " + column);
        }
        execute("ALTER TABLE " + table + " ALTER COLUMN s ADD INDEX " + indexSuffix);
    }

    /**
     * Table {@code table} of the failure tests: s SYMBOL INDEX, bt BYTE and st STRING added after 5 of
     * the 8 rows of partition 2024-01-01, with a row group size of 4, and one row on 2024-01-02.
     */
    private static void createConvertFailureTable(String table, String walMode, boolean isParquet) throws Exception {
        execute("CREATE TABLE " + table + " (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
        execute("""
                INSERT INTO {t} (v, ts) VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z'),
                (3, '2024-01-01T02:00:00.000000Z'), (4, '2024-01-01T03:00:00.000000Z'), (5, '2024-01-01T04:00:00.000000Z')
                """.replace("{t}", table));
        execute("ALTER TABLE " + table + " ADD COLUMN s SYMBOL INDEX");
        execute("ALTER TABLE " + table + " ADD COLUMN bt BYTE");
        execute("ALTER TABLE " + table + " ADD COLUMN st STRING");
        execute("""
                INSERT INTO {t} VALUES (6, '2024-01-01T05:00:00.000000Z', 'x', 6, '\u00e9\ud834\udd1e6'),
                (7, '2024-01-01T06:00:00.000000Z', NULL, -7, ''), (8, '2024-01-01T07:00:00.000000Z', 'a', 0, NULL),
                (99, '2024-01-02T00:00:00.000000Z', 'a', 9, 'p2')
                """.replace("{t}", table));
        drainWalQueue();
        if (isParquet) {
            execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
        }
    }

    /**
     * The native twin of the legacy_absent_merged fixture: the statements that wrote it, without the
     * CONVERT.
     */
    private static void createLegacyAbsentMergedTwin() throws Exception {
        execute("CREATE TABLE tw (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO tw VALUES " + COLUMN_TOP_SHAPE_P1_ROWS + ", (99, '2024-01-02T00:00:00.000000Z')");
        execute("ALTER TABLE tw ADD COLUMN s SYMBOL INDEX");
        execute("ALTER TABLE tw ADD COLUMN d DOUBLE");
        execute("INSERT INTO tw VALUES (100, '2024-01-02T01:00:00.000000Z', 'a', 0.5)");
        execute("INSERT INTO tw VALUES (101, '2024-01-01T04:30:00.000000Z', 'x', 1.5)");
    }

    /**
     * The native twin of the legacy_live_top fixtures: the statements that wrote them, without the
     * CONVERT.
     */
    private static String staleFooterTopRow(String hour) {
        return "INSERT INTO {t} (v, bo, b, sh, c, i, s, ts) VALUES (8, true, 9, 9, 'Q', 9, 'late', '2020-01-01T" + hour + ":00:00.000000Z')";
    }

    private static void createLegacyLiveTopTwin(boolean isPosting) throws Exception {
        execute("CREATE TABLE tw (k SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO tw VALUES " + LEGACY_LIVE_TOP_P1_ROWS);
        execute("ALTER TABLE tw ADD COLUMN d DOUBLE");
        execute("ALTER TABLE tw ADD COLUMN vc VARCHAR");
        execute("ALTER TABLE tw ADD COLUMN s SYMBOL INDEX" + (isPosting ? " TYPE POSTING" : ""));
        execute("INSERT INTO tw (k, v, ts, d, vc, s) VALUES ('a', 99, '2024-01-02T00:00:00.000000Z', 0.5, 'p2', 'a')");
        execute("INSERT INTO tw (k, v, ts, d, vc, s) VALUES ('b', 9, '2024-01-01T08:00:00.000000Z', 2.5, 'y9', 'y')");
    }

    /**
     * Loads {@code table}, see {@link #loadStaleFooterTopFixture(String)}, and the native twin tw that the
     * SQL which wrote it writes. Runs each statement on both, with {@code {t}} for the table, and compares
     * every row after it, after a reopen and after CONVERT TO NATIVE. A merge into a native column top ends
     * the top, so the native twin is what the parquet partition must read like.
     */
    private static void assertStaleFooterTopMatchesTwin(String table, String... statements) throws Exception {
        assertMemoryLeak(() -> {
            loadStaleFooterTopFixture(table);
            createStaleFooterTopTwin(table);
            // 9.3.3 reads the rows right: the stale top bites only when something re-encodes them
            assertQueriesMatchTwin(table, "upgraded", STALE_FOOTER_TOP_QUERIES);
            for (String statement : statements) {
                for (String t : new String[]{table, "tw"}) {
                    execute(statement.replace("{t}", t));
                }
                drainWalQueue();
                assertQueriesMatchTwin(table, statement, STALE_FOOTER_TOP_QUERIES);
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertQueriesMatchTwin(table, "reopened", STALE_FOOTER_TOP_QUERIES);
            execute("ALTER TABLE " + table + " CONVERT PARTITION TO NATIVE LIST '2020-01-01'");
            drainWalQueue();
            assertQueriesMatchTwin(table, "converted to native", STALE_FOOTER_TOP_QUERIES);
        });
    }

    /**
     * Writes the native table tw with the SQL that wrote the fixture {@code table} on 9.3.3, see
     * {@link #loadStaleFooterTopFixture(String)}.
     */
    private static void createStaleFooterTopTwin(String table) throws SqlException {
        execute("CREATE TABLE tw (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        if (table.equals("stale_top_row_groups")) {
            execute("""
                    INSERT INTO tw VALUES
                    (1, '2020-01-01T00:00:00.000000Z'), (2, '2020-01-01T01:00:00.000000Z'),
                    (3, '2020-01-01T02:00:00.000000Z'), (4, '2020-01-01T03:00:00.000000Z'),
                    (5, '2020-01-01T04:00:00.000000Z'), (6, '2020-01-01T05:00:00.000000Z'),
                    (100, '2020-01-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE tw ADD COLUMN bo BOOLEAN");
            execute("ALTER TABLE tw ADD COLUMN b BYTE");
            execute("ALTER TABLE tw ADD COLUMN c CHAR");
            execute("""
                    INSERT INTO tw (v, bo, b, c, ts) VALUES
                    (11, true, 11, 'K', '2020-01-01T10:00:00.000000Z'), (12, true, 12, 'L', '2020-01-01T11:00:00.000000Z'),
                    (13, true, 13, 'M', '2020-01-01T12:00:00.000000Z'), (14, true, 14, 'N', '2020-01-01T13:00:00.000000Z'),
                    (15, true, 15, 'O', '2020-01-01T14:00:00.000000Z'), (16, true, 16, 'P', '2020-01-01T15:00:00.000000Z')
                    """);
            execute("INSERT INTO tw (v, bo, b, c, ts) VALUES (7, true, 5, 'Z', '2020-01-01T04:30:00.000000Z')");
            return;
        }
        execute("""
                INSERT INTO tw VALUES
                (1, '2020-01-01T00:00:00.000000Z'), (2, '2020-01-01T06:00:00.000000Z'),
                (3, '2020-01-01T12:00:00.000000Z'), (4, '2020-01-01T18:00:00.000000Z'),
                (100, '2020-01-02T00:00:00.000000Z')
                """);
        execute("ALTER TABLE tw ADD COLUMN bo BOOLEAN");
        execute("ALTER TABLE tw ADD COLUMN b BYTE");
        execute("ALTER TABLE tw ADD COLUMN sh SHORT");
        execute("ALTER TABLE tw ADD COLUMN c CHAR");
        execute("ALTER TABLE tw ADD COLUMN i INT");
        execute("ALTER TABLE tw ADD COLUMN s STRING");
        execute("""
                INSERT INTO tw (v, bo, b, sh, c, i, s, ts) VALUES
                (5, true, 6, 6, 'F', 6, 'six', '2020-01-01T20:00:00.000000Z'),
                (6, true, 7, 7, 'G', 7, 'seven', '2020-01-01T22:00:00.000000Z')
                """);
        if (!table.equals("legit_top")) {
            execute("INSERT INTO tw (v, bo, b, sh, c, i, s, ts) VALUES (7, true, 5, 555, 'Z', 555, 'mid', '2020-01-01T09:00:00.000000Z')");
        }
    }

    /**
     * Unpacks {@code table} from resources/parquet-stale-column-top and upgrades it as a server start
     * does: EngineMigration runs Mig941, which writes the _pm that 9.3.3 did not, and Mig1002. The
     * QuestDB 9.3.3 release wrote the fixtures (questdb-9.3.3-no-jre-bin.tar.gz, sha256
     * cc83a90d0de5669ba4c11749fd1a8180149d9fa8fd39e8681f563994ad58bb0d). Each table starts with
     * CREATE TABLE (v INT, ts TIMESTAMP) PARTITION BY DAY:
     * <ul>
     *     <li>stale_top, BYPASS WAL: INSERT (1, 00:00), (2, 06:00), (3, 12:00), (4, 18:00) on
     *     2020-01-01 and (100, '2020-01-02'), ADD COLUMN bo BOOLEAN, b BYTE, sh SHORT, c CHAR, i INT,
     *     s STRING, INSERT (5, true, 6, 6, 'F', 6, 'six', 20:00), (6, true, 7, 7, 'G', 7, 'seven',
     *     22:00), CONVERT '2020-01-01' TO PARQUET, INSERT (7, true, 5, 555, 'Z', 555, 'mid', 09:00).
     *     9.3.3 merged the last row into the one row group in place and kept the footer tops of 4,
     *     which cover it at row 2. It stored BOOLEAN, BYTE, SHORT and CHAR Required, and the merge
     *     counted no NULL in their chunks;</li>
     *     <li>stale_top_wal: the same as a WAL table;</li>
     *     <li>legit_top: stale_top without the last row, so its tops of 4 hold;</li>
     *     <li>stale_top_row_groups, BYPASS WAL, row group size 4: INSERT (1..6, 00:00..05:00) and (100,
     *     '2020-01-02'), ADD COLUMN bo BOOLEAN, b BYTE, c CHAR, INSERT (11..16, true, 11..16, 'K'..'P',
     *     10:00..15:00), CONVERT, INSERT (7, true, 5, 'Z', 04:30). The top of 6 covers row group 0 and
     *     the first 2 rows of row group 1, which the merge rewrote with the row at row 5. 9.3.3 cannot
     *     merge a row into a row group a top covers whole: it passes the empty chunk to the merge.</li>
     * </ul>
     */
    private static void loadStaleFooterTopFixture(String table) throws IOException {
        loadStaleColumnTopFixture(table);
        EngineMigration.migrateEngineTo(engine, ColumnType.VERSION, ColumnType.MIGRATION_VERSION, true);
    }

    /**
     * Unpacks the table {@code tableName} from resources/parquet-stale-column-top into the db root.
     * The fixtures hold column tops that only versions before the in-place parquet update kept _cv in
     * step with the file could write. A throwaway AbstractCairoTest wrote them at commit 0ea9e95767,
     * with the settings of {@link #setInPlaceParquetO3Properties()}, as BYPASS WAL tables:
     * <ul>
     *     <li>legacy_live_top: CREATE TABLE (k SYMBOL INDEX, v INT, ts TIMESTAMP), INSERT
     *     {@link #LEGACY_LIVE_TOP_P1_ROWS}, ADD COLUMN d DOUBLE, ADD COLUMN vc VARCHAR, ADD COLUMN s
     *     SYMBOL INDEX, INSERT ('a', 99, '2024-01-02', 0.5, 'p2', 'a'), CONVERT '2024-01-01' TO PARQUET,
     *     INSERT ('b', 9, '2024-01-01T08:00', 2.5, 'y9', 'y'): s, d and vc have top 8 of 9 rows;</li>
     *     <li>legacy_live_top_posting: the same with s SYMBOL INDEX TYPE POSTING;</li>
     *     <li>legacy_absent_merged: CREATE TABLE (v INT, ts TIMESTAMP), INSERT
     *     {@link #COLUMN_TOP_SHAPE_P1_ROWS} and (99, '2024-01-02'), ADD COLUMN s SYMBOL INDEX, ADD
     *     COLUMN d DOUBLE, INSERT (100, '2024-01-02T01:00', 'a', 0.5), CONVERT '2024-01-01' TO PARQUET,
     *     INSERT (101, '2024-01-01T04:30', 'x', 1.5): s and d keep top -1.</li>
     * </ul>
     * A covering POSTING index cannot have the first shape: that code fails its covering reseal.
     */
    private static void loadStaleColumnTopFixture(String tableName) throws IOException {
        final byte[] buffer = new byte[64 * 1024];
        final File root = new File(configuration.getDbRoot().toString());
        try (InputStream is = O3ParquetStaleReaderTest.class.getResourceAsStream("/parquet-stale-column-top/" + tableName + ".zip")) {
            Assert.assertNotNull(tableName, is);
            try (ZipInputStream zip = new ZipInputStream(is)) {
                ZipEntry entry;
                while ((entry = zip.getNextEntry()) != null) {
                    final File dest = new File(root, entry.getName());
                    if (!entry.isDirectory()) {
                        final File dir = dest.getParentFile();
                        if (!dir.exists()) {
                            Assert.assertTrue(dir.mkdirs());
                        }
                        try (FileOutputStream out = new FileOutputStream(dest)) {
                            int n;
                            while ((n = zip.read(buffer, 0, buffer.length)) > 0) {
                                out.write(buffer, 0, n);
                            }
                        }
                    }
                    zip.closeEntry();
                }
            }
        }
        engine.reloadTableNames();
        engine.reconcileTableNameRegistryState();
    }

    private void createIndexedParquetTable(String indexDefinition, String timestampType) throws Exception {
        execute("CREATE TABLE pt (s SYMBOL " + indexDefinition + ", v INT, ts " + timestampType + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute(symRowsInsert(SYM_BASE_ROWS));
        drainWalQueue();
        execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        drainWalQueue();
    }

    private String expectedStaleIndexQueryResult(int query, boolean isNanos, SymRow[]... rowSets) {
        final Predicate<SymRow> isFirstDay = row -> row.day.equals("2024-01-01");
        return switch (query) {
            case 0 -> symRowsText(isNanos, row -> "a".equals(row.s) && isFirstDay.test(row), SYM_ROW_BY_TS, rowSets);
            case 1 -> symRowsText(isNanos, row -> row.s == null && isFirstDay.test(row), SYM_ROW_BY_TS, rowSets);
            case 2 -> symRowsText(isNanos, row -> "".equals(row.s) && isFirstDay.test(row), SYM_ROW_BY_TS, rowSets);
            case 3 -> symRowsText(isNanos, row -> "d".equals(row.s) && isFirstDay.test(row), SYM_ROW_BY_TS, rowSets);
            case 4 ->
                    symRowsText(isNanos, row -> ("a".equals(row.s) || "b".equals(row.s)) && isFirstDay.test(row), SYM_ROW_BY_TS, rowSets);
            case 5 ->
                    symRowsText(isNanos, row -> "a".equals(row.s) && isFirstDay.test(row), SYM_ROW_BY_TS.reversed(), rowSets);
            case 6 -> symRowsLatestText(isNanos, row -> true, rowSets);
            case 7 -> symRowsLatestText(isNanos, row -> "b".equals(row.s) && isFirstDay.test(row), rowSets);
            default -> throw new AssertionError("unknown query " + query);
        };
    }

    private static long getParquetPartitionNameTxn(String tableName) {
        try (TableReader reader = getReader(tableName)) {
            Assert.assertTrue(reader.getTxFile().isPartitionParquet(0));
            return reader.getTxFile().getPartitionNameTxn(0);
        }
    }

    private void assertParquetColumnCount(int expectedColumnCount) {
        try (TableReader reader = getReader("x")) {
            int parquetCount = 0;
            for (int i = 0, n = reader.getPartitionCount(); i < n; i++) {
                if (reader.getPartitionFormat(i) != PartitionFormat.PARQUET) {
                    continue;
                }
                reader.openPartition(i);
                ParquetMetaFileReader meta = reader
                        .getAndInitParquetPartitionDecoder(i)
                        .metadata();
                Assert.assertEquals("column count on parquet partition " + i,
                        expectedColumnCount, meta.getColumnCount());
                Assert.assertTrue("row group count > 0", meta.getRowGroupCount() > 0);
                parquetCount++;
            }
            Assert.assertTrue("expected at least one parquet partition", parquetCount > 0);
        }
    }

    private void assertParquetSortColumn(String tableName, int expectedSortColumnIndex) {
        try (TableReader reader = getReader(tableName)) {
            int parquetCount = 0;
            for (int i = 0, n = reader.getPartitionCount(); i < n; i++) {
                if (reader.getPartitionFormat(i) != PartitionFormat.PARQUET) {
                    continue;
                }
                reader.openPartition(i);
                ParquetMetaFileReader meta = reader
                        .getAndInitParquetPartitionDecoder(i)
                        .metadata();
                Assert.assertEquals("sort column count on parquet partition " + i,
                        1, meta.getSortingColumnCount());
                Assert.assertEquals("sort column index on parquet partition " + i,
                        expectedSortColumnIndex, meta.getSortingColumnIndex(0));
                // The sole sort key is the designated timestamp, so the
                // designated-timestamp index must independently equal the
                // expected dense position. Asserting it against
                // getSortingColumnIndex(0) would be tautological: that getter
                // returns getDesignatedTimestampColumnIndex() whenever the
                // SORTING_IS_DTS_ASC flag is set (which it always is here).
                Assert.assertEquals("designated timestamp index on parquet partition " + i,
                        expectedSortColumnIndex, meta.getDesignatedTimestampColumnIndex());
                parquetCount++;
            }
            Assert.assertTrue("expected at least one parquet partition", parquetCount > 0);
        }
    }

    /**
     * Counts the files opened read-write, by file name.
     */
    private static class IndexFileOpenCounter extends TestFilesFacadeImpl {
        private final ConcurrentHashMap<String, AtomicInteger> openCounts = new ConcurrentHashMap<>();

        @Override
        public long openRW(LPSZ name, int opts) {
            final String path = Utf8s.stringFromUtf8Bytes(name);
            openCounts.computeIfAbsent(path.substring(path.lastIndexOf(Files.SEPARATOR) + 1), k -> new AtomicInteger()).incrementAndGet();
            return super.openRW(name, opts);
        }

        void clear() {
            openCounts.clear();
        }

        int getOpenCount(String fileName) {
            final AtomicInteger count = openCounts.get(fileName);
            return count == null ? 0 : count.get();
        }
    }

    /**
     * Counts the read-write opens of the BITMAP index files of column {@code s} in one partition
     * directory, s.k and s.v unless {@code track()} names them, and the truncations of the
     * descriptors those opens return.
     */
    private static class LiveIndexTruncateCounter extends TestFilesFacadeImpl {
        private final ConcurrentHashMap<Long, String> fileNamesByFd = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, AtomicInteger> openCounts = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, AtomicInteger> truncateCounts = new ConcurrentHashMap<>();
        private volatile String keyFileName = "s.k";
        private volatile String partitionDir;
        private volatile String valueFileName = "s.v";

        @Override
        public boolean close(long fd) {
            fileNamesByFd.remove(fd);
            return super.close(fd);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            final long fd = super.openRW(name, opts);
            final String dir = partitionDir;
            if (dir != null && fd > -1) {
                final String path = Utf8s.stringFromUtf8Bytes(name);
                for (String fileName : new String[]{keyFileName, valueFileName}) {
                    if (path.equals(dir + Files.SEPARATOR + fileName)) {
                        fileNamesByFd.put(fd, fileName);
                        openCounts.computeIfAbsent(fileName, k -> new AtomicInteger()).incrementAndGet();
                    }
                }
            }
            return fd;
        }

        @Override
        public boolean truncate(long fd, long size) {
            final String fileName = fileNamesByFd.get(fd);
            if (fileName != null) {
                truncateCounts.computeIfAbsent(fileName, k -> new AtomicInteger()).incrementAndGet();
            }
            return super.truncate(fd, size);
        }

        int getOpenCount(String fileName) {
            final AtomicInteger count = openCounts.get(fileName);
            return count == null ? 0 : count.get();
        }

        int getTruncateCount(String fileName) {
            final AtomicInteger count = truncateCounts.get(fileName);
            return count == null ? 0 : count.get();
        }

        void track(String partitionDir) {
            this.partitionDir = partitionDir;
        }

        void track(String partitionDir, String keyFileName, String valueFileName) {
            this.keyFileName = keyFileName;
            this.valueFileName = valueFileName;
            this.partitionDir = partitionDir;
        }
    }

    /**
     * Fails, once when armed, the extension of the _txn file of one table by its writer, or the open of a
     * file for append or read-write by its name, with or without the column name txn suffix.
     */
    private static class ConvertToNativeFailingFacade extends TxnExtendFailingFacade {
        private final AtomicInteger fileFailures = new AtomicInteger();
        private final AtomicReference<String> failingFileNameRef = new AtomicReference<>();
        private volatile boolean isTxnExtendFailing;

        ConvertToNativeFailingFacade(String tableName) {
            super(tableName);
        }

        @Override
        public int hardLink(LPSZ src, LPSZ hardLink) {
            return isFailingFile(src) ? -1 : super.hardLink(src, hardLink);
        }

        @Override
        public long openAppend(LPSZ name) {
            return isFailingFile(name) ? -1 : super.openAppend(name);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            return isFailingFile(name) ? -1 : super.openRW(name, opts);
        }

        void arm(boolean isTxnExtendFailing, String failingFileName) {
            this.isTxnExtendFailing = isTxnExtendFailing;
            isArmed.set(isTxnExtendFailing);
            failingFileNameRef.set(failingFileName);
            fileFailures.set(0);
        }

        boolean hasFired() {
            return isTxnExtendFailing ? !isArmed.get() : fileFailures.get() == 1;
        }

        private boolean isFailingFile(LPSZ name) {
            final String fileName = failingFileNameRef.get();
            if (fileName == null) {
                return false;
            }
            final String path = Utf8s.stringFromUtf8Bytes(name);
            final String lastSegment = path.substring(path.lastIndexOf(Files.SEPARATOR) + 1);
            if ((lastSegment.equals(fileName) || lastSegment.startsWith(fileName + '.')) && failingFileNameRef.compareAndSet(fileName, null)) {
                fileFailures.incrementAndGet();
                return true;
            }
            return false;
        }
    }

    /**
     * Fails, once when armed, a step of a move of a partition to a new directory version, each picked by the end of
     * a path: reports a file missing, fails to link a file, or fails to create or remove a directory.
     */
    private static class PartitionMoveFailingFacade extends TestFilesFacadeImpl {
        final AtomicReference<String> failingHardLinkFileName = new AtomicReference<>();
        final AtomicReference<String> failingMkdirsDir = new AtomicReference<>();
        final AtomicReference<String> failingRmdirDir = new AtomicReference<>();
        final AtomicReference<String> missingFileName = new AtomicReference<>();
        private final AtomicInteger failures = new AtomicInteger();

        @Override
        public boolean exists(LPSZ path) {
            return !isFailing(missingFileName, path) && super.exists(path);
        }

        @Override
        public int hardLink(LPSZ src, LPSZ hardLink) {
            return isFailing(failingHardLinkFileName, src) ? -1 : super.hardLink(src, hardLink);
        }

        @Override
        public int mkdirs(Path path, int mode) {
            return isFailing(failingMkdirsDir, path) ? -1 : super.mkdirs(path, mode);
        }

        @Override
        public boolean rmdir(Path name, boolean haltOnError) {
            return !isFailing(failingRmdirDir, name) && super.rmdir(name, haltOnError);
        }

        // whether every armed fault fired once since the last call
        boolean hasFired() {
            final boolean isFired = failures.get() > 0
                    && failingHardLinkFileName.get() == null
                    && failingMkdirsDir.get() == null
                    && failingRmdirDir.get() == null
                    && missingFileName.get() == null;
            failures.set(0);
            return isFired;
        }

        private boolean isFailing(AtomicReference<String> armedPathEnd, Utf8Sequence path) {
            final String pathEnd = armedPathEnd.get();
            if (pathEnd == null) {
                return false;
            }
            String text = Utf8s.stringFromUtf8Bytes(path);
            if (!text.isEmpty() && text.charAt(text.length() - 1) == Files.SEPARATOR) {
                text = text.substring(0, text.length() - 1);
            }
            if (text.endsWith(pathEnd) && armedPathEnd.compareAndSet(pathEnd, null)) {
                failures.incrementAndGet();
                return true;
            }
            return false;
        }
    }

    /**
     * Records the names of the files the writer links.
     */
    private static class HardLinkRecordingFacade extends TestFilesFacadeImpl {
        private final ConcurrentLinkedQueue<String> linkedFileNames = new ConcurrentLinkedQueue<>();

        @Override
        public int hardLink(LPSZ src, LPSZ hardLink) {
            final String path = Utf8s.stringFromUtf8Bytes(src);
            linkedFileNames.add(path.substring(path.lastIndexOf(Files.SEPARATOR) + 1));
            return super.hardLink(src, hardLink);
        }

        boolean hasLinked(String fileNamePrefix) {
            for (String fileName : linkedFileNames) {
                if (fileName.startsWith(fileNamePrefix)) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * Fails, once when armed, the msync of the _txn file of one table, and counts the read-write opens of
     * that file. TxWriter.finishABHeader() switches the record before it syncs it, so the commit that
     * sees the failure has landed. Only commit mode sync reaches the fault: MemoryCMARWImpl.sync() skips
     * the msync in async mode.
     */
    private static class TxnMsyncFailingFacade extends TestFilesFacadeImpl {
        final AtomicBoolean isArmed = new AtomicBoolean();
        private final String tableDirPrefix;
        private final Set<Long> txnAddresses = ConcurrentHashMap.newKeySet();
        private final AtomicInteger txnOpenCount = new AtomicInteger();
        private volatile long txnFd = -1;

        TxnMsyncFailingFacade(String tableName) {
            this.tableDirPrefix = Files.SEPARATOR + tableName;
        }

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            final long address = super.mmap(fd, len, offset, flags, memoryTag);
            if (fd == txnFd && address != FilesFacade.MAP_FAILED) {
                txnAddresses.add(address);
            }
            return address;
        }

        @Override
        public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            final long address = super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            if (fd == txnFd && address != FilesFacade.MAP_FAILED) {
                txnAddresses.remove(addr);
                txnAddresses.add(address);
            }
            return address;
        }

        @Override
        public void msync(long addr, long len, boolean async) {
            if (txnAddresses.contains(addr) && isArmed.compareAndSet(true, false)) {
                throw CairoException.critical(5).put("could not msync [test fault]");
            }
            super.msync(addr, len, async);
        }

        @Override
        public void munmap(long address, long size, int memoryTag) {
            txnAddresses.remove(address);
            super.munmap(address, size, memoryTag);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            final long fd = super.openRW(name, opts);
            if (
                    Utf8s.endsWithAscii(name, Files.SEPARATOR + TableUtils.TXN_FILE_NAME)
                            && (Utf8s.containsAscii(name, tableDirPrefix + '~') || Utf8s.containsAscii(name, tableDirPrefix + Files.SEPARATOR))
            ) {
                txnFd = fd;
                txnOpenCount.incrementAndGet();
            }
            return fd;
        }

        int getTxnOpenCount() {
            return txnOpenCount.get();
        }
    }

    private enum ColumnTopShape {
        // s and the columns added with it exist before partition 2024-01-01 has rows: top 0
        ZERO,
        // added after partition 2024-01-02 exists: absent from partition 2024-01-01, top -1
        ABSENT,
        // added while partition 2024-01-01 is the last one: top at its row count
        AT_ROW_COUNT
    }

    private record SymRow(String s, int v, String day, String time) {
        String timestampText(boolean isNanos) {
            return day + 'T' + time + (isNanos ? ":00.000000000Z" : ":00.000000Z");
        }
    }
}
