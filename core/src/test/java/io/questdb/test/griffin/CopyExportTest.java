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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.MetadataCacheReader;
import io.questdb.cairo.MetadataCacheWriter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriterMetrics;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cutlass.parquet.CopyExportRequestJob;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.CreateTableOperationImpl;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.Job;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.ParquetTestUtils;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.util.HashSet;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertTrue;


public class CopyExportTest extends AbstractCairoTest {

    // t from createDescExportSource() ordered by ts DESC
    private static final String DESC_EXPORT_ROWS = """
            ts\tx
            2024-01-03T12:00:00.000000Z\t6
            2024-01-03T00:00:00.000000Z\t5
            2024-01-02T12:00:00.000000Z\t4
            2024-01-02T00:00:00.000000Z\t3
            2024-01-01T12:00:00.000000Z\t2
            2024-01-01T00:00:00.000000Z\t1
            """;
    static HashSet<Class<?>> exceptionTypesToCatch = new HashSet<>();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        exportRoot = TestUtils.unchecked(() -> temp.newFolder("export").getAbsolutePath());
        inputRoot = exportRoot;
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_ROOT, exportRoot);
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, exportRoot);
        AbstractCairoTest.setUpStatic();
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        node1.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, exportRoot);
        FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path()) {
            path.of(exportRoot).$();
            if (ff.exists(path.$())) {
                ff.rmdir(path);
            }
        }
    }

    @Test
    public void testConcurrentInsertAndCopyPartitionFuzz() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table fuzz_table (ts timestamp, id long, value double, name string) timestamp(ts) partition by DAY WAL");

            StringBuilder initialInsert = new StringBuilder("insert into fuzz_table values ");
            for (int i = 0; i < 1000; i++) {
                if (i > 0) initialInsert.append(", ");
                initialInsert.append("(")
                        .append(1000 + i)
                        .append(", ")
                        .append(i)
                        .append(", ")
                        .append(i * 1.5)
                        .append(", 'name")
                        .append(i)
                        .append("')");
            }
            execute(initialInsert);
            drainWalQueue();

            Thread insertThread = new Thread(() -> {
                try (SqlExecutionContext threadCtx = TestUtils.createSqlExecutionCtx(engine)) {
                    for (int batch = 0; batch < 50; batch++) {
                        StringBuilder batchInsert = new StringBuilder("insert into fuzz_table values (");
                        for (int i = 0; i < 100; i++) {
                            if (i > 0) batchInsert.append("), (");
                            long id = 20000 + (batch * 100) + i;
                            batchInsert.append(10000 + i)
                                    .append(", ")
                                    .append(id)
                                    .append(", ")
                                    .append(id * 2.0)
                                    .append(", 'concurrent")
                                    .append(id)
                                    .append('\'');
                        }

                        batchInsert.append(')');
                        engine.execute(batchInsert, threadCtx);
                        drainWalQueue();
//                        Os.sleep(10);
                    }
                } catch (Exception e) {
                    LOG.error().$("Unexpected error in test insert thread: ").$(e).$();
                } finally {
                    Path.clearThreadLocals();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                }
            });

            CopyExportRunnable stmt = () -> {
                insertThread.start();
                Os.sleep(50);
                runAndFetchCopyExportID("copy fuzz_table to 'fuzz_output' with format parquet partition_by MONTH", sqlExecutionContext);
            };

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        try {
                            insertThread.join();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }

                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "fuzz_output.parquet" + "\t1\tfinished\n");

                        // Verify exported data integrity - should have at least initial 10k records
                        String countQuery = "select count(*) from read_parquet('" + exportRoot + File.separator + "fuzz_output.parquet')";
                        try (
                                RecordCursorFactory factory = select(countQuery);
                                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                        ) {
                            assertTrue(cursor.hasNext());
                            long count = cursor.getRecord().getLong(0);
                            assertTrue(count >= 1000);
                        }

                        assertQuery("select id, value, name from read_parquet('" + exportRoot + File.separator + "fuzz_output.parquet') where id = 0")
                                .noLeakCheck()
                                .returns("""
                                        id\tvalue\tname
                                        0\t0.0\tname0
                                        """);
                        assertQuery("select id, value, name from read_parquet('" + exportRoot + File.separator + "fuzz_output.parquet') where id = 999")
                                .noLeakCheck()
                                .returns("""
                                        id\tvalue\tname
                                        999\t1498.5\tname999
                                        """);

                        assertQuery("SELECT path from export_files() order by modifiedTime")
                                .noLeakCheck()
                                .returns("""
                                        path
                                        fuzz_output.parquet
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyAscTempTableKeepsDesignatedTimestamp() throws Exception {
        // Regression guard: an ascending SELECT through a non-partitioned temp table keeps its
        // designated timestamp in the exported file.
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            CopyExportRunnable stmt = () -> runAndFetchCopyExportID(
                    "COPY (SELECT ts, x, b FROM t WHERE x > 0) TO 'asc_filter' WITH FORMAT PARQUET",
                    sqlExecutionContext
            );
            CopyExportRunnable test = () -> assertEventually(() -> {
                assertQuery("SELECT num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("num_exported_files\tstatus\n1\tfinished\n");
                assertQuery("SELECT ts, x FROM read_parquet('" + exportRoot + File.separator + "asc_filter.parquet')")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tx
                                2024-01-01T00:00:00.000000Z\t1
                                2024-01-01T12:00:00.000000Z\t2
                                2024-01-02T00:00:00.000000Z\t3
                                2024-01-02T12:00:00.000000Z\t4
                                2024-01-03T00:00:00.000000Z\t5
                                2024-01-03T12:00:00.000000Z\t6
                                """);
            });
            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyCancelSyntaxError() throws Exception {
        assertQuery("copy 'foobar' cancel aw beans;")
                .fails(21, "unexpected token [aw]");
    }

    @Test
    public void testCopyDescTempTableAcrossBatches() throws Exception {
        // The temp table commits every 2 rows and the encoder cuts a row group every 2 rows, so the
        // 6 descending rows cross both boundaries twice and must keep their order across them.
        node1.setProperty(PropertyKey.CAIRO_PARQUET_EXPORT_BATCH_SIZE, 2);
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            assertTempTableCopyExport(
                    "SELECT ts, x, b FROM t WHERE x > 0 ORDER BY ts DESC",
                    " ROW_GROUP_SIZE 2",
                    "desc_batches",
                    DESC_EXPORT_ROWS,
                    true
            );
            assertParquetRowGroupCount(exportRoot + File.separator + "desc_batches.parquet", 3);
        });
    }

    @Test
    public void testCopyDescTempTableBinaryFilter() throws Exception {
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            assertTempTableCopyExport("SELECT ts, x, b FROM t WHERE x > 0 ORDER BY ts DESC", "", "desc_filter", DESC_EXPORT_ROWS, true);
        });
    }

    @Test
    public void testCopyDescTempTableBinaryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            assertTempTableCopyExport(
                    "SELECT ts, x, b FROM t ORDER BY ts DESC LIMIT 4",
                    "",
                    "desc_limit",
                    """
                            ts\tx
                            2024-01-03T12:00:00.000000Z\t6
                            2024-01-03T00:00:00.000000Z\t5
                            2024-01-02T12:00:00.000000Z\t4
                            2024-01-02T00:00:00.000000Z\t3
                            """,
                    true
            );
        });
    }

    @Test
    public void testCopyDescTempTableComputedBinary() throws Exception {
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            // rnd_bin() is unseeded, so only ts and x can be compared
            assertTempTableCopyExport("SELECT ts, x, rnd_bin(4, 4, 0) b FROM t ORDER BY ts DESC", "", "desc_computed", DESC_EXPORT_ROWS, false);
        });
    }

    @Test
    public void testCopyDescTempTableCte() throws Exception {
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            assertTempTableCopyExport(
                    "WITH q AS (SELECT ts, x, b FROM t WHERE x > 0 ORDER BY ts DESC) SELECT * FROM q",
                    "",
                    "desc_cte",
                    DESC_EXPORT_ROWS,
                    true
            );
        });
    }

    @Test
    public void testCopyDescTempTableEmptyResult() throws Exception {
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            assertTempTableCopyExport("SELECT ts, x, b FROM t WHERE x < 0 ORDER BY ts DESC", "", "desc_empty", "ts\tx\n", true);
        });
    }

    @Test
    public void testCopyDescTempTableMixedParquetNative() throws Exception {
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            // only the first day is parquet, the other two stay native
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            assertTempTableCopyExport("SELECT ts, x, b FROM t WHERE x > 0 ORDER BY ts DESC", "", "desc_mixed", DESC_EXPORT_ROWS, true);
        });
    }

    @Test
    public void testCopyDescTempTableNanosTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP_NS, x LONG, b BINARY) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT timestamp_sequence('2024-01-01', 43_200_000_000L)::TIMESTAMP_NS, x, rnd_bin(4, 4, 0) FROM long_sequence(6)");
            assertTempTableCopyExport(
                    "SELECT ts, x, b FROM t WHERE x > 0 ORDER BY ts DESC",
                    "",
                    "desc_nanos",
                    """
                            ts\tx
                            2024-01-03T12:00:00.000000000Z\t6
                            2024-01-03T00:00:00.000000000Z\t5
                            2024-01-02T12:00:00.000000000Z\t4
                            2024-01-02T00:00:00.000000000Z\t3
                            2024-01-01T12:00:00.000000000Z\t2
                            2024-01-01T00:00:00.000000000Z\t1
                            """,
                    true
            );
        });
    }

    @Test
    public void testCopyDescTempTableNegativeLimit() throws Exception {
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            // the last 4 rows of the descending order
            assertTempTableCopyExport(
                    "SELECT ts, x, b FROM t ORDER BY ts DESC LIMIT -4",
                    "",
                    "desc_neg_limit",
                    """
                            ts\tx
                            2024-01-02T12:00:00.000000Z\t4
                            2024-01-02T00:00:00.000000Z\t3
                            2024-01-01T12:00:00.000000Z\t2
                            2024-01-01T00:00:00.000000Z\t1
                            """,
                    true
            );
        });
    }

    @Test
    public void testCopyDescTempTableNonPartitionedSource() throws Exception {
        assertMemoryLeak(() -> {
            createDescExportSource("");
            assertTempTableCopyExport("SELECT ts, x, b FROM t WHERE x > 0 ORDER BY ts DESC", "", "desc_non_part", DESC_EXPORT_ROWS, true);
        });
    }

    @Test
    public void testCopyDescTempTableNullAndPreEpochTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            // A designated timestamp cannot be stored before 1970, so src keeps ts as a plain column
            // and the SELECT declares it designated after sorting.
            execute("CREATE TABLE src (ts TIMESTAMP, x LONG, b BINARY)");
            execute("""
                    INSERT INTO src VALUES
                        ('1970-01-01T00:00:00.000000Z', NULL, NULL),
                        ('2024-01-01T00:00:00.000000Z', 3, NULL)
                    """);
            execute("INSERT INTO src SELECT '1969-12-31T23:59:59.999999Z'::TIMESTAMP, 1, rnd_bin(4, 4, 0) FROM long_sequence(1)");
            assertTempTableCopyExport(
                    "SELECT ts, x, b FROM ((src ORDER BY ts) TIMESTAMP(ts)) ORDER BY ts DESC",
                    "",
                    "desc_pre_epoch",
                    """
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t3
                            1970-01-01T00:00:00.000000Z\tnull
                            1969-12-31T23:59:59.999999Z\t1
                            """,
                    true
            );
        });
    }

    @Test
    public void testCopyDescTempTableRetypedParquetColumn() throws Exception {
        assertMemoryLeak(() -> {
            // x went from INT to LONG after its first day became parquet, which sends the export
            // through the temp table to convert the column
            execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t SELECT timestamp_sequence('2024-01-01', 43_200_000_000L), x::INT FROM long_sequence(6)");
            drainWalQueue();
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            execute("ALTER TABLE t ALTER COLUMN x TYPE LONG");
            drainWalQueue();
            assertTempTableCopyExport("SELECT ts, x FROM t ORDER BY ts DESC", "", "desc_retyped", DESC_EXPORT_ROWS, true);
        });
    }

    @Test
    public void testCopyDescTempTableSingleRow() throws Exception {
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            assertTempTableCopyExport(
                    "SELECT ts, x, b FROM t WHERE x = 3 ORDER BY ts DESC",
                    "",
                    "desc_single",
                    """
                            ts\tx
                            2024-01-02T00:00:00.000000Z\t3
                            """,
                    true
            );
        });
    }

    @Test
    public void testCopyDescWithPartitionBy() throws Exception {
        // Regression guard: a partitioned export temp table keeps the designated timestamp for a
        // descending SELECT, and its O3 sort writes every day's file in ascending order.
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            final String outDir = exportRoot + File.separator + "desc_by_day" + File.separator;
            CopyExportRunnable stmt = () -> runAndFetchCopyExportID(
                    "COPY (SELECT ts, x, b FROM t WHERE x > 0 ORDER BY ts DESC) TO 'desc_by_day' WITH FORMAT PARQUET PARTITION_BY DAY",
                    sqlExecutionContext
            );
            CopyExportRunnable test = () -> assertEventually(() -> {
                assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("export_path\tnum_exported_files\tstatus\n" + outDir + "\t3\tfinished\n");
                for (int day = 1; day <= 3; day++) {
                    final long x = 2L * day - 1;
                    assertQuery("SELECT ts, x FROM read_parquet('" + outDir + "2024-01-0" + day + ".parquet')")
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns("ts\tx\n"
                                    + "2024-01-0" + day + "T00:00:00.000000Z\t" + x + "\n"
                                    + "2024-01-0" + day + "T12:00:00.000000Z\t" + (x + 1) + "\n");
                }
            });
            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyExportCancel() throws Exception {
        assertMemoryLeak(() -> {
            CopyExportRunnable stmt = () -> {
                try {
                    runAndFetchCopyExportID("copy (generate_series(0, '9999-01-01', '1U')) TO 'very_large_table' WITH FORMAT PARQUET;", sqlExecutionContext);
                } catch (SqlException e) {
                    throw new RuntimeException(e);
                } finally {
                    Path.clearThreadLocals();
                }
            };
            CopyExportRunnable test = () -> {
                try {
                    long copyID;
                    do {
                        copyID = engine.getCopyExportContext().getActiveExportId();
                    } while (copyID == -1);

                    StringSink sink = new StringSink();
                    Numbers.appendHex(sink, copyID, true);
                    String copyIDStr = sink.toString();
                    sink.clear();
                    sink.put("COPY '").put(copyIDStr).put("' CANCEL;");
                    try {
                        assertQuery(sink)
                                .noLeakCheck()
                                .returnsOnce("id\tstatus\n" + copyIDStr + "\tcancelled\n");
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                    // wait cancel finish
                    do {
                        copyID = engine.getCopyExportContext().getActiveExportId();
                    } while (copyID != -1);
                } finally {
                    Path.clearThreadLocals();
                }
            };
            testCopyExport(stmt, test, false, 1);
        });
    }

    @Test
    public void testCopyFilteredQuerySurvivesPartitionFormatChangeAfterQueue() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES (1, '2024-01-01'), (-1, '2024-01-01T01:00:00'), (2, '2024-01-02')");

            CopyExportRunnable statement = () -> runAndFetchCopyExportID(
                    "COPY (SELECT * FROM x WHERE val > 0) TO 'format_change' WITH FORMAT PARQUET",
                    sqlExecutionContext
            );
            Callable<Exception> callback = () -> {
                execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                return null;
            };
            CopyExportRunnable test = () -> assertEventually(() -> {
                assertQuery("SELECT num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("num_exported_files\tstatus\n1\tfinished\n");
                assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "format_change.parquet') ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                val\tts
                                1\t2024-01-01T00:00:00.000000Z
                                2\t2024-01-02T00:00:00.000000Z
                                """);
            });

            testCopyExport(statement, test, callback);

            execute("CREATE TABLE y (val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO y VALUES (1, '2024-01-01'), (-1, '2024-01-01T01:00:00'), (2, '2024-01-02')");
            execute("ALTER TABLE y CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            statement = () -> runAndFetchCopyExportID(
                    "COPY (SELECT * FROM y WHERE val > 0) TO 'format_change_reverse' WITH FORMAT PARQUET",
                    sqlExecutionContext
            );
            callback = () -> {
                execute("ALTER TABLE y CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                return null;
            };
            test = () -> assertEventually(() -> {
                assertQuery("SELECT num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("num_exported_files\tstatus\n1\tfinished\n");
                assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "format_change_reverse.parquet') ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                val\tts
                                1\t2024-01-01T00:00:00.000000Z
                                2\t2024-01-02T00:00:00.000000Z
                                """);
            });

            testCopyExport(statement, test, callback);
        });
    }

    @Test
    public void testCopyFusedInnerJoinGroupBySurvivesBuildTableGrowthAfterQueue() throws Exception {
        assertMemoryLeak(() -> assertCopyOfFusedJoinGroupByAfterBuildTableGrowth("INT", "(x % 5)::INT", "", "fused_inner_growth"));
    }

    @Test
    public void testCopyFusedLeftJoinGroupBySurvivesBuildTableGrowthAfterQueue() throws Exception {
        assertMemoryLeak(() -> assertCopyOfFusedJoinGroupByAfterBuildTableGrowth("INT", "(x % 5)::INT", "LEFT ", "fused_left_growth"));
    }

    @Test
    public void testCopyFusedSymbolKeyJoinGroupBySurvivesBuildTableGrowthAfterQueue() throws Exception {
        assertMemoryLeak(() -> assertCopyOfFusedJoinGroupByAfterBuildTableGrowth("SYMBOL", "('k' || (x % 5))::SYMBOL", "", "fused_symbol_growth"));
    }

    @Test
    public void testCopyKeyedGroupByTempTable() throws Exception {
        // A keyed GROUP BY returns its rows in hash order and TIMESTAMP(ts) re-attaches a designated
        // timestamp, so the SELECT declares no scan direction. The computed BINARY column sends the
        // export through the temp table, which must take every row whatever order they come in.
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            final String parquetPath = exportRoot + File.separator + "keyed_group_by.parquet";
            CopyExportRunnable stmt = () -> runAndFetchCopyExportID(
                    "COPY (SELECT ts, x, rnd_bin(4, 4, 0) b FROM ((SELECT ts, count() x FROM t GROUP BY ts) TIMESTAMP(ts)))" +
                            " TO 'keyed_group_by' WITH FORMAT PARQUET",
                    sqlExecutionContext
            );
            CopyExportRunnable test = () -> assertEventually(() -> {
                assertQuery("SELECT num_exported_files, status, message FROM \"sys.copy_export_log\" LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("num_exported_files\tstatus\tmessage\n1\tfinished\t\n");
                // the file declares no designated timestamp, as its rows need not ascend
                assertParquetHasNoDesignatedTimestamp(parquetPath);
                // the hash table decides the row order, so compare sorted
                assertQuery("SELECT ts, x FROM read_parquet('" + parquetPath + "') ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tx
                                2024-01-01T00:00:00.000000Z\t1
                                2024-01-01T12:00:00.000000Z\t1
                                2024-01-02T00:00:00.000000Z\t1
                                2024-01-02T12:00:00.000000Z\t1
                                2024-01-03T00:00:00.000000Z\t1
                                2024-01-03T12:00:00.000000Z\t1
                                """);
            });
            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyOptionError() throws Exception {
        assertQuery("copy test_table to 'test_table'  with format parquet1;")
                .fails(45, "unsupported format, only 'parquet' is supported");
        assertQuery("copy test_table to 'test_table'  with format parquet1;")
                .fails(45, "unsupported format, only 'parquet' is supported");

        execute("create table test_table (ts TIMESTAMP, x int) timestamp(ts) partition by day wal;");
        assertQuery("copy test_table to 'test_table'  with partition_by Day;")
                .fails(0, "export format must be specified, supported formats: 'parquet'");

        assertQuery("copy test_table to 'test_table'  with partition_by Day1;")
                .fails(51, "invalid partition by option: Day1");

        assertQuery("copy test_table to 'test_table'  with partition_by1 Day1;")
                .fails(38, "unrecognised option [option=partition_by1]");

        assertQuery("copy test_table to 'test_table'  with partition_by1 Day1;")
                .fails(38, "unrecognised option [option=partition_by1]");

        assertQuery("copy test_table to 'test_table'  with size_limit aa;")
                .fails(38, "size limit is not yet supported");

        assertQuery("copy test_table to 'test_table'  with compression_codec aa;")
                .fails(56, "invalid compression codec[aa], expected one of: uncompressed, snappy, gzip, brotli, zstd, lz4_raw");

        assertQuery("copy test_table to 'test_table'  with format parquet compression_codec uncompressed compression_level aa;")
                .fails(102, "found [tok='aa', len=2] bad integer");

        assertQuery("copy test_table to 'test_table'  with format parquet compression_codec zstd compression_level 120;")
                .fails(94, "ZSTD compression level must be between 1 and 22");

        assertQuery("copy test_table to 'test_table'  with format parquet compression_codec GZIP compression_level 120;")
                .fails(94, "GZIP compression level must be between 0 and 9");

        assertQuery("copy test_table to 'test_table'  with format parquet compression_codec BROTLI compression_level 120;")
                .fails(96, "Brotli compression level must be between 0 and 11");
        assertQuery("copy test_table to 'test_table'  with format parquet parquet_version 3;")
                .fails(69, "invalid parquet version: 3, expected 1 or 2");

        assertQuery("copy test_table to 'test_table'  with format parquet bloom_filter_fpp 0;")
                .fails(70, "bloom_filter_fpp must be between 0 and 1 (exclusive)");

        assertQuery("copy test_table to 'test_table'  with format parquet bloom_filter_fpp 1;")
                .fails(70, "bloom_filter_fpp must be between 0 and 1 (exclusive)");

        assertQuery("copy test_table to 'test_table'  with format parquet bloom_filter_fpp '1.5';")
                .fails(70, "bloom_filter_fpp must be between 0 and 1 (exclusive)");

        assertQuery("copy test_table to 'test_table'  with format parquet bloom_filter_fpp '-0.1';")
                .fails(70, "bloom_filter_fpp must be between 0 and 1 (exclusive)");

        assertQuery("copy test_table to 'test_table'  with format parquet bloom_filter_fpp abc;")
                .fails(70, "bad number");
    }

    @Test
    public void testCopyParquetBoundaryValuesMaxRowGroupSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (ts TIMESTAMP, x int) timestamp(ts) partition by day wal;");
            execute("insert into test_table values (0, 1)");
            drainWalQueue();

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'test_table' with format parquet row_group_size 2147483647", sqlExecutionContext);

            CopyExportRunnable test = () -> {
                assertEventually(() -> assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("export_path\tnum_exported_files\tstatus\n" +
                                exportRoot + File.separator + "test_table.parquet" + "\t1\tfinished\n"));
                assertQuery("select path, diskSizeHuman from export_files()  order by modifiedTime")
                        .noLeakCheck()
                        .returns("""
                                path\tdiskSizeHuman
                                test_table.parquet\t641.0 B
                                """);
            };
            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetBoundaryValuesMinRowGroupSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (ts TIMESTAMP, x int) timestamp(ts) partition by day wal;");
            execute("insert into test_table values (0, 1)");
            drainWalQueue();

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'test_table' with format parquet row_group_size 1", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                            .noLeakCheck()
                            .expectSize()
                            .returns("export_path\tnum_exported_files\tstatus\n" +
                                    exportRoot + File.separator + "test_table.parquet" + "\t1\tfinished\n"));

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetBoundaryValuesNegativeRowGroupSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (ts TIMESTAMP, x int) timestamp(ts) partition by day wal;");
            execute("insert into test_table values (0, 1)");
            drainWalQueue();

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'test_table' with format parquet row_group_size -1", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                            .noLeakCheck()
                            .expectSize()
                            .returns("export_path\tnum_exported_files\tstatus\n" +
                                    exportRoot + File.separator + "test_table.parquet" + "\t1\tfinished\n"));

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetBoundaryValuesZeroRowGroupSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (ts TIMESTAMP, x int) timestamp(ts) partition by day wal;");
            execute("insert into test_table values (0, 1)");
            drainWalQueue();

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'test_table' with format parquet row_group_size 0", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                            .noLeakCheck()
                            .expectSize()
                            .returns("export_path\tnum_exported_files\tstatus\n" +
                                    exportRoot + File.separator + "test_table.parquet" + "\t1\tfinished\n"));

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetDesignatedTimestampAfterDropColumn() throws Exception {
        // Regression test for designated timestamp detection in the batch
        // parquet encoder (create_partition_descriptor in jni.rs).
        //
        // populateFromTableReader() passes the reader timestamp index to Rust,
        // but the Rust code compares it with col_id (writer index). After a
        // DROP COLUMN the two diverge, causing the wrong column to be flagged
        // as the designated timestamp. If that column is not a TIMESTAMP type,
        // into_designated_with_order() fails and the export errors out.
        //
        //   dummy (0, INT) — dropped
        //   val   (1, DOUBLE)
        //   ts    (2, TIMESTAMP designated)
        //   extra (3, LONG)
        //
        // After DROP dummy: val reader=0(writer=1), ts reader=1(writer=2)
        // timestamp_index = 1 (reader index of ts).
        // Bug: col_id(val)=1 == timestamp_index → val (DOUBLE) flagged
        //      as designated → into_designated_with_order() fails.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        dummy INT,
                        val DOUBLE,
                        ts TIMESTAMP,
                        extra LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1, 1.0, '2024-01-01T00:00:00.000000Z', 10),
                    (2, 2.0, '2024-01-01T01:00:00.000000Z', 20),
                    (3, 3.0, '2024-01-02T00:00:00.000000Z', 30)
                    """);

            execute("ALTER TABLE t DROP COLUMN dummy");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("COPY t TO 'drop_col_test' WITH FORMAT parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        // The export must complete successfully — the encoder
                        // must correctly identify the designated timestamp
                        // using the writer index, not the reader index.
                        // Before the fix, the export failed with status=failed
                        // because into_designated_with_order() errored on the
                        // DOUBLE column that was incorrectly flagged.
                        assertQuery("SELECT status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        status
                                        finished
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetEmptyPartitionAfterDropColumn() throws Exception {
        // Regression test for populateEmptyPartition() timestamp index fix.
        // When the table is empty, the exporter calls populateEmptyPartition
        // instead of populateFromTableReader. After DROP COLUMN, the reader
        // timestamp index diverges from the writer index. Without the fix,
        // the Rust encoder misidentifies the designated timestamp column.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        dummy INT,
                        val DOUBLE,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            execute("ALTER TABLE t DROP COLUMN dummy");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("COPY t TO 'empty_drop_col' WITH FORMAT parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> assertQuery("SELECT status FROM \"sys.copy_export_log\" LIMIT -1")
                            .noLeakCheck()
                            .expectSize()
                            .returns("status\nfinished\n"));

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table all_types_empty (" +
                    "bool_col boolean, " +
                    "byte_col byte, " +
                    "short_col short, " +
                    "int_col int, " +
                    "long_col long, " +
                    "float_col float, " +
                    "double_col double, " +
                    "string_col string, " +
                    "symbol_col symbol, " +
                    "t_ns timestamp_ns, " +
                    "d_array DOUBLE[], " +
                    "ts timestamp" +
                    ") timestamp(ts)");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy all_types_empty to 'all_types_empty' with format parquet", sqlExecutionContext);
            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "all_types_empty.parquet" + "\t1\tfinished\n");
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "all_types_empty" + ".parquet')")
                                .noLeakCheck()
                                .timestamp("ts")
                                .returns("""
                                        bool_col\tbyte_col\tshort_col\tint_col\tlong_col\tfloat_col\tdouble_col\tstring_col\tsymbol_col\tt_ns\td_array\tts
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetExportFixedToVarConvertedColumn() throws Exception {
        // fixed->var lazy conversion (INT->STRING) over a parquet partition, exported via the
        // DIRECT_PAGE_FRAME path. The exported file must hold the formatted strings, not the
        // raw INT bytes reinterpreted as a var column.
        assertMemoryLeak(() -> assertParquetExportOfConvertedColumn("INT", "(x * 3)::INT", "STRING", """
                s\tts
                3\t2024-01-01T00:00:00.000000Z
                6\t2024-01-01T00:10:00.000000Z
                9\t2024-01-01T00:20:00.000000Z
                12\t2024-01-01T00:30:00.000000Z
                15\t2024-01-01T00:40:00.000000Z
                18\t2024-01-01T00:50:00.000000Z
                """));
    }

    @Test
    public void testCopyParquetExportSymbolToFixedConvertedColumn() throws Exception {
        // symbol->fixed lazy conversion (SYMBOL->LONG; parquet stores the symbol as a UTF-8
        // BYTE_ARRAY decoded as VARCHAR_SLICE) over a parquet partition, exported via the
        // DIRECT_PAGE_FRAME path. (A symbol->VARCHAR export is layout-compatible and is fine;
        // only conversions that change the fixed/var storage class are affected.)
        assertMemoryLeak(() -> assertParquetExportOfConvertedColumn("SYMBOL", "(x * 3)::STRING", "LONG", """
                s\tts
                3\t2024-01-01T00:00:00.000000Z
                6\t2024-01-01T00:10:00.000000Z
                9\t2024-01-01T00:20:00.000000Z
                12\t2024-01-01T00:30:00.000000Z
                15\t2024-01-01T00:40:00.000000Z
                18\t2024-01-01T00:50:00.000000Z
                """));
    }

    @Test
    public void testCopyParquetExportVarToFixedConvertedColumnSurvivesEmptyMetadataCacheWindow() throws Exception {
        // var->fixed lazy conversion (STRING->LONG) over a parquet partition, exported via the
        // TEMP_TABLE path. The empty cache forces determineExportMode() to hydrate the table
        // metadata before it can detect the pending conversion.
        assertMemoryLeak(() -> assertParquetExportOfConvertedColumn("STRING", "(x * 3)::STRING", "LONG", """
                s\tts
                3\t2024-01-01T00:00:00.000000Z
                6\t2024-01-01T00:10:00.000000Z
                9\t2024-01-01T00:20:00.000000Z
                12\t2024-01-01T00:30:00.000000Z
                15\t2024-01-01T00:40:00.000000Z
                18\t2024-01-01T00:50:00.000000Z
                """, true));
    }

    @Test
    public void testCopyParquetFailsWithIllegalSql() throws Exception {
        assertQuery("copy (select x from non_existing_table) to 'tmp' with format parquet")
                .fails(20, "table does not exist [table=non_existing_table]");
        assertQuery("copy (select a+1 from1 v) to 'tmp' with format parquet")
                .fails(23, "found [tok='v', len=1] ',', 'from' or 'over' expected");
        assertQuery("copy (select 1) to 'tmp' with format csv")
                .fails(37, "unsupported format, only 'parquet' is supported");
    }

    @Test
    public void testCopyParquetFailsWithMmapErrorCleansTempTable() throws Exception {
        final LongHashSet tempTableColumnFds = new LongHashSet();
        final AtomicBoolean failed = new AtomicBoolean(false);
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                tempTableColumnFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (tempTableColumnFds.contains(fd) && failed.compareAndSet(false, true)) {
                    return -1;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                long fd = super.openRW(name, opts);
                if (Utf8s.containsAscii(name, File.separator + "copy.") && Utf8s.endsWithAscii(name, ".d")) {
                    tempTableColumnFds.add(fd);
                }
                return fd;
            }
        };

        assertMemoryLeak(ff, () -> {
            // BINARY column forces the TEMP_TABLE export path
            execute("CREATE TABLE test_table (x INT, y LONG, z BINARY)");
            execute("INSERT INTO test_table VALUES (1, 100, NULL), (2, 200, NULL)");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (test_table where x > 0) TO 'mmap_fail_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        status
                                        failed
                                        """);

                        ObjHashSet<TableToken> bucket = new ObjHashSet<>();
                        engine.getTableTokens(bucket, false);
                        for (int i = 0, n = bucket.size(); i < n; i++) {
                            TableToken token = bucket.get(i);
                            Assert.assertFalse(
                                    "temp table should have been cleaned up: " + token.getTableName(),
                                    token.getTableName().startsWith("copy.")
                            );
                        }
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetFailsWithNonExistentTable() throws Exception {
        assertQuery("copy test_table to 'blah blah blah' with format parquet")
                .fails(0, "table does not exist [table=test_table]");
    }

    @Test
    public void testCopyParquetFailsWithReadOnlyPath() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");

            final FilesFacade ff = configuration.getFilesFacade();

            // Create a file where a directory is expected to force a failure
            try (Path readOnlyPath = new Path()) {
                readOnlyPath.of(exportRoot).concat("readonly").$();
                ff.touch(readOnlyPath.$()); // now 'readonly' is a file, not a directory
            }

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'readonly/output' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        // This export should fail due to permission issues
                        try {
                            String status;
                            try (
                                    RecordCursorFactory factory = select("SELECT status FROM \"sys.copy_export_log\" LIMIT -1");
                                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                            ) {
                                if (cursor.hasNext()) {
                                    CharSequence value = cursor.getRecord().getStrA(0);
                                    status = value != null ? value.toString() : null;
                                } else {
                                    status = null;
                                }
                            }
                            assertTrue("Export should fail", status != null && (status.contains("failed") || status.contains("error")));
                        } catch (Exception e) {
                            // Expected failure due to permissions or path issues
                            assertTrue(e.getMessage().contains("could not") || e instanceof CairoException);
                        }
                    });

            try {
                testCopyExport(stmt, test);
            } catch (Exception e) {
                // Expected failure due to permissions or path issues
                assertTrue(e.getMessage().contains("could not") || e instanceof CairoException);
            }
        });
    }

    @Test
    public void testCopyParquetFailsWithSpecifyPartitionBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (ts timestamp, x int) timestamp(ts) partition by DAY");
            execute("insert into test_table values ('2023-01-01T10:00:00.000Z', 1), ('2023-01-02T10:00:00.000Z', 2), ('2023-02-01T10:00:00.000Z', 3), ('2023-02-02T10:00:00.000Z', 4)");
            CopyExportRunnable stmt = () -> runAndFetchCopyExportID("copy test_table to 'test_table' with format parquet partition_by MONTH", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files,phase,status,message,errors FROM sys.copy_export_log")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tphase\tstatus\tmessage\terrors\n" +
                                        "\tnull\twait_to_run\tstarted\tqueued\t0\n" +
                                        "\tnull\twait_to_run\tfinished\t\t0\n" +
                                        "\tnull\tpopulating_data_to_temp_table\tstarted\t\t0\n" +
                                        "\tnull\tpopulating_data_to_temp_table\tfinished\t\t0\n" +
                                        "\tnull\tconverting_partitions\tstarted\t\t0\n" +
                                        "\tnull\tconverting_partitions\tfinished\t\t0\n" +
                                        "\tnull\tmove_files\tstarted\t\t0\n" +
                                        "\tnull\tmove_files\tfinished\t\t0\n" +
                                        "\tnull\tdropping_temp_table\tstarted\t\t0\n" +
                                        "\tnull\tdropping_temp_table\tfinished\t\t0\n" +
                                        exportRoot + File.separator + "test_table" + File.separator + "\t2\tsuccess\tfinished\t\t0\n");
                        // Verify count and sample data
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "test_table" + File.separator + "2023-01.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tx
                                        2023-01-01T10:00:00.000000Z\t1
                                        2023-01-02T10:00:00.000000Z\t2
                                        """);
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "test_table" + File.separator + "2023-02.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tx
                                        2023-02-01T10:00:00.000000Z\t3
                                        2023-02-02T10:00:00.000000Z\t4
                                        """);
                        assertQuery("select path, diskSizeHuman from export_files() order by path")
                                .noLeakCheck()
                                .returns("path\tdiskSizeHuman\n" +
                                        "test_table" + File.separator + "2023-01.parquet\t672.0 B\n" +
                                        "test_table" + File.separator + "2023-02.parquet\t672.0 B\n");
                    });
            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetFromParquet() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (ts TIMESTAMP, x int) timestamp(ts) partition by day wal;");
            execute("insert into test_table values ('2020-01-01T00:00:00.000000Z', 0), ('2020-01-02T00:00:00.000000Z', 1)");
            drainWalQueue();

            execute("alter table test_table convert partition to parquet where ts < '2020-01-02T00:00:00.000000Z'");
            drainWalQueue();
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'test_table' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                            .noLeakCheck()
                            .expectSize()
                            .returns("export_path\tnum_exported_files\tstatus\n" +
                                    exportRoot + File.separator + "test_table" + File.separator + "\t2\tfinished\n"));
            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetFromParquet1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (ts TIMESTAMP, x int) timestamp(ts) partition by day wal;");

            drainWalQueue();
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'test_table' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    export_path\tnum_exported_files\tstatus
                                    \t0\tfinished
                                    """));

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetFromParquet2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (ts TIMESTAMP, x int) timestamp(ts) partition by day wal;");
            execute("insert into test_table values ('2020-01-01T00:00:00.000000Z', 0), ('2020-01-02T00:00:00.000000Z', 1)");
            drainWalQueue();
            execute("alter table test_table convert partition to parquet where ts < '2020-01-02T00:00:00.000000Z'");
            drainWalQueue();
            execute("insert into test_table values ('2020-01-01T00:00:01.000000Z', 10)");
            drainWalQueue();

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'test_table' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status, message FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\tmessage\n" +
                                        exportRoot + File.separator + "test_table" + File.separator + "\t2\tfinished\t\n");
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "test_table" + File.separator + "2020-01-01.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tx
                                        2020-01-01T00:00:00.000000Z\t0
                                        2020-01-01T00:00:01.000000Z\t10
                                        """);
                        // The single-pass conversion leaves the table name out of the file schema's root, so
                        // the converted 2020-01-01 is ten bytes - "test_table" - short of a named one.
                        assertQuery("select path, diskSizeHuman from export_files()  order by path")
                                .noLeakCheck()
                                .returns("path\tdiskSizeHuman\n" +
                                        "test_table" + File.separator + "2020-01-01.parquet\t656.0 B\n" +
                                        "test_table" + File.separator + "2020-01-02.parquet\t648.0 B\n");
                    });
            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetIntervalScanOverParquetAndNativePartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT timestamp_sequence('2024-01-01', 60_000_000L), x FROM long_sequence(5760)");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'");
            // A fresh reader has no partition open, so the row group flush during the native day
            // unmaps day 1's _pm before day 3 maps its own _pm, of equal size, at that address.
            engine.releaseAllReaders();
            CopyExportRunnable stmt = () -> runAndFetchCopyExportID(
                    "COPY (SELECT * FROM t WHERE ts BETWEEN '2024-01-01T06:00' AND '2024-01-03T18:00') "
                            + "TO 'interval_scan' WITH FORMAT PARQUET ROW_GROUP_SIZE 1000",
                    sqlExecutionContext
            );
            CopyExportRunnable test = () -> assertEventually(() -> {
                assertQuery("SELECT status FROM \"sys.copy_export_log\" LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("status\nfinished\n");
                assertQuery("SELECT timestamp_floor('d', ts) d, count() c, min(ts) mn, max(ts) mx FROM read_parquet('"
                        + exportRoot + File.separator + "interval_scan.parquet') GROUP BY d ORDER BY d")
                        .noLeakCheck()
                        .timestamp("d")
                        .expectSize()
                        .returns("""
                                d\tc\tmn\tmx
                                2024-01-01T00:00:00.000000Z\t1080\t2024-01-01T06:00:00.000000Z\t2024-01-01T23:59:00.000000Z
                                2024-01-02T00:00:00.000000Z\t1440\t2024-01-02T00:00:00.000000Z\t2024-01-02T23:59:00.000000Z
                                2024-01-03T00:00:00.000000Z\t1081\t2024-01-03T00:00:00.000000Z\t2024-01-03T18:00:00.000000Z
                                """);
            });
            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetLargeTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table large_table (id int, value string)");

            // Insert multiple rows to test larger datasets
            StringBuilder insertQuery = new StringBuilder("insert into large_table values ");
            for (int i = 0; i < 10000; i++) {
                if (i > 0) insertQuery.append(", ");
                insertQuery.append("(").append(i).append(", 'value").append(i).append("')");
            }
            execute(insertQuery.toString());

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy large_table to 'output_large' with format parquet row_group_size 100", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output_large.parquet" + "\t1\tfinished\n");
                        // Verify count and sample data
                        assertQuery("select count(*) from read_parquet('" + exportRoot + File.separator + "output_large.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("count\n10000\n");
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output_large.parquet') where id = 0")
                                .noLeakCheck()
                                .returns("id\tvalue\n0\tvalue0\n");
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output_large.parquet') where id = 999")
                                .noLeakCheck()
                                .returns("id\tvalue\n999\tvalue999\n");
                        assertQuery("select path, diskSizeHuman from export_files()  order by path")
                                .noLeakCheck()
                                .returns("""
                                        path\tdiskSizeHuman
                                        output_large.parquet\t126.2 KiB
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetOnMatView() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "  sym symbol, price double, ts timestamp_ns" +
                            ") timestamp(ts) partition by DAY WAL"
            );
            execute(
                    "insert into base_price(sym, price, ts) values ('gbpusd', 1.320, '2023-09-10T12:01')" +
                            ",('gbpusd', 1.323, '2023-09-10T12:02')" +
                            ",('jpyusd', 103.21, '2023-11-10T12:02')" +
                            ",('jpyusd', 1.321, '2023-11-10T12:03')"
            );
            drainWalQueue();

            execute(
                    "create materialized view price_1h as " +
                            "select sym, last(price) as price, ts from base_price sample by 1h;"
            );

            currentMicros = parseFloorPartialTimestamp("2024-01-01T01:01:01.000000Z");
            drainWalAndMatViewQueues();
            drainPurgeJob();

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy price_1h to 'price_1h' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "price_1h" + File.separator + "\t2\tfinished\n");
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "price_1h" + File.separator + "2023-09.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        sym\tprice\tts
                                        gbpusd\t1.323\t2023-09-10T12:00:00.000000000Z
                                        """);
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "price_1h" + File.separator + "2023-11.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        sym\tprice\tts
                                        jpyusd\t1.321\t2023-11-10T12:00:00.000000000Z
                                        """);
                        assertQuery("select path, diskSizeHuman from export_files()  order by path")
                                .noLeakCheck()
                                .returns("path\tdiskSizeHuman\n" +
                                        "price_1h" + File.separator + "2023-09.parquet\t1022.0 B\n" +
                                        "price_1h" + File.separator + "2023-11.parquet\t1.0 KiB\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetOnMatViewWithRowExpiry() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('AAA', 1.0, '2024-01-05T00:00:00.000000Z'),
                    ('BBB', 5.0, '2024-01-05T01:00:00.000000Z'),
                    ('CCC', 0.5, '2024-01-05T02:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();

            // The policy hides the two expired rows from every read of the view.
            assertQuery("SELECT sym, v FROM mv")
                    .noLeakCheck()
                    .returns("""
                            sym\tv
                            BBB\t5.0
                            """);

            // The bare-table spelling of COPY must export the same rows the view returns.
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy mv to 'mv_expiry' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("status\nfinished\n");
                        assertQuery("select sym, v from read_parquet('" + exportRoot + File.separator + "mv_expiry.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        sym\tv
                                        BBB\t5.0
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetOnMatViewWithRowExpiryHyphenatedName() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_hyphen (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base_hyphen VALUES
                    ('AAA', 1.0, '2024-01-05T00:00:00.000000Z'),
                    ('BBB', 5.0, '2024-01-05T01:00:00.000000Z'),
                    ('CCC', 0.5, '2024-01-05T02:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW \"orders-daily\" AS (SELECT * FROM base_hyphen) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();

            // The hyphen makes this name an expression when it reaches the compiler unquoted, so the
            // policy route has to serialize it as one identifier.
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy \"orders-daily\" to 'orders_daily' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("status\nfinished\n");
                        assertQuery("select sym, v from read_parquet('" + exportRoot + File.separator + "orders_daily.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        sym\tv
                                        BBB\t5.0
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetOnMatViewWithRowExpiryNameCollision() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_collision (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base_collision VALUES
                    ('AAA', 1.0, '2024-01-05T00:00:00.000000Z'),
                    ('BBB', 5.0, '2024-01-05T01:00:00.000000Z'),
                    ('CCC', 0.5, '2024-01-05T02:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW \"my view\" AS (SELECT * FROM base_collision) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();

            // A table named after the first word of the view. Unquoted, "my view" is a valid query that
            // reads this table under the alias "view", so a lost pair of quotes exports the wrong rows
            // and still reports success.
            execute("CREATE TABLE my (decoy SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO my VALUES ('DECOY', '2024-01-05T00:00:00.000000Z')");
            drainWalQueue();

            // COPY takes the source in three quoting forms and hands the factory the same semantic name
            // for each, so every spelling must reach the view.
            assertMyViewExportKeepsIdentity("'my view'", "my_view_single");
            assertMyViewExportKeepsIdentity("\"my view\"", "my_view_double");
            assertMyViewExportKeepsIdentity("`my view`", "my_view_backtick");
        });
    }

    @Test
    public void testCopyParquetRepartitionKeepsQuotedTableName() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"repart table\" (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO "repart table" VALUES
                    ('2023-01-01T10:00:00.000000Z', 1),
                    ('2023-02-01T10:00:00.000000Z', 2)
                    """);

            // Re-partitioning routes through the compiler as well, so it shares the serialization site.
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy 'repart table' to 'repart_out' with format parquet partition_by MONTH", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("status\nfinished\n");
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "repart_out" + File.separator + "2023-01.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tx
                                        2023-01-01T10:00:00.000000Z\t1
                                        """);
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "repart_out" + File.separator + "2023-02.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tx
                                        2023-02-01T10:00:00.000000Z\t2
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetReusedFactoryOnMatViewWithRowExpiry() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_reuse (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base_reuse VALUES
                    ('AAA', 1.0, '2024-01-05T00:00:00.000000Z'),
                    ('BBB', 5.0, '2024-01-05T01:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW \"reuse view\" AS (SELECT * FROM base_reuse) EXPIRE ROWS WHEN v < 2.0");
            drainWalAndMatViewQueues();

            // One factory, two executions: the second one must resolve the view again rather than the
            // staging table the first one generated.
            CopyExportRunnable stmt = () -> {
                try (RecordCursorFactory factory = select("copy 'reuse view' to 'reuse_out' with format parquet")) {
                    fetchCopyExportID(factory);
                    awaitExportsDrained();
                    fetchCopyExportID(factory);
                }
            };

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT status FROM \"sys.copy_export_log\" WHERE status = 'finished' AND phase = 'success'")
                                .noLeakCheck()
                                .returns("""
                                        status
                                        finished
                                        finished
                                        """);
                        assertQuery("select sym, v from read_parquet('" + exportRoot + File.separator + "reuse_out.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        sym\tv
                                        BBB\t5.0
                                        """);
                    });

            testCopyExport(stmt, test, true, 2);
        });
    }

    @Test
    public void testCopyParquetReusedFactoryOnQuerySource() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_reuse_query (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base_reuse_query VALUES
                    ('AAA', 1.0, '2024-01-05T00:00:00.000000Z'),
                    ('BBB', 5.0, '2024-01-05T01:00:00.000000Z')
                    """);
            drainWalQueue();

            // The query source carries the same hazard: the staging name must not take the place of the
            // COPY source between executions.
            CopyExportRunnable stmt = () -> {
                try (RecordCursorFactory factory = select("copy (select sym, v from base_reuse_query where v > 2.0) to 'reuse_query_out' with format parquet")) {
                    fetchCopyExportID(factory);
                    awaitExportsDrained();
                    fetchCopyExportID(factory);
                }
            };

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT status FROM \"sys.copy_export_log\" WHERE status = 'finished' AND phase = 'success'")
                                .noLeakCheck()
                                .returns("""
                                        status
                                        finished
                                        finished
                                        """);
                        assertQuery("select sym, v from read_parquet('" + exportRoot + File.separator + "reuse_query_out.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        sym\tv
                                        BBB\t5.0
                                        """);
                    });

            testCopyExport(stmt, test, true, 2);
        });
    }

    @Test
    public void testCopyParquetSyntaxErrorInvalidCompressionLevel() throws Exception {
        assertQuery("copy test_table to 'output' with format parquet compression_level 'invalid'")
                .fails(66, "found [tok=''invalid'', len=9] bad integer");
    }

    @Test
    public void testCopyParquetSyntaxErrorInvalidDataPageSize() throws Exception {
        assertQuery("copy test_table to 'output' with format parquet data_page_size 'invalid'")
                .fails(63, "found [tok=''invalid'', len=9] bad integer");
    }

    @Test
    public void testCopyParquetSyntaxErrorInvalidFormat() throws Exception {
        assertQuery("copy test_table to 'output' with format invalid")
                .fails(40, "unsupported format, only 'parquet' is supported");
    }

    @Test
    public void testCopyParquetSyntaxErrorInvalidOptionName() throws Exception {
        assertQuery("copy test_table to 'output' with format parquet invalid_option 'value'")
                .fails(48, "unrecognised option [option=invalid_option]");
    }

    @Test
    public void testCopyParquetSyntaxErrorInvalidParquetVersion() throws Exception {
        assertQuery("copy test_table to 'output' with format parquet parquet_version 'invalid'")
                .fails(64, "found [tok=''invalid'', len=9] bad integer");
    }

    @Test
    public void testCopyParquetSyntaxErrorInvalidRowGroupSize() throws Exception {
        assertQuery("copy test_table to 'output' with format parquet row_group_size 'invalid'")
                .fails(63, "found [tok=''invalid'', len=9] bad integer");
    }

    @Test
    public void testCopyParquetSyntaxErrorInvalidStatisticsValue() throws Exception {
        assertQuery("copy test_table to 'output' with format parquet statistics_enabled 'invalid'")
                .fails(67, "unexpected token ['invalid']");
    }

    @Test
    public void testCopyParquetSyntaxErrorMissingFormat() throws Exception {
        assertQuery("copy test_table to 'output' with parquet")
                .fails(33, "unrecognised option [option=parquet]");
    }

    @Test
    public void testCopyParquetSyntaxErrorMissingOptionValue() throws Exception {
        assertQuery("copy test_table to 'output' with format parquet compression_codec unknown")
                .fails(66, "invalid compression codec[unknown], expected one of: uncompressed, snappy, gzip, brotli, zstd, lz4_raw");
    }

    @Test
    public void testCopyParquetWithAllDataTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table all_types (" +
                    "bool_col boolean, " +
                    "byte_col byte, " +
                    "short_col short, " +
                    "int_col int, " +
                    "long_col long, " +
                    "float_col float, " +
                    "double_col double, " +
                    "string_col string, " +
                    "symbol_col symbol, " +
                    "t_ns timestamp_ns, " +
                    "d_array DOUBLE[], " +
                    "ts timestamp" +
                    ") timestamp(ts)");

            execute("insert into all_types values (" +
                    "true, 1, 100, 1000, 10000L, 1.5f, 2.5, 'test', 'sym1', '2023-01-01T10:00:00.123456789Z', ARRAY[1.0, 2, 3],'2023-01-01T10:00:00.000Z'" +
                    ")");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy all_types to 'output_all_types' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output_all_types.parquet" + "\t1\tfinished\n");
                        // Verify all data types are preserved correctly
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output_all_types" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        bool_col\tbyte_col\tshort_col\tint_col\tlong_col\tfloat_col\tdouble_col\tstring_col\tsymbol_col\tt_ns\td_array\tts
                                        true\t1\t100\t1000\t10000\t1.5\t2.5\ttest\tsym1\t2023-01-01T10:00:00.123456789Z\t[1.0,2.0,3.0]\t2023-01-01T10:00:00.000000Z
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetWithAsyncMonitoringAllDataTypes() throws Exception {
        CopyExportRunnable statement = () -> {
            execute("create table comprehensive_types (" +
                    "bool_col boolean, " +
                    "byte_col byte, " +
                    "short_col short, " +
                    "int_col int, " +
                    "long_col long, " +
                    "float_col float, " +
                    "double_col double, " +
                    "string_col string, " +
                    "symbol_col symbol, " +
                    "ts timestamp" +
                    ") timestamp(ts)");

            execute("insert into comprehensive_types values (" +
                    "true, 42, 1000, 100000, 1000000L, 3.14f, 2.718, 'hello world', 'symbol1', '2023-06-15T14:30:00.000Z'" +
                    ")");

            runAndFetchCopyExportID("copy comprehensive_types to 'async_types' with format parquet " +
                    "parquet_version 2 data_page_size 2048", sqlExecutionContext);
        };

        CopyExportRunnable test = () -> {
            assertTrue(exportFileExists("async_types"));

            String query = "select status from \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\" limit -1";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("status\nfinished\n");

            assertQuery("select * from read_parquet('" + exportRoot + File.separator + "async_types" + ".parquet')")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            bool_col\tbyte_col\tshort_col\tint_col\tlong_col\tfloat_col\tdouble_col\tstring_col\tsymbol_col\tts
                            true\t42\t1000\t100000\t1000000\t3.14\t2.718\thello world\tsymbol1\t2023-06-15T14:30:00.000000Z
                            """);
        };

        testCopyExport(statement, test);
    }

    @Test
    public void testCopyParquetWithAsyncMonitoringLargeDataset() throws Exception {
        CopyExportRunnable statement = () -> {
            execute("create table large_dataset (id int, data string)");

            StringBuilder insertQuery = new StringBuilder("insert into large_dataset values ");
            for (int i = 0; i < 500; i++) {
                if (i > 0) insertQuery.append(", ");
                insertQuery.append("(").append(i).append(", 'data").append(i).append("')");
            }
            execute(insertQuery.toString());

            runAndFetchCopyExportID("copy large_dataset to 'async_large' with format parquet " +
                    "row_group_size 100 compression_codec snappy", sqlExecutionContext);
        };

        CopyExportRunnable test = () -> {
            assertTrue(exportFileExists("async_large"));

            String query = "select status from " + configuration.getSystemTableNamePrefix() + "copy_export_log limit -1";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("status\nfinished\n");

            assertQuery("select count(*) from read_parquet('" + exportRoot + File.separator + "async_large" + ".parquet')")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n500\n");
            assertQuery("select * from read_parquet('" + exportRoot + File.separator + "async_large" + ".parquet') where id = 0")
                    .noLeakCheck()
                    .returns("id\tdata\n0\tdata0\n");
            assertQuery("select * from read_parquet('" + exportRoot + File.separator + "async_large" + ".parquet') where id = 499")
                    .noLeakCheck()
                    .returns("id\tdata\n499\tdata499\n");
        };

        testCopyExport(statement, test);
    }

    // Additional tests using async export monitoring pattern
    @Test
    public void testCopyParquetWithAsyncMonitoringMultipleOptions() throws Exception {
        CopyExportRunnable statement = () -> {
            execute("create table test_table (id int, name string, value double)");
            execute("insert into test_table values (1, 'alpha', 1.1), (2, 'beta', 2.2), (3, 'gamma', 3.3)");

            runAndFetchCopyExportID("copy test_table to 'async_output1' with format parquet " +
                    "compression_codec gzip row_group_size 2000 statistics_enabled true", sqlExecutionContext);
        };

        CopyExportRunnable test = () -> {
            assertTrue(exportFileExists("async_output1"));

            String query = "select status from \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\" limit -1";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("status\nfinished\n");

            assertQuery("select * from read_parquet('" + exportRoot + File.separator + "async_output1" + ".parquet') order by id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tname\tvalue
                            1\talpha\t1.1
                            2\tbeta\t2.2
                            3\tgamma\t3.3
                            """);
        };

        testCopyExport(statement, test);
    }

    @Test
    public void testCopyParquetWithComplexQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table orders (id int, customer_id int, amount double, order_date timestamp) timestamp(order_date)");
            execute("create table customers (id int, name string, country string)");

            execute("insert into customers values (1, 'John', 'USA'), (2, 'Jane', 'UK')");
            execute("insert into orders values (1, 1, 100.50, '2023-01-01T10:00:00.000Z'), (2, 2, 200.75, '2023-01-02T11:00:00.000Z')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy (" +
                            "select o.id, c.name, o.amount, o.order_date " +
                            "from orders o " +
                            "join customers c on o.customer_id = c.id " +
                            "where o.amount > 100" +
                            ") to 'output_complex' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output_complex.parquet" + "\t1\tfinished\n");
                        // Verify complex query results
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output_complex" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("order_date")
                                .returns("""
                                        id\tname\tamount\torder_date
                                        1\tJohn\t100.5\t2023-01-01T10:00:00.000000Z
                                        2\tJane\t200.75\t2023-01-02T11:00:00.000000Z
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetWithNullValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string, z double)");
            execute("insert into test_table values (1, 'hello', 1.5), (null, null, null), (3, 'world', 3.5)");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'output_nulls' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output_nulls.parquet" + "\t1\tfinished\n");
                        // Verify null values are handled correctly
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output_nulls" + ".parquet') order by x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\ty\tz
                                        null\t\tnull
                                        1\thello\t1.5
                                        3\tworld\t3.5
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetWithSpecialCharacters() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'hello\\nworld'), (2, 'tab\\there')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'output_special' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output_special.parquet" + "\t1\tfinished\n");
                        // Verify special characters are preserved
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output_special" + ".parquet') order by x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\ty
                                        1\thello\\nworld
                                        2\ttab\\there
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyParquetWithTableSpecialCharacters() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table❤️ (x int, y string)");
            execute("insert into test_table❤️ values (1, 'hello\\nworld11'), (2, 'tab\\there')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy `test_table❤️` to '❤️🍺' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "❤️🍺.parquet" + "\t1\tfinished\n");
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "❤️🍺" + ".parquet') order by x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\ty
                                        1\thello\\nworld11
                                        2\ttab\\there
                                        """);
                        assertQuery("select path, diskSizeHuman from export_files()  order by path")
                                .noLeakCheck()
                                .returns("""
                                        path\tdiskSizeHuman
                                        ❤️🍺.parquet\t697.0 B
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryCursorBackedPreservesDictionaryEncodingAcrossPartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE dict_copy_cursor_src (
                        metric INT PARQUET(RLE_DICTIONARY),
                        total LONG PARQUET(RLE_DICTIONARY),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO dict_copy_cursor_src VALUES
                        (10, 1000, '2020-01-01T00:00:00.000000Z'),
                        (20, 2000, '2020-01-01T01:00:00.000000Z'),
                        (NULL, NULL, '2020-01-01T02:00:00.000000Z'),
                        (10, 1000, '2020-01-02T00:00:00.000000Z'),
                        (30, 3000, '2020-01-02T01:00:00.000000Z'),
                        (NULL, NULL, '2020-01-02T02:00:00.000000Z'),
                        (20, 2000, '2020-01-03T00:00:00.000000Z'),
                        (40, 4000, '2020-01-03T01:00:00.000000Z'),
                        (NULL, NULL, '2020-01-03T02:00:00.000000Z')
                    """);

            final String parquetPath = exportRoot + File.separator + "dict_copy_cursor_output.parquet";
            final String query = """
                    SELECT metric, total, ts, metric + 1 AS computed_metric
                    FROM dict_copy_cursor_src
                    CROSS JOIN long_sequence(1)
                    """;

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (" + query + ") TO 'dict_copy_cursor_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        parquetPath + "\t1\tfinished\n");
                        assertParquetMatchesQuery(query, parquetPath);
                        ParquetTestUtils.assertColumnsUseDictionaryEncoding(
                                parquetPath,
                                configuration.getFilesFacade(),
                                0,
                                1
                        );
                        ParquetTestUtils.assertColumnsDoNotUseDictionaryEncoding(
                                parquetPath,
                                configuration.getFilesFacade(),
                                3
                        );
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryDirectPageFramePreservesDictionaryEncodingAcrossPartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE dict_copy_src (
                        metric INT PARQUET(RLE_DICTIONARY),
                        total LONG PARQUET(RLE_DICTIONARY),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO dict_copy_src VALUES
                        (10, 1000, '2020-01-01T00:00:00.000000Z'),
                        (20, 2000, '2020-01-01T01:00:00.000000Z'),
                        (NULL, NULL, '2020-01-01T02:00:00.000000Z'),
                        (10, 1000, '2020-01-02T00:00:00.000000Z'),
                        (30, 3000, '2020-01-02T01:00:00.000000Z'),
                        (NULL, NULL, '2020-01-02T02:00:00.000000Z'),
                        (20, 2000, '2020-01-03T00:00:00.000000Z'),
                        (40, 4000, '2020-01-03T01:00:00.000000Z'),
                        (NULL, NULL, '2020-01-03T02:00:00.000000Z')
                    """);

            final String parquetPath = exportRoot + File.separator + "dict_copy_output.parquet";
            final String query = "SELECT metric, total, ts FROM dict_copy_src";

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (" + query + ") TO 'dict_copy_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        parquetPath + "\t1\tfinished\n");
                        assertParquetMatchesQuery(query, parquetPath);
                        ParquetTestUtils.assertColumnsUseDictionaryEncoding(
                                parquetPath,
                                configuration.getFilesFacade(),
                                0,
                                1
                        );
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryJoinPreservesDictionaryEncoding() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE dict_join_master (
                        id LONG,
                        metric INT PARQUET(RLE_DICTIONARY),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE dict_join_slave (
                        id LONG,
                        total LONG PARQUET(RLE_DICTIONARY),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO dict_join_master VALUES
                        (1, 10, '2020-01-01T00:00:00.000000Z'),
                        (1, 10, '2020-01-01T01:00:00.000000Z'),
                        (2, 20, '2020-01-02T00:00:00.000000Z'),
                        (2, 20, '2020-01-02T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO dict_join_slave VALUES
                        (1, 1000, '2020-01-01T00:00:00.000000Z'),
                        (1, 1000, '2020-01-01T01:00:00.000000Z'),
                        (2, 2000, '2020-01-02T00:00:00.000000Z'),
                        (2, 2000, '2020-01-02T01:00:00.000000Z')
                    """);

            final String query = """
                    SELECT *
                    FROM dict_join_master
                    ASOF JOIN dict_join_slave ON id
                    """;

            // Sanity-check that the test exercises the non-VRCF CURSOR_BASED path:
            // SelectedRecordCursorFactory(AsOfJoin*) is not a VirtualRecordCursorFactory.
            try (RecordCursorFactory f = select(query)) {
                RecordCursorFactory unwrapped = ParquetExportMode.unwrapFactory(f);
                Assert.assertFalse(
                        "expected non-VRCF factory; got " + unwrapped.getClass().getName(),
                        unwrapped instanceof VirtualRecordCursorFactory
                );
                Assert.assertFalse(
                        "expected CURSOR_BASED dispatch (no page-frame cursor support)",
                        f.supportsPageFrameCursor()
                );
            }

            final String parquetPath = exportRoot + File.separator + "dict_join_output.parquet";

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (" + query + ") TO 'dict_join_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        parquetPath + "\t1\tfinished\n");
                        assertParquetMatchesQuery(query, parquetPath);
                        // Output column order: id, metric, ts, id1, total, ts1.
                        // metric is column 1 and total is column 4.
                        ParquetTestUtils.assertColumnsUseDictionaryEncoding(
                                parquetPath,
                                configuration.getFilesFacade(),
                                1,
                                4
                        );
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryMemoizedColumnPreservesDictionaryEncoding() throws Exception {
        // SqlCodeGenerator wraps a ColumnFunction in a *FunctionMemoizer when its projection
        // alias is referenced more than once. The hybrid materializer must still discover
        // the per-column parquet encoding override through the memoizer wrapper.
        assertMemoryLeak(() -> {
            allowFunctionMemoization();
            execute("""
                    CREATE TABLE dict_memo_src (
                        metric INT PARQUET(RLE_DICTIONARY),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO dict_memo_src VALUES
                        (10, '2020-01-01T00:00:00.000000Z'),
                        (20, '2020-01-01T01:00:00.000000Z'),
                        (10, '2020-01-02T00:00:00.000000Z')
                    """);

            // `metric` is referenced in two additional projections; the alias's ref count
            // forces SqlCodeGenerator to wrap the ColumnFunction in an IntFunctionMemoizer.
            final String query = """
                    SELECT metric, metric + 1 AS metric_plus, metric - 1 AS metric_minus, ts
                    FROM dict_memo_src
                    """;
            final String parquetPath = exportRoot + File.separator + "dict_memo_output.parquet";

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (" + query + ") TO 'dict_memo_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        parquetPath + "\t1\tfinished\n");
                        // Source col 0 (metric) must still be dict-encoded despite the memoizer wrap.
                        ParquetTestUtils.assertColumnsUseDictionaryEncoding(
                                parquetPath, configuration.getFilesFacade(), 0
                        );
                        // Computed cols 1, 2 are expressions; they must not inherit the override.
                        ParquetTestUtils.assertColumnsDoNotUseDictionaryEncoding(
                                parquetPath, configuration.getFilesFacade(), 1, 2
                        );
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryNestedProjectionPreservesDictionaryEncoding() throws Exception {
        // Nested virtual projections: the outer factory's base is another VRCF, not the
        // underlying reader. The per-column parquet encoding must ride through both levels
        // of generateSelectVirtualWithSubQuery.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE dict_nested_src (
                        metric INT PARQUET(RLE_DICTIONARY),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO dict_nested_src VALUES
                        (10, '2020-01-01T00:00:00.000000Z'),
                        (20, '2020-01-01T01:00:00.000000Z'),
                        (10, '2020-01-02T00:00:00.000000Z')
                    """);

            // Both the inner and outer SELECTs add a computed column to ensure each level
            // generates its own VirtualRecordCursorFactory, exercising the nested path.
            final String query = """
                    SELECT metric, inner_expr + 1 AS outer_expr, ts
                    FROM (
                        SELECT metric, metric * 2 AS inner_expr, ts
                        FROM dict_nested_src
                    )
                    """;
            final String parquetPath = exportRoot + File.separator + "dict_nested_output.parquet";

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (" + query + ") TO 'dict_nested_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        parquetPath + "\t1\tfinished\n");
                        // Col 0 (metric) is a pass-through through both nested VRCFs and
                        // must retain its RLE_DICTIONARY override.
                        ParquetTestUtils.assertColumnsUseDictionaryEncoding(
                                parquetPath, configuration.getFilesFacade(), 0
                        );
                        // Col 1 (outer_expr) is a computed expression; must not inherit.
                        ParquetTestUtils.assertColumnsDoNotUseDictionaryEncoding(
                                parquetPath, configuration.getFilesFacade(), 1
                        );
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQuerySymbolWithDictionaryEncodingDropsOverride() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE dict_sym_src (
                        label SYMBOL PARQUET(RLE_DICTIONARY),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO dict_sym_src VALUES
                        ('A', '2020-01-01T00:00:00.000000Z'),
                        ('B', '2020-01-01T01:00:00.000000Z'),
                        ('A', '2020-01-02T00:00:00.000000Z')
                    """);

            // Force CURSOR_BASED mode via CROSS JOIN (base no longer supports
            // page frame cursor). In the cursor path, SYMBOL is materialised
            // as STRING, so the RLE_DICTIONARY override must NOT survive.
            final String query = """
                    SELECT label, ts, label || '!' AS computed_label
                    FROM dict_sym_src
                    CROSS JOIN long_sequence(1)
                    """;
            final String parquetPath = exportRoot + File.separator + "dict_sym_output.parquet";

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (" + query + ") TO 'dict_sym_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        parquetPath + "\t1\tfinished\n");
                        assertParquetMatchesQuery(query, parquetPath);

                        // Col 0 (label, SYMBOL->STRING) is type-changed; col 2 (computed_label)
                        // is a computed expression. Neither should inherit the RLE_DICTIONARY
                        // override of the source symbol column.
                        ParquetTestUtils.assertColumnsDoNotUseDictionaryEncoding(
                                parquetPath, configuration.getFilesFacade(), 0, 2
                        );
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryToParquet() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table source_table (id int, value double, name string)");
            execute("insert into source_table values (1, 1.5, 'a'), (2, 2.5, 'b'), (3, 3.5, 'c')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy (select id, value from source_table where id > 1) to 'output3' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(
                            () -> {
                                assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                        .noLeakCheck()
                                        .expectSize()
                                        .returns("export_path\tnum_exported_files\tstatus\n" +
                                                exportRoot + File.separator + "output3.parquet" + "\t1\tfinished\n");
                                // Verify only filtered data was exported
                                assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output3" + ".parquet') order by id")
                                        .noLeakCheck()
                                        .expectSize()
                                        .returns("""
                                                id\tvalue
                                                2\t2.5
                                                3\t3.5
                                                """);
                            }
                    );

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryVarcharSliceRoundtrip() throws Exception {
        // VARCHAR_SLICE is a transient type produced by read_parquet(). This test
        // verifies that VARCHAR_SLICE columns can flow through the parquet write path
        // (HybridColumnMaterializer) without errors.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE vc_src (
                        id INT,
                        vc VARCHAR
                    )""");
            execute("""
                    INSERT INTO vc_src VALUES
                        (1, 'hello'),
                        (2, ''),
                        (3, NULL),
                        (4, 'café ☕'),
                        (5, 'world')""");

            // Encode the table to a parquet file so read_parquet() produces VARCHAR_SLICE columns.
            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("vc_src")
            ) {
                Files.mkdirs(path.of(exportRoot).slash(), configuration.getMkDirMode());
                path.of(exportRoot).concat("vc_input.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
            }

            // Round-trip: read_parquet() → VARCHAR_SLICE → COPY TO parquet
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT * FROM read_parquet('" + exportRoot + File.separator + "vc_input.parquet')) TO 'vc_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "vc_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "vc_output.parquet') ORDER BY id")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        id\tvc
                                        1\thello
                                        2\t
                                        3\t
                                        4\tcafé ☕
                                        5\tworld
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithArithmeticExpression() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x LONG, y DOUBLE, name STRING)");
            execute("INSERT INTO t1 VALUES (10, 1.5, 'a'), (20, 2.5, 'b'), (30, 3.5, 'c')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT x + 1 AS x_plus, y * 2 AS y_doubled, name FROM t1) TO 'arith_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "arith_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "arith_output.parquet') ORDER BY x_plus")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x_plus\ty_doubled\tname
                                        11\t3.0\ta
                                        21\t5.0\tb
                                        31\t7.0\tc
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ts_table (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ts_table VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-02T00:00:00.000000Z'),
                    (3, '2024-01-03T00:00:00.000000Z')
                    """);

            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_704_153_600_000_000L); // 2024-01-02T00:00:00Z

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT * FROM ts_table WHERE ts <= $1) TO 'bind_output' WITH FORMAT parquet PARTITION_BY DAY",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "bind_output" + File.separator + "\t2\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "bind_output" + File.separator + "2024-01-01.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        x\tts
                                        1\t2024-01-01T00:00:00.000000Z
                                        """);
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "bind_output" + File.separator + "2024-01-02.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        x\tts
                                        2\t2024-01-02T00:00:00.000000Z
                                        """);
                        Assert.assertFalse("excluded partition should not exist",
                                exportFileExists("bind_output" + File.separator + "2024-01-03"));
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithBindVariableStreaming() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ts_table2 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ts_table2 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-02T00:00:00.000000Z'),
                    (3, '2024-01-03T00:00:00.000000Z')
                    """);

            bindVariableService.clear();
            bindVariableService.setInt(0, 2);

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT * FROM ts_table2 WHERE x <= $1) TO 'bind_streaming' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "bind_streaming.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "bind_streaming.parquet') ORDER BY x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\tts
                                        1\t2024-01-01T00:00:00.000000Z
                                        2\t2024-01-02T00:00:00.000000Z
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithCastExpression() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x LONG, y DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO t1 VALUES
                    (100, 1.5, '2024-01-01T00:00:00.000000Z'),
                    (200, 2.5, '2024-01-02T00:00:00.000000Z'),
                    (300, 3.5, '2024-01-03T00:00:00.000000Z')
                    """);

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT x::INT AS x_int, y::FLOAT AS y_float, ts FROM t1) TO 'cast_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "cast_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "cast_output.parquet') ORDER BY x_int")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x_int\ty_float\tts
                                        100\t1.5\t2024-01-01T00:00:00.000000Z
                                        200\t2.5\t2024-01-02T00:00:00.000000Z
                                        300\t3.5\t2024-01-03T00:00:00.000000Z
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithComputedAndPassthroughColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x INT, y LONG, name STRING, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 100, 'alpha', '2024-01-01T00:00:00.000000Z'),
                    (2, 200, 'beta', '2024-01-02T00:00:00.000000Z'),
                    (3, 300, 'gamma', '2024-01-03T00:00:00.000000Z')
                    """);

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT x, x + y AS combined, name, ts FROM t1) TO 'mixed_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "mixed_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "mixed_output.parquet') ORDER BY x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\tcombined\tname\tts
                                        1\t101\talpha\t2024-01-01T00:00:00.000000Z
                                        2\t202\tbeta\t2024-01-02T00:00:00.000000Z
                                        3\t303\tgamma\t2024-01-03T00:00:00.000000Z
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithComputedColumnsDescending() throws Exception {
        // Descending order + VirtualRecordCursorFactory with computed columns.
        // The COPY path uses ascending page frame order for the hybrid path,
        // so the result is in ascending order. This test verifies data correctness
        // with small row_group_size forcing multiple row group flushes.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE desc_comp AS (
                        SELECT x, x * 2.0 AS dbl_col,
                        timestamp_sequence('2024-01-01', 1_000_000L) AS ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT x + 1 AS cx, dbl_col, ts FROM desc_comp) TO 'desc_comp_output' WITH FORMAT parquet row_group_size 20",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "desc_comp_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT count(*) FROM read_parquet('" + exportRoot + File.separator + "desc_comp_output.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("count\n100\n");
                        // Verify computed column values at boundaries
                        assertQuery("SELECT cx, dbl_col FROM read_parquet('" + exportRoot + File.separator + "desc_comp_output.parquet') WHERE cx = 2")
                                .noLeakCheck()
                                .returns("""
                                        cx\tdbl_col
                                        2\t2.0
                                        """);
                        assertQuery("SELECT cx, dbl_col FROM read_parquet('" + exportRoot + File.separator + "desc_comp_output.parquet') WHERE cx = 101")
                                .noLeakCheck()
                                .returns("""
                                        cx\tdbl_col
                                        101\t200.0
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithComputedColumnsMultipleRowGroups() throws Exception {
        // PAGE_FRAME_BACKED: computed columns + small row_group_size forces
        // multiple row group flushes and exercises buffer pinning.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pfb_rg AS (
                        SELECT x, x * 2.0 AS dbl_col,
                        timestamp_sequence('2024-01-01', 100_000L) AS ts
                        FROM long_sequence(5000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");

            // x::STRING produces a computed var-size STRING column, exercising buffer pinning
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT x + 1 AS computed_x, x::STRING AS str_x, dbl_col, ts FROM pfb_rg) TO 'pfb_rg_output' WITH FORMAT parquet row_group_size 100",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "pfb_rg_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT count(*) FROM read_parquet('" + exportRoot + File.separator + "pfb_rg_output.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("count\n5000\n");
                        // Verify computed column values including the STRING column
                        assertQuery("SELECT computed_x, str_x, dbl_col FROM read_parquet('" + exportRoot + File.separator + "pfb_rg_output.parquet') WHERE computed_x = 2")
                                .noLeakCheck()
                                .returns("""
                                        computed_x\tstr_x\tdbl_col
                                        2\t1\t2.0
                                        """);
                        assertQuery("SELECT computed_x, str_x, dbl_col FROM read_parquet('" + exportRoot + File.separator + "pfb_rg_output.parquet') WHERE computed_x = 5001")
                                .noLeakCheck()
                                .returns("""
                                        computed_x\tstr_x\tdbl_col
                                        5001\t5000\t10000.0
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithComputedNullValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x INT, y DOUBLE, name STRING)");
            execute("INSERT INTO t1 VALUES (1, 1.5, 'a'), (NULL, NULL, NULL), (3, 3.5, 'c')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT x::LONG AS x_long, y::FLOAT AS y_float, name FROM t1) TO 'null_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "null_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "null_output.parquet') ORDER BY x_long")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x_long\ty_float\tname
                                        null\tnull\t
                                        1\t1.5\ta
                                        3\t3.5\tc
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithComputedNullValuesMultipleRowGroups() throws Exception {
        // PAGE_FRAME_BACKED: NULL values in computed columns spanning multiple row group
        // boundaries exercise buffer pinning with NULL sentinel values across flushes.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE null_rg AS (
                        SELECT
                            CASE WHEN x % 3 = 0 THEN NULL::INT ELSE x::INT END AS val,
                            CASE WHEN x % 5 = 0 THEN NULL ELSE rnd_str(3, 8, 0) END AS name,
                            timestamp_sequence('2024-01-01', 100_000L) AS ts
                        FROM long_sequence(1000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT val::LONG AS val_long, name, ts FROM null_rg) TO 'null_rg_output' WITH FORMAT parquet row_group_size 50",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "null_rg_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT count(*) FROM read_parquet('" + exportRoot + File.separator + "null_rg_output.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("count\n1000\n");
                        // Verify NULL count matches original
                        assertQuery("SELECT count(*) AS null_count FROM read_parquet('" + exportRoot + File.separator + "null_rg_output.parquet') WHERE val_long IS NULL")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("null_count\n333\n");
                        // Verify non-NULL values preserved correctly
                        assertQuery("SELECT val_long FROM read_parquet('" + exportRoot + File.separator + "null_rg_output.parquet') WHERE val_long IS NOT NULL ORDER BY val_long LIMIT 2")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        val_long
                                        1
                                        2
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithComputedSymbolColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x INT, name STRING)");
            execute("INSERT INTO t1 VALUES (1, 'hello'), (2, 'world'), (3, 'test')");

            // Cast STRING to SYMBOL - this creates a computed SYMBOL column
            // which should be exported as STRING in Parquet
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT x, name::SYMBOL AS sym_name FROM t1) TO 'comp_sym_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "comp_sym_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "comp_sym_output.parquet') ORDER BY x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\tsym_name
                                        1\thello
                                        2\tworld
                                        3\ttest
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithCursorBasedMultipleRowGroups() throws Exception {
        // CURSOR_BASED: CROSS JOIN produces a non-page-frame factory.
        // Small row_group_size forces multiple batches and exercises buffer pinning.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cb_t1 AS (SELECT x AS a FROM long_sequence(10))");
            execute("""
                    CREATE TABLE cb_t2 AS (
                        SELECT x AS b,
                        rnd_str(5, 10, 0) AS s,
                        rnd_varchar(5, 10, 0) AS vc,
                        rnd_double_array(1, 5) AS arr
                        FROM long_sequence(500)
                    )""");

            // All columns materialized through buffers in cursor mode:
            // STRING (s), VARCHAR (vc), and ARRAY (arr) exercise var-size buffer pinning
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT cb_t1.a + cb_t2.b AS sum_ab, cb_t2.s, cb_t2.vc, cb_t2.arr FROM cb_t1 CROSS JOIN cb_t2) TO 'cb_rg_output' WITH FORMAT parquet row_group_size 100",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "cb_rg_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT count(*) FROM read_parquet('" + exportRoot + File.separator + "cb_rg_output.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("count\n5000\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithCursorBasedNullsMultipleRowGroups() throws Exception {
        // CURSOR_BASED: NULL values across multiple row group boundaries in a
        // non-page-frame factory (CROSS JOIN). Exercises cursor-based buffer
        // pinning with NULL sentinels for both fixed-size and var-size columns.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE cb_null_t1 AS (
                        SELECT
                            CASE WHEN x % 4 = 0 THEN NULL::INT ELSE x::INT END AS a,
                            CASE WHEN x % 3 = 0 THEN NULL ELSE rnd_str(2, 6, 0) END AS s
                        FROM long_sequence(50)
                    )""");
            execute("CREATE TABLE cb_null_t2 AS (SELECT x AS b FROM long_sequence(10))");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT cb_null_t1.a, cb_null_t2.b, cb_null_t1.s FROM cb_null_t1 CROSS JOIN cb_null_t2) TO 'cb_null_rg_output' WITH FORMAT parquet row_group_size 50",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "cb_null_rg_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT count(*) FROM read_parquet('" + exportRoot + File.separator + "cb_null_rg_output.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("count\n500\n");
                        // Every 4th value of a is NULL: 50 rows * 10 = 500, 12 NULLs per set of 50 * 10 = 120
                        assertQuery("SELECT count(*) AS null_count FROM read_parquet('" + exportRoot + File.separator + "cb_null_rg_output.parquet') WHERE a IS NULL")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("null_count\n120\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithEmptyComputedResult() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x INT, y DOUBLE)");
            execute("INSERT INTO t1 VALUES (1, 1.5), (2, 2.5), (3, 3.5)");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT x::LONG AS x_long, y FROM t1 WHERE x > 100) TO 'empty_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "empty_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT count(*) FROM read_parquet('" + exportRoot + File.separator + "empty_output.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("""
                                        count
                                        0
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithFullMaterialization() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x INT, name STRING)");
            execute("CREATE TABLE t2 (id INT, label STRING)");
            execute("INSERT INTO t1 VALUES (1, 'a'), (2, 'b'), (3, 'c')");
            execute("INSERT INTO t2 VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')");

            // Cross join doesn't support page frame cursor, forces full materialization
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT t1.x, t2.label FROM t1 CROSS JOIN t2 WHERE t1.x = t2.id) TO 'full_mat_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "full_mat_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "full_mat_output.parquet') ORDER BY x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\tlabel
                                        1\talpha
                                        2\tbeta
                                        3\tgamma
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithPassthroughSymbol() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x INT, sym SYMBOL, name STRING)");
            execute("INSERT INTO t1 VALUES (1, 'SYM_A', 'first'), (2, 'SYM_B', 'second'), (3, 'SYM_A', 'third')");

            // Pass-through symbol: sym is a direct column reference, should be preserved
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT x, sym, name FROM t1) TO 'sym_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "sym_output.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "sym_output.parquet') ORDER BY x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\tsym\tname
                                        1\tSYM_A\tfirst
                                        2\tSYM_B\tsecond
                                        3\tSYM_A\tthird
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyQueryWithPivotToParquet() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table monthly_sales (empid int, amount int, month symbol)");
            execute("insert into monthly_sales values " +
                    "(1, 10000, 'JAN'), (1, 400, 'JAN'), (2, 4500, 'JAN'), (2, 35000, 'JAN'), " +
                    "(1, 5000, 'FEB'), (1, 3000, 'FEB'), (2, 200, 'FEB'), (2, 90500, 'FEB'), " +
                    "(1, 6000, 'MAR'), (1, 5000, 'MAR'), (2, 2500, 'MAR'), (2, 9500, 'MAR')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy (monthly_sales PIVOT (SUM(amount) FOR month IN ('JAN', 'FEB', 'MAR') GROUP BY empid) ORDER BY empid) to 'pivot_output' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(
                            () -> {
                                assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                        .noLeakCheck()
                                        .expectSize()
                                        .returns("export_path\tnum_exported_files\tstatus\n" +
                                                exportRoot + File.separator + "pivot_output.parquet" + "\t1\tfinished\n");
                                assertQuery("select * from read_parquet('" + exportRoot + File.separator + "pivot_output" + ".parquet') order by empid")
                                        .noLeakCheck()
                                        .expectSize()
                                        .returns("""
                                                empid\tJAN\tFEB\tMAR
                                                1\t10400\t8000\t11000
                                                2\t39500\t90700\t12000
                                                """);
                            }
                    );

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyStreamingExportFailureCleansUpTempDir() throws Exception {
        FilesFacade ff = new TestFilesFacadeImpl() {
            private volatile long failFd = -1;

            @Override
            public long openRW(LPSZ name, int opts) {
                long fd = super.openRW(name, opts);
                if (Utf8s.containsAscii(name, "tmp_") && Utf8s.endsWithAscii(name, "export.parquet")) {
                    failFd = fd;
                }
                return fd;
            }

            @Override
            public long write(long fd, long address, long len, long offset) {
                if (fd == failFd && fd != -1) {
                    return -1;
                }
                return super.write(fd, address, len, offset);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE test_table (x INT, y LONG, z STRING)");
            execute("INSERT INTO test_table VALUES (1, 100, 'hello'), (2, 200, 'world')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT * FROM test_table) TO 'fail_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        status
                                        failed
                                        """);

                        // Verify no tmp_ directories remain in export root
                        File exportDir = new File(exportRoot);
                        File[] tmpDirs = exportDir.listFiles(f -> f.isDirectory() && f.getName().startsWith("tmp_"));
                        Assert.assertTrue(
                                "temp directory should have been cleaned up, but found: "
                                        + (tmpDirs != null ? tmpDirs.length : 0) + " tmp_ dir(s)",
                                tmpDirs == null || tmpDirs.length == 0
                        );
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyStreamingExportMoveFailureCleansUpTempDir() throws Exception {
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                // Fail the final rename from the temp file to the export destination
                if (Utf8s.containsAscii(from, "tmp_") && Utf8s.endsWithAscii(to, ".parquet")) {
                    return Files.FILES_RENAME_ERR_OTHER;
                }
                return super.rename(from, to);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE test_table (x INT, y LONG, z STRING)");
            execute("INSERT INTO test_table VALUES (1, 100, 'hello'), (2, 200, 'world')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT * FROM test_table) TO 'move_fail_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        status
                                        failed
                                        """);

                        // Verify no tmp_ directories remain in export root
                        File exportDir = new File(exportRoot);
                        File[] tmpDirs = exportDir.listFiles(f -> f.isDirectory() && f.getName().startsWith("tmp_"));
                        Assert.assertTrue(
                                "temp directory should have been cleaned up, but found: "
                                        + (tmpDirs != null ? tmpDirs.length : 0) + " tmp_ dir(s)",
                                tmpDirs == null || tmpDirs.length == 0
                        );
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyStringInlinedTreatedAsNull() throws Exception {
        // Defensive coverage for the var-size branch in CopyExportRequestTask.writePageFrame.
        // ColumnType.isVarSize() also matches STRING, so this test ensures the var-size
        // branch does not break STRING export when the column contains a mix of NULL and
        // non-NULL values. STRING always writes a 4-byte length prefix per row to .d (even
        // for NULLs), so STRING never has an empty .d the way an all-inlined VARCHAR does;
        // this test still exercises the new branch end-to-end.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE str_inl (
                        ts TIMESTAMP,
                        id INT,
                        s STRING
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            execute("""
                    INSERT INTO str_inl VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 'alpha'),
                        ('2024-01-01T01:00:00.000000Z', 2, NULL),
                        ('2024-01-01T02:00:00.000000Z', 3, 'bravo'),
                        ('2024-01-01T03:00:00.000000Z', 4, 'longer string than nine bytes')""");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT * FROM str_inl) TO 'str_inl_out' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "str_inl_out.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "str_inl_out.parquet') ORDER BY ts")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tid\ts
                                        2024-01-01T00:00:00.000000Z\t1\talpha
                                        2024-01-01T01:00:00.000000Z\t2\t
                                        2024-01-01T02:00:00.000000Z\t3\tbravo
                                        2024-01-01T03:00:00.000000Z\t4\tlonger string than nine bytes
                                        """);
                        // Verify the NULL row is actually NULL, not an empty string.
                        assertQuery("SELECT count(*) FROM read_parquet('" + exportRoot + File.separator + "str_inl_out.parquet') WHERE s IS NULL")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("count\n1\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyTableAuthorizesSelectOnAllColumns() throws Exception {
        assertCopyAuthorizesSelectOnAllColumns("COPY t TO 't' WITH FORMAT PARQUET");
    }

    @Test
    public void testCopyTableFunctionSyntaxAuthorizesSelectOnAllColumns() throws Exception {
        assertCopyAuthorizesSelectOnAllColumns("COPY t() TO 't' WITH FORMAT PARQUET");
    }

    @Test
    public void testCopyTableToParquetBasicSyntax() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y long, z string)");
            execute("insert into test_table values (1, 100L, 'hello'), (2, 200L, 'world')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'output1' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output1.parquet" + "\t1\tfinished\n");
                        // Verify exported data can be read back and matches original
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output1" + ".parquet') order by x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\ty\tz
                                        1\t100\thello
                                        2\t200\tworld
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    // Demonstration of proper copy export test pattern
    @Test
    public void testCopyTableToParquetWithExportLog() throws Exception {
        CopyExportRunnable statement = () -> {
            execute("create table test_table (x int, y long, z string)");
            execute("insert into test_table values (1, 100L, 'hello'), (2, 200L, 'world')");

            runAndFetchCopyExportID("copy test_table to 'output1' with format parquet", sqlExecutionContext);
        };

        CopyExportRunnable test = () -> assertEventually(() -> {
            // Verify export completed successfully
            String query = "select status from \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\" limit -1";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("status\nfinished\n");

            // Verify exported data can be read back and matches original
            assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output1" + ".parquet') order by x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty\tz
                            1\t100\thello
                            2\t200\tworld
                            """);
        });
        testCopyExport(statement, test);
    }

    @Test
    public void testCopyTableToParquetWithQuotedTableName() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table \"test table\" (x int, y long)");
            execute("insert into \"test table\" values (1, 100L), (2, 200L)");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy 'test table' to 'output2' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output2.parquet" + "\t1\tfinished\n");
                        // Verify exported data
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output2" + ".parquet') order by x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\ty
                                        1\t100
                                        2\t200
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyTempTableRevalidateOtherAfterForwardDropsTimestamp() throws Exception {
        // COPY validates the temp table against the SELECT when it queues the export, and the export
        // job validates it again after compiling the SELECT afresh. When the second compile has no
        // scan direction, the operation must drop the designated timestamp the first one inherited.
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            try (
                    RecordCursorFactory forward = select("SELECT ts, x, b FROM t WHERE x > 0");
                    RecordCursorFactory other = select("(SELECT ts, x, b FROM t WHERE x > 3 UNION ALL SELECT ts, x, b FROM t WHERE x <= 3) TIMESTAMP(ts)");
                    CreateTableOperationImpl createOp = new CreateTableOperationImpl(
                            "SELECT ts, x, b FROM t",
                            "revalidate_tmp",
                            PartitionBy.NONE,
                            false,
                            128,
                            "COPY",
                            false
                    )
            ) {
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_FORWARD, forward.getScanDirection());
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_OTHER, other.getScanDirection());
                createOp.setTableKind(TableUtils.TABLE_KIND_TEMP_PARQUET_EXPORT);
                createOp.validateAndUpdateMetadataFromSelect(forward.getMetadata(), forward.getScanDirection());
                Assert.assertEquals(0, createOp.getTimestampIndex());
                createOp.validateAndUpdateMetadataFromSelect(other.getMetadata(), other.getScanDirection());
                Assert.assertEquals(-1, createOp.getTimestampIndex());
            }
        });
    }

    @Test
    public void testCopyTempTableRevalidateWithoutTimestampDropsTimestamp() throws Exception {
        // the second compile of the SELECT declares no designated timestamp at all, so the operation
        // must drop the one the first validation inherited
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            try (
                    RecordCursorFactory forward = select("SELECT ts, x, b FROM t WHERE x > 0");
                    RecordCursorFactory noTimestamp = select("SELECT ts, x, b FROM (SELECT ts, x, b FROM t WHERE x > 0 ORDER BY x)");
                    CreateTableOperationImpl createOp = new CreateTableOperationImpl(
                            "SELECT ts, x, b FROM t",
                            "revalidate_tmp",
                            PartitionBy.NONE,
                            false,
                            128,
                            "COPY",
                            false
                    )
            ) {
                Assert.assertEquals(-1, noTimestamp.getMetadata().getTimestampIndex());
                createOp.setTableKind(TableUtils.TABLE_KIND_TEMP_PARQUET_EXPORT);
                createOp.validateAndUpdateMetadataFromSelect(forward.getMetadata(), forward.getScanDirection());
                Assert.assertEquals(0, createOp.getTimestampIndex());
                createOp.validateAndUpdateMetadataFromSelect(noTimestamp.getMetadata(), noTimestamp.getScanDirection());
                Assert.assertEquals(-1, createOp.getTimestampIndex());
            }
        });
    }

    @Test
    public void testCopyUnionAllDisjointAscendingTempTable() throws Exception {
        // a holds the first day and c the next two, so the concatenation is ascending, yet the union
        // declares no scan direction. The export cannot tell this from an interleaved union before it
        // writes the rows, so the file keeps every row in union order and declares no designated
        // timestamp.
        assertMemoryLeak(() -> {
            createUnionExportSources("2024-01-01", 1, 2, "2024-01-02", 3, 4);
            assertTempTableCopyExport(
                    "(SELECT ts, x, b FROM a WHERE x > 0 UNION ALL SELECT ts, x, b FROM c WHERE x > 0) TIMESTAMP(ts)",
                    "",
                    "union_disjoint",
                    """
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-01T12:00:00.000000Z\t2
                            2024-01-02T00:00:00.000000Z\t3
                            2024-01-02T12:00:00.000000Z\t4
                            2024-01-03T00:00:00.000000Z\t5
                            2024-01-03T12:00:00.000000Z\t6
                            """,
                    true
            );
        });
    }

    @Test
    public void testCopyUnionAllInterleavedTempTable() throws Exception {
        // a holds the last two days and c the first, so the union steps back in time at the branch
        // boundary; the file keeps the union order: a's rows, then c's.
        assertMemoryLeak(() -> {
            createUnionExportSources("2024-01-02", 3, 4, "2024-01-01", 1, 2);
            assertTempTableCopyExport(
                    "(SELECT ts, x, b FROM a WHERE x > 0 UNION ALL SELECT ts, x, b FROM c WHERE x > 0) TIMESTAMP(ts)",
                    "",
                    "union_interleaved",
                    """
                            ts\tx
                            2024-01-02T00:00:00.000000Z\t3
                            2024-01-02T12:00:00.000000Z\t4
                            2024-01-03T00:00:00.000000Z\t5
                            2024-01-03T12:00:00.000000Z\t6
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-01T12:00:00.000000Z\t2
                            """,
                    true
            );
        });
    }

    @Test
    public void testCopyUseInsert() throws Exception {
        assertMemoryLeak(() -> {
            engine.execute("CREATE TABLE reject_non_select_test AS (SELECT x FROM long_sequence(2))", sqlExecutionContext);
            assertQuery("copy (INSERT INTO reject_non_select_test SELECT * FROM reject_non_select_test) to 'test_table' with format parquet;")
                    .fails(6, "table and column names that are SQL keywords have to be enclosed in double quotes, such as");
        });
    }

    @Test
    public void testCopyVarcharInlinedHybridMaterializer() throws Exception {
        // Regression: HybridColumnMaterializer.buildColumnDataFromPageFrame had the same
        // pageAddress==0 bug as CopyExportRequestTask.writePageFrame for inlined VARCHAR
        // pass-through columns. Adding a computed column to the SELECT introduces a
        // VirtualRecordCursorFactory and routes COPY through the PAGE_FRAME_BACKED hybrid
        // materializer; vc is the inlined-VARCHAR pass-through column under test.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE vc_hyb (
                        ts TIMESTAMP,
                        id INT,
                        vc VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            // All values <=9 bytes -> inlined in aux entries -> .d file empty.
            execute("""
                    INSERT INTO vc_hyb VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 'alpha'),
                        ('2024-01-01T01:00:00.000000Z', 2, 'bravo'),
                        ('2024-01-01T02:00:00.000000Z', 3, 'charlie')""");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT ts, id + 10 AS id_plus, vc FROM vc_hyb) TO 'vc_hyb_out' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "vc_hyb_out.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "vc_hyb_out.parquet') ORDER BY ts")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tid_plus\tvc
                                        2024-01-01T00:00:00.000000Z\t11\talpha
                                        2024-01-01T01:00:00.000000Z\t12\tbravo
                                        2024-01-01T02:00:00.000000Z\t13\tcharlie
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyVarcharInlinedMultiPartition() throws Exception {
        // Regression: each partition has its own page-frame and aux-page address.
        // Verifies that the inlined-VARCHAR colTop fix holds across multiple partitions
        // emitted as separate parquet files.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE vc_mp (
                        ts TIMESTAMP,
                        id INT,
                        vc VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            // 6 rows across 3 partitions, all values <=9 bytes -> inlined.
            execute("""
                    INSERT INTO vc_mp VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 'alpha'),
                        ('2024-01-01T12:00:00.000000Z', 2, 'bravo'),
                        ('2024-01-02T00:00:00.000000Z', 3, 'charlie'),
                        ('2024-01-02T12:00:00.000000Z', 4, 'delta'),
                        ('2024-01-03T00:00:00.000000Z', 5, 'echo'),
                        ('2024-01-03T12:00:00.000000Z', 6, 'foxtrot')""");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY vc_mp TO 'vc_mp_out' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "vc_mp_out" + File.separator + "\t3\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "vc_mp_out" + File.separator + "2024-01-01.parquet') ORDER BY ts")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tid\tvc
                                        2024-01-01T00:00:00.000000Z\t1\talpha
                                        2024-01-01T12:00:00.000000Z\t2\tbravo
                                        """);
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "vc_mp_out" + File.separator + "2024-01-02.parquet') ORDER BY ts")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tid\tvc
                                        2024-01-02T00:00:00.000000Z\t3\tcharlie
                                        2024-01-02T12:00:00.000000Z\t4\tdelta
                                        """);
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "vc_mp_out" + File.separator + "2024-01-03.parquet') ORDER BY ts")
                                .noLeakCheck()
                                .timestamp("ts")
                                .expectSize()
                                .returns("""
                                        ts\tid\tvc
                                        2024-01-03T00:00:00.000000Z\t5\techo
                                        2024-01-03T12:00:00.000000Z\t6\tfoxtrot
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyVarcharInlinedTreatedAsNull() throws Exception {
        // Regression: CopyExportRequestTask.writePageFrame used pageAddress==0 to detect a
        // column-top (all-null column). For VARCHAR, short strings (<=9 bytes) are stored
        // entirely inline inside aux entries, so the .d data file is empty and pageAddress
        // is legitimately 0. The streaming writer would then materialise every row as NULL.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE vc_inl (
                        ts TIMESTAMP,
                        id INT,
                        vc VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            // All values <=9 bytes -> inlined in aux entries -> .d file empty.
            execute("""
                    INSERT INTO vc_inl VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 'alpha'),
                        ('2024-01-01T01:00:00.000000Z', 2, 'bravo'),
                        ('2024-01-01T02:00:00.000000Z', 3, 'charlie')""");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT * FROM vc_inl) TO 'vc_inl_out' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "vc_inl_out.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "vc_inl_out.parquet') ORDER BY ts")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tid\tvc
                                        2024-01-01T00:00:00.000000Z\t1\talpha
                                        2024-01-01T01:00:00.000000Z\t2\tbravo
                                        2024-01-01T02:00:00.000000Z\t3\tcharlie
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyVarcharInlinedWithNulls() throws Exception {
        // Verifies the new aux-address colTop detector still reports actual NULLs as
        // NULL while preserving inlined non-NULL rows in the same column. The .d file
        // remains empty (every present value is <=9 bytes); only the aux entries
        // distinguish NULL from non-NULL.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE vc_inl_nulls (
                        ts TIMESTAMP,
                        id INT,
                        vc VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            execute("""
                    INSERT INTO vc_inl_nulls VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 'alpha'),
                        ('2024-01-01T01:00:00.000000Z', 2, NULL),
                        ('2024-01-01T02:00:00.000000Z', 3, 'bravo'),
                        ('2024-01-01T03:00:00.000000Z', 4, NULL),
                        ('2024-01-01T04:00:00.000000Z', 5, 'charlie')""");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT * FROM vc_inl_nulls) TO 'vc_inl_nulls_out' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "vc_inl_nulls_out.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "vc_inl_nulls_out.parquet') ORDER BY ts")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tid\tvc
                                        2024-01-01T00:00:00.000000Z\t1\talpha
                                        2024-01-01T01:00:00.000000Z\t2\t
                                        2024-01-01T02:00:00.000000Z\t3\tbravo
                                        2024-01-01T03:00:00.000000Z\t4\t
                                        2024-01-01T04:00:00.000000Z\t5\tcharlie
                                        """);
                        // The two NULL rows must be encoded as NULL, not as empty strings.
                        assertQuery("SELECT count(*) FROM read_parquet('" + exportRoot + File.separator + "vc_inl_nulls_out.parquet') WHERE vc IS NULL")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("count\n2\n");
                        assertQuery("SELECT count(*) FROM read_parquet('" + exportRoot + File.separator + "vc_inl_nulls_out.parquet') WHERE vc IS NOT NULL")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n3\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyVarcharMixedInlinedAndSpilled() throws Exception {
        // Mixed VARCHAR column: some values <=9 bytes (inlined in aux) and some >9 bytes
        // (spilled to .d). Both data and aux addresses are non-zero, so the colTop heuristic
        // must not flip rows to NULL regardless of which branch is taken. Guards against any
        // future regression that swaps the var-size detector back to the data-page address.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE vc_mixed (
                        ts TIMESTAMP,
                        id INT,
                        vc VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            execute("""
                    INSERT INTO vc_mixed VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 'short'),
                        ('2024-01-01T01:00:00.000000Z', 2, 'this is definitely longer than nine bytes'),
                        ('2024-01-01T02:00:00.000000Z', 3, 'tiny'),
                        ('2024-01-01T03:00:00.000000Z', 4, 'another spilled value bigger than nine bytes')""");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT * FROM vc_mixed) TO 'vc_mixed_out' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "vc_mixed_out.parquet\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "vc_mixed_out.parquet') ORDER BY ts")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tid\tvc
                                        2024-01-01T00:00:00.000000Z\t1\tshort
                                        2024-01-01T01:00:00.000000Z\t2\tthis is definitely longer than nine bytes
                                        2024-01-01T02:00:00.000000Z\t3\ttiny
                                        2024-01-01T03:00:00.000000Z\t4\tanother spilled value bigger than nine bytes
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithBloomFilterColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test_table (x INT, y STRING, z DOUBLE)");
            execute("INSERT INTO test_table VALUES (1, 'hello', 1.5), (2, 'world', 2.5)");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'bloom_cols' with format parquet bloom_filter_columns 'x,z'", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "bloom_cols.parquet" + "\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "bloom_cols.parquet') ORDER BY x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\ty\tz
                                        1\thello\t1.5
                                        2\tworld\t2.5
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithBloomFilterColumnsAndFpp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test_table (x INT, y STRING, z DOUBLE)");
            execute("INSERT INTO test_table VALUES (1, 'hello', 1.5), (2, 'world', 2.5)");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'bloom_both' with format parquet bloom_filter_columns 'x,z' bloom_filter_fpp '0.05'", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "bloom_both.parquet" + "\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "bloom_both.parquet') ORDER BY x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\ty\tz
                                        1\thello\t1.5
                                        2\tworld\t2.5
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithBloomFilterFpp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test_table (x INT, y STRING)");
            execute("INSERT INTO test_table VALUES (1, 'test')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'bloom_fpp' with format parquet bloom_filter_fpp '0.01'", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "bloom_fpp.parquet" + "\t1\tfinished\n");
                        assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + "bloom_fpp.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\ttest\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithBloomFilterNonExistentColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test_table (x INT, y STRING)");
            execute("INSERT INTO test_table VALUES (1, 'test')");
            assertQuery("copy test_table to 'bloom_bad_col' with format parquet bloom_filter_columns 'x,nonexistent'")
                    .fails(79, "bloom_filter_columns contains non-existent column: nonexistent");
        });
    }

    @Test
    public void testCopyWithCaseInsensitiveOptions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'output14' with FORMAT PARQUET COMPRESSION_CODEC SNAPPY", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output14.parquet" + "\t1\tfinished\n");
                        // Verify case-insensitive options work
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output14" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\ttest\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithCompressionCodec() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'output4' with format parquet compression_codec snappy", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output4.parquet" + "\t1\tfinished\n");
                        // Verify compressed data is readable
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output4" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\ttest\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithCompressionLevel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'output5' with format parquet compression_level 9", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output5.parquet" + "\t1\tfinished\n");
                        // Verify data with compression level
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output5" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\ttest\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithDataPageSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'output7' with format parquet data_page_size 4096", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output7.parquet" + "\t1\tfinished\n");
                        // Verify data with custom page size
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output7" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\ttest\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithMultipleOptions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string, z double)");
            execute("insert into test_table values (1, 'hello', 1.5), (2, 'world', 2.5)");

            CopyExportRunnable stmt = () -> runAndFetchCopyExportID("copy test_table to 'output13' with format parquet " +
                    "compression_codec gzip compression_level 9 " +
                    "row_group_size 5000 data_page_size 8192 " +
                    "statistics_enabled true parquet_version 2", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output13.parquet" + "\t1\tfinished\n");
                        // Verify data with multiple options
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output13.parquet" + "') order by x")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x\ty\tz
                                        1\thello\t1.5
                                        2\tworld\t2.5
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithNowFunc() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2023-01-01T10:00:01.000Z"));
            execute("create table test_table (ts timestamp, x int) timestamp(ts) partition by DAY");
            execute("insert into test_table values ('2023-01-01T10:00:00.000Z', 1), ('2023-01-02T10:00:00.000Z', 2)");
            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy (select * from test_table where ts < now()) to 'output11' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output11.parquet" + "\t1\tfinished\n");
                        // Verify partitioned data
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output11.parquet') order by ts")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts	x
                                        2023-01-01T10:00:00.000000Z	1
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithOutputSpecialChar() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to '💗❤️' with format parquet data_page_size 4096", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "💗❤️.parquet" + "\t1\tfinished\n");
                        // Verify data with custom page size
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "💗❤️" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\ttest\n");
                        assertQuery("select path, diskSizeHuman from export_files()  order by path")
                                .noLeakCheck()
                                .returns("""
                                        path\tdiskSizeHuman
                                        💗❤️.parquet\t601.0 B
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithParallel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");
            execute("create table test_table1 (x int, y string)");
            execute("insert into test_table1 values (1, 'test')");
            execute("create table test_table2 (x int, y string)");
            execute("insert into test_table2 values (1, 'test')");
            execute("create table test_table3 (x int, y string)");
            execute("insert into test_table3 values (1, 'test')");

            CopyExportRunnable stmt = () -> {
                runAndFetchCopyExportID("copy test_table to 'output8' with format parquet", sqlExecutionContext);
                runAndFetchCopyExportID("copy test_table1 to 'output9' with format parquet", sqlExecutionContext);
                runAndFetchCopyExportID("copy test_table2 to 'output10' with format parquet", sqlExecutionContext);
                runAndFetchCopyExportID("copy test_table3 to 'output11' with format parquet", sqlExecutionContext);
            };

            CopyExportRunnable test = () ->
                    assertEventually(() -> assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" where export_path != null order by export_path, ts")
                            .noLeakCheck()
                            .returns("export_path\tnum_exported_files\tstatus\n" +
                                    exportRoot + File.separator + "output10.parquet" + "\t1\tfinished\n" +
                                    exportRoot + File.separator + "output11.parquet" + "\t1\tfinished\n" +
                                    exportRoot + File.separator + "output8.parquet" + "\t1\tfinished\n" +
                                    exportRoot + File.separator + "output9.parquet" + "\t1\tfinished\n")
                    );
            testCopyExport(stmt, test, true, 4);
        });
    }

    @Test
    public void testCopyWithParquetVersion() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'output10' with format parquet parquet_version 1", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output10.parquet" + "\t1\tfinished\n");
                        // Verify data with specific Parquet version
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output10" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\ttest\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithPartitionByOverUnionAllSelect() throws Exception {
        assertMemoryLeak(() -> {
            // pa holds 2024-01-01, -03 and -05, pb holds -02, -04 and -06, 24 hourly rows each.
            // "pa UNION ALL pb" concatenates the branches, so the timestamp restarts at the branch
            // boundary and the union declares an INDETERMINATE scan direction. A partitioned export
            // goes through a temp table, which O3-sorts on insert, so that direction is irrelevant.
            execute("create table pa (ts timestamp, v long) timestamp(ts) partition by day");
            execute("create table pb (ts timestamp, v long) timestamp(ts) partition by day");
            execute("insert into pa select timestamp_sequence('2024-01-01T00:00:00.000000Z', 3600000000L) ts, x v from long_sequence(24)");
            execute("insert into pa select timestamp_sequence('2024-01-03T00:00:00.000000Z', 3600000000L) ts, 100 + x v from long_sequence(24)");
            execute("insert into pa select timestamp_sequence('2024-01-05T00:00:00.000000Z', 3600000000L) ts, 200 + x v from long_sequence(24)");
            execute("insert into pb select timestamp_sequence('2024-01-02T00:00:00.000000Z', 3600000000L) ts, 300 + x v from long_sequence(24)");
            execute("insert into pb select timestamp_sequence('2024-01-04T00:00:00.000000Z', 3600000000L) ts, 400 + x v from long_sequence(24)");
            execute("insert into pb select timestamp_sequence('2024-01-06T00:00:00.000000Z', 3600000000L) ts, 500 + x v from long_sequence(24)");

            final String outDir = exportRoot + File.separator + "union_output" + File.separator;
            // every exported file, and the v range that identifies the rows it must hold
            final String[] days = {"2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-06"};
            final String[] vRanges = {"1\t24", "301\t324", "101\t124", "401\t424", "201\t224", "501\t524"};

            CopyExportRunnable stmt = () -> runAndFetchCopyExportID(
                    "copy ((pa union all pb) timestamp(ts)) to 'union_output' with format parquet partition_by DAY",
                    sqlExecutionContext
            );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" + outDir + "\t6\tfinished\n");
                        // each file holds exactly the day its name claims - all 24 of its rows, no
                        // row from a neighbouring day, and the values the source put on that day
                        for (int i = 0; i < days.length; i++) {
                            assertQuery("select count() c, min(ts) lo, max(ts) hi, min(v) vlo, max(v) vhi" +
                                    " from read_parquet('" + outDir + days[i] + ".parquet')")
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("c\tlo\thi\tvlo\tvhi\n24\t"
                                            + days[i] + "T00:00:00.000000Z\t"
                                            + days[i] + "T23:00:00.000000Z\t"
                                            + vRanges[i] + "\n");
                        }
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithPartitionByTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (ts timestamp, x int) timestamp(ts) partition by DAY");
            execute("insert into test_table values ('2023-01-01T10:00:00.000Z', 1), ('2023-01-02T10:00:00.000Z', 2)");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'output11' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output11" + File.separator + "\t2\tfinished\n");
                        // Verify partitioned data
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output11" + File.separator + "2023-01-01.parquet') order by ts")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tx
                                        2023-01-01T10:00:00.000000Z\t1
                                        """);
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output11" + File.separator + "2023-01-02.parquet') order by ts")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tx
                                        2023-01-02T10:00:00.000000Z\t2
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithPartitionByWithoutTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int)");
            execute("insert into test_table values (1), (2)");
            try {
                runAndFetchCopyExportID("copy test_table to 'output12' with format parquet partition_by DAY", sqlExecutionContext);
                Assert.fail("Expected failure due to missing timestamp column");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getMessage(), "partitioning is possible only on tables with designated timestamps");
            }

            try {
                runAndFetchCopyExportID("copy (select * from test_table) to 'output12' with format parquet partition_by DAY", sqlExecutionContext);
                Assert.fail("Expected failure due to missing timestamp column");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getMessage(), "partitioning is possible only on tables with designated timestamps");
            }
        });
    }

    @Test
    public void testCopyWithRowGroupSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");
            drainWalQueue();

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'output6' with format parquet row_group_size 1000", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output6.parquet" + "\t1\tfinished\n");
                        // Verify data with custom row group size
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output6" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\ttest\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithSameDirs() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string, z double)");
            execute("insert into test_table values (1, 'hello', 1.5), (2, 'world', 2.5)");

            CopyExportRunnable stmt = () -> runAndFetchCopyExportID("copy test_table to 'output13' with format parquet ", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output13.parquet" + "\t1\tfinished\n");
                        assertQuery("select path, diskSizeHuman from export_files() order by path")
                                .noLeakCheck()
                                .returns("""
                                        path\tdiskSizeHuman
                                        output13.parquet\t905.0 B
                                        """);
                    });

            CopyExportRunnable stmt1 = () -> runAndFetchCopyExportID("copy test_table to 'output14' with format parquet ", sqlExecutionContext);

            CopyExportRunnable test1 = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output14.parquet" + "\t1\tfinished\n");
                        assertQuery("select path, diskSizeHuman from export_files() order by path")
                                .noLeakCheck()
                                .returns("""
                                        path\tdiskSizeHuman
                                        output13.parquet\t905.0 B
                                        output14.parquet\t905.0 B
                                        """);
                    });

            testCopyExport(stmt, test);
            testCopyExport(stmt1, test1);

            CopyExportRunnable stmt2 = () -> runAndFetchCopyExportID("copy test_table to 'output13' with format parquet ", sqlExecutionContext);
            CopyExportRunnable test2 = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output13.parquet" + "\t1\tfinished\n");
                        assertQuery("select path, diskSizeHuman from export_files() order by path")
                                .noLeakCheck()
                                .returns("""
                                        path\tdiskSizeHuman
                                        output13.parquet\t952.0 B
                                        output14.parquet\t905.0 B
                                        """);
                    });
            execute("insert into test_table values (4, 'hello1', 3.5), (5, 'world1', 4.5)");
            testCopyExport(stmt2, test2);

            CopyExportRunnable stmt3 = () -> runAndFetchCopyExportID("copy test_table to 'output13" + File.separator + "dir1" + File.separator + "dir2' with format parquet ", sqlExecutionContext);
            CopyExportRunnable test3 = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output13" + File.separator + "dir1" + File.separator + "dir2.parquet" + "\t1\tfinished\n");
                        assertQuery("select path, diskSizeHuman from export_files() order by path")
                                .noLeakCheck()
                                .returns("path\tdiskSizeHuman\n" +
                                        "output13.parquet\t952.0 B\n" +
                                        "output13" + File.separator + "dir1" + File.separator + "dir2.parquet\t952.0 B\n" +
                                        "output14.parquet\t905.0 B\n");
                    });
            testCopyExport(stmt3, test3);

            CopyExportRunnable stmt4 = () -> runAndFetchCopyExportID("copy test_table to 'output15" + File.separator + "dir1" + File.separator + "dir2' with format parquet ", sqlExecutionContext);
            CopyExportRunnable test4 = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output15" + File.separator + "dir1" + File.separator + "dir2.parquet" + "\t1\tfinished\n");
                        assertQuery("select path, diskSizeHuman from export_files() order by path")
                                .noLeakCheck()
                                .returns("path\tdiskSizeHuman\n" +
                                        "output13.parquet\t952.0 B\n" +
                                        "output13" + File.separator + "dir1" + File.separator + "dir2.parquet\t952.0 B\n" +
                                        "output14.parquet\t905.0 B\n" +
                                        "output15" + File.separator + "dir1" + File.separator + "dir2.parquet\t952.0 B\n");
                    });
            testCopyExport(stmt4, test4);
        });
    }

    @Test
    public void testCopyWithSameDirsParallel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string, z double)");
            execute("insert into test_table values (1, 'hello', 1.5), (2, 'world', 2.5)");
            execute("create table test_table1 (x int, y string, z double)");
            execute("insert into test_table1 values (1, 'hello', 1.5), (2, 'world', 2.5)");
            execute("create table test_table2 (x int, y string, z double)");
            execute("insert into test_table2 values (1, 'hello', 1.5), (2, 'world', 2.5), (4, 'hello1', 3.5), (5, 'world1', 4.5)");
            execute("create table test_table3 (x int, y string, z double)");
            execute("insert into test_table3 values (1, 'hello', 1.5), (2, 'world', 2.5)");

            CopyExportRunnable stmt = () -> {
                runAndFetchCopyExportID("copy test_table to 'output13' with format parquet ", sqlExecutionContext);
                runAndFetchCopyExportID("copy test_table1 to 'output14' with format parquet ", sqlExecutionContext);
                runAndFetchCopyExportID("copy test_table2 to 'output13" + File.separator + "dir1" + File.separator + "dir2" + "' with format parquet ", sqlExecutionContext);
                runAndFetchCopyExportID("copy test_table3 to 'output15" + File.separator + "dir1" + File.separator + "dir2' with format parquet ", sqlExecutionContext);
            };

            CopyExportRunnable test4 = () ->
                    assertEventually(() -> assertQuery("select path, diskSizeHuman from export_files() order by path")
                            .noLeakCheck()
                            .returns("path\tdiskSizeHuman\n" +
                                    "output13.parquet\t905.0 B\n" +
                                    "output13" + File.separator + "dir1" + File.separator + "dir2.parquet\t953.0 B\n" +
                                    "output14.parquet\t906.0 B\n" +
                                    "output15" + File.separator + "dir1" + File.separator + "dir2.parquet\t906.0 B\n"));
            testCopyExport(stmt, test4, true, 4);
        });
    }

    @Test
    public void testCopyWithSameOutput() throws Exception {
        AtomicBoolean pause = new AtomicBoolean();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (pause.get() && Utf8s.containsAscii(to, "output8")) {
                    while (pause.get()) {
                        Os.sleep(100);
                    }
                }
                return super.rename(from, to);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table select x, x::string as y FROM long_sequence(100_000)");
            drainWalQueue();
            pause.set(true);

            Callable<Exception> callback = () -> {
                try {
                    runAndFetchCopyExportID("copy (select y from test_table) to 'output8' with format parquet statistics_enabled true", sqlExecutionContext);
                } catch (SqlException e) {
                    CharSequence contains = "duplicate export path: output8";
                    TestUtils.assertContains(e.getMessage(), contains);
                    LOG.info().$("asserted that duplicate export failed: [message=").$(e.getFlyweightMessage()).$(", contains=").$(contains).I$();
                    return e;
                }
                return new UnsupportedOperationException();
            };

            CopyExportRunnable stmt = () -> {
                runAndFetchCopyExportID("copy (select x from test_table) to 'output8' with format parquet statistics_enabled true", sqlExecutionContext);
                try {
                    // Wait for the first export to be active before attempting the second
                    waitForActiveExport();
                } finally {
                    pause.set(false);
                }
            };

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output8.parquet" + "\t1\tfinished\n");
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output8" + ".parquet') LIMIT 1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        x
                                        1
                                        """);
                    });

            testCopyExport(stmt, test, callback);
        });
    }

    @Test
    public void testCopyWithSameSql() throws Exception {
        AtomicBoolean pause = new AtomicBoolean();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (pause.get() && Utf8s.containsAscii(to, "output8")) {
                    while (pause.get()) {
                        Os.sleep(100);
                    }
                }
                return super.rename(from, to);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table select x, x::string as y FROM long_sequence(100_000)");
            pause.set(true);

            Callable<Exception> callback = () -> {
                try {
                    runAndFetchCopyExportID("copy test_table to 'output9' with format parquet statistics_enabled true", sqlExecutionContext);
                } catch (SqlException e) {
                    CharSequence contains = "duplicate sql statement: test_table";
                    TestUtils.assertContains(e.getMessage(), contains);
                    LOG.info().$("asserted that duplicate export failed: [message=").$(e.getFlyweightMessage()).$(", contains=").$(contains).I$();
                    return e;
                }
                return new UnsupportedOperationException();
            };

            CopyExportRunnable stmt = () -> {
                runAndFetchCopyExportID("copy test_table to 'output8' with format parquet statistics_enabled true", sqlExecutionContext);
                try {
                    waitForActiveExport();
                } finally {
                    pause.set(false);
                }
            };

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output8.parquet" + "\t1\tfinished\n");
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output8" + ".parquet') LIMIT 1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\t1\n");
                    });

            testCopyExport(stmt, test, callback);
        });
    }

    @Test
    public void testCopyWithSameTable() throws Exception {
        AtomicBoolean pause = new AtomicBoolean();
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (pause.get() && Utf8s.containsAscii(to, "output8")) {
                    while (pause.get()) {
                        Os.sleep(100);
                    }
                }
                return super.rename(from, to);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");
            pause.set(true);
            runAndFetchCopyExportID("copy test_table to 'output8' with format parquet statistics_enabled true", sqlExecutionContext);
            try {
                runAndFetchCopyExportID("copy test_table to 'output9' with format parquet statistics_enabled true", sqlExecutionContext);
                Assert.fail("Expected failure due to ongoing export to same sql statement");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getMessage(), "duplicate sql statement: test_table");
            } finally {
                pause.set(false);
            }

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output8.parquet" + "\t1\tfinished\n");
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output8" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\ttest\n");
                    });

            testCopyExport(() -> {
            }, test);
        });
    }

    @Test
    public void testCopyWithSizeLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test_table (x INT, y LONG)");
            execute("INSERT INTO test_table VALUES (1, 100), (2, 200), (3, 300)");

            assertQuery("COPY test_table TO 'output12' WITH FORMAT PARQUET size_limit 1000")
                    .fails(50, "size limit is not yet supported");
        });
    }

    @Test
    public void testCopyWithStatisticsDisabled() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'test_table' with format parquet statistics_enabled false", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "test_table.parquet" + "\t1\tfinished\n");
                        // Verify data with statistics disabled
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "test_table" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\ttest\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCopyWithStatisticsEnabled() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x int, y string)");
            execute("insert into test_table values (1, 'test')");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy test_table to 'output8' with format parquet statistics_enabled true", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output8.parquet" + "\t1\tfinished\n");
                        // Verify data with statistics enabled
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output8" + ".parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .returns("x\ty\n1\ttest\n");
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testCreateTableWithParquetPrefixDenied() throws Exception {
        assertMemoryLeak(() -> {
            try {
                execute("create table \"" + configuration.getParquetExportTableNamePrefix() + "tbl\" (x int);");
                Assert.fail();
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "table name cannot start with reserved prefix");
            }
        });
    }

    @Test
    public void testExportDisabled() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, "");
            assertQuery("copy test_table to 'output' with format parquet")
                    .fails(28, "COPY TO is disabled ['cairo.sql.copy.export.root' is not set?]");
        });
    }

    @Test
    public void testParquetExportDoesNotCommitPerRow() throws Exception {
        // Regression test: Parquet export was committing after every row due to
        // batchSize defaulting to 0 instead of -1 in CreateTableOperationImpl constructor.
        // This caused massive performance degradation - 31 million commits for 31 million rows.
        assertMemoryLeak(() -> {
            final int rowCount = 10000;

            // Get initial commit count
            TableWriterMetrics writerMetrics = engine.getMetrics().tableWriterMetrics();
            long commitsBefore = writerMetrics.getCommitCount();

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "copy (select * from generate_series('2025-01-01', '2025-01-01T02:46:39', '1s')) to 'batch_test' with format parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "batch_test.parquet" + "\t1\tfinished\n");

                        // Verify the file was created with correct row count
                        assertQuery("select count() from read_parquet('" + exportRoot + File.separator + "batch_test.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("count\n" + rowCount + "\n");
                    });

            testCopyExport(stmt, test);

            // Check commits after export
            long commitsAfter = writerMetrics.getCommitCount();
            long newCommits = commitsAfter - commitsBefore;

            // The bug would cause ~10000 commits (one per row).
            // With the fix, we should have at most a handful of commits (for the temp table creation,
            // status log updates, etc.) - certainly less than 100.
            Assert.assertTrue(
                    "Expected fewer than 100 commits for " + rowCount + " rows, but got " + newCommits +
                            ". This suggests per-row commits are happening (regression of batchSize bug).",
                    newCommits < 100
            );
        });
    }

    @Test
    public void testParquetExportWithLargeSymbolTable() throws Exception {
        // Test export with 10k distinct symbols using a projection with computed columns.
        // The streaming export path handles this without creating a temp table.
        final int symbolCount = 10_000;

        assertMemoryLeak(() -> {
            execute("CREATE TABLE symbol_test (ts TIMESTAMP, sym SYMBOL, value LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL;");

            String insertQuery = "INSERT BATCH 10000 INTO symbol_test SELECT " +
                    "x::TIMESTAMP AS ts, " +
                    "'sym' || (x % " + symbolCount + ")::STRING AS sym, " +
                    "x AS value " +
                    "FROM long_sequence(" + symbolCount + ")";
            execute(insertQuery);
            drainWalQueue();

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (SELECT ts, sym, value + 1 AS adjusted_value FROM symbol_test ORDER BY ts) TO 'symbol_export' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "symbol_export.parquet\t1\tfinished\n");
                        // Verify distinct symbol count matches
                        assertQuery("SELECT count_distinct(sym) FROM read_parquet('" + exportRoot + File.separator + "symbol_export.parquet')")
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .returns("count_distinct\n" + symbolCount + "\n");
                        // Verify computed column
                        assertQuery("SELECT adjusted_value FROM read_parquet('" + exportRoot + File.separator + "symbol_export.parquet') WHERE sym = 'sym1'")
                                .noLeakCheck()
                                .returns("""
                                        adjusted_value
                                        2
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testRegularTableOperationKeepsTimestampOfOtherSelect() throws Exception {
        // Contrast with the export temp table: a regular non-partitioned CREATE TABLE AS keeps the
        // designated timestamp of a SELECT with no scan direction, and leaves the order to the writer.
        assertMemoryLeak(() -> {
            createDescExportSource(" PARTITION BY DAY");
            try (
                    RecordCursorFactory other = select("(SELECT ts, x, b FROM t WHERE x > 3 UNION ALL SELECT ts, x, b FROM t WHERE x <= 3) TIMESTAMP(ts)");
                    CreateTableOperationImpl createOp = new CreateTableOperationImpl(
                            "SELECT ts, x, b FROM t",
                            "regular_dst",
                            PartitionBy.NONE,
                            false,
                            128,
                            "CREATE TABLE regular_dst AS (...)",
                            false
                    )
            ) {
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_OTHER, other.getScanDirection());
                Assert.assertEquals(TableUtils.TABLE_KIND_REGULAR_TABLE, createOp.getTableKind());
                createOp.validateAndUpdateMetadataFromSelect(other.getMetadata(), other.getScanDirection());
                Assert.assertEquals(0, createOp.getTimestampIndex());
            }
        });
    }

    @Test
    public void testReverseTimestampOrdering() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test_table (x TIMESTAMP);");
            execute("insert into test_table values (0), (2), (5);");

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("copy (test_table ORDER BY x DESC) to 'output1' with format parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        exportRoot + File.separator + "output1.parquet" + "\t1\tfinished\n");
                        // Verify exported data can be read back and matches original
                        assertQuery("select * from read_parquet('" + exportRoot + File.separator + "output1" + ".parquet')")
                                .noLeakCheck()
                                .returnsOnce("""
                                        x
                                        1970-01-01T00:00:00.000005Z
                                        1970-01-01T00:00:00.000002Z
                                        1970-01-01T00:00:00.000000Z
                                        """);
                    });

            testCopyExport(stmt, test);
        });
    }

    @Test
    public void testRowGroupColumnHasEncodingRejectsInvalidEncodingId() throws Exception {
        // The Rust JNI helper translates an integer encoding id into a parquet
        // thrift encoding byte. Anything outside the supported set must surface
        // as a CairoException whose message names the rejected id and includes
        // the row-group/column context added by the JNI wrapper.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE dict_jni_src (
                        metric INT PARQUET(RLE_DICTIONARY),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO dict_jni_src VALUES
                        (10, '2020-01-01T00:00:00.000000Z'),
                        (20, '2020-01-01T01:00:00.000000Z')
                    """);

            final String parquetPath = exportRoot + File.separator + "dict_jni_output.parquet";
            final String query = "SELECT metric, ts FROM dict_jni_src";

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID(
                            "COPY (" + query + ") TO 'dict_jni_output' WITH FORMAT parquet",
                            sqlExecutionContext
                    );

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT export_path, num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("export_path\tnum_exported_files\tstatus\n" +
                                        parquetPath + "\t1\tfinished\n");

                        final FilesFacade ff = configuration.getFilesFacade();
                        final Log log = LogFactory.getLog(CopyExportTest.class);
                        long fd = -1;
                        long addr = 0;
                        long fileSize = 0;
                        try (Path path = new Path(); ParquetFileDecoder decoder = new ParquetFileDecoder()) {
                            path.of(parquetPath).$();
                            fd = TableUtils.openRO(ff, path.$(), log);
                            fileSize = ff.length(fd);
                            addr = TableUtils.mapRO(ff, fd, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                            decoder.of(addr, fileSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);

                            try {
                                decoder.rowGroupColumnHasEncoding(0, 0, 99);
                                Assert.fail("expected CairoException for invalid encoding id");
                            } catch (CairoException ex) {
                                final String msg = ex.getMessage();
                                Assert.assertTrue(
                                        "error should mention 'unsupported parquet encoding id', got: " + msg,
                                        msg.contains("unsupported parquet encoding id")
                                );
                                Assert.assertTrue(
                                        "error should include the rejected id 99, got: " + msg,
                                        msg.contains("99")
                                );
                                Assert.assertTrue(
                                        "error should include the row-group/column context, got: " + msg,
                                        msg.contains("row group 0") && msg.contains("column 0")
                                );
                            }
                        } finally {
                            if (addr != 0) {
                                ff.munmap(addr, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                            }
                            if (fd != -1) {
                                ff.close(fd);
                            }
                        }
                    });

            testCopyExport(stmt, test);
        });
    }

    /**
     * A composite partition keeps dead rows between (or before) its live pieces, so its live row count is
     * no longer its file extent. {@code COPY <table> TO ... FORMAT PARQUET} used to take the
     * {@code TABLE_READER} path, which hands {@code PartitionEncoder} file rows {@code [0, liveRows)} -
     * the right NUMBER of rows read from the wrong PLACE, so the export silently held stale data while
     * its row count still matched. The export now routes a composite table through a SELECT, whose
     * page-frame cursors walk the partition piece by piece.
     */
    @Test
    public void testCopyToParquetExportsCompositePartitionCorrectly() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");

        assertMemoryLeak(() -> {
            execute("CREATE TABLE ct AS (SELECT x::INT i," +
                    " timestamp_sequence('2024-01-01', 1_000_000L) ts FROM long_sequence(2000))" +
                    " TIMESTAMP(ts) PARTITION BY DAY WAL");
            // A later, plain day, so 2024-01-01 is never the active partition and the backfill is O3.
            execute("INSERT INTO ct VALUES (999_999, '2024-01-03T00:00:00.000000Z')");
            drainWalQueue();
            // Lands only inside 2024-01-01 and makes it composite.
            execute("INSERT INTO ct SELECT x::INT + 70_000 i," +
                    " timestamp_sequence('2024-01-01T00:00:00.500000Z', 1_000_000L) ts FROM long_sequence(40)");
            drainWalQueue();

            try (TableReader reader = engine.getReader(engine.verifyTableName("ct"))) {
                Assert.assertTrue("2024-01-01 must be composite for this test to mean anything",
                        reader.getTxFile().isPartitionComposite(0));
            }
            engine.releaseAllReaders();

            CopyExportRunnable stmt = () ->
                    runAndFetchCopyExportID("COPY ct TO 'composite_export' WITH FORMAT parquet", sqlExecutionContext);

            CopyExportRunnable test = () ->
                    assertEventually(() -> {
                        assertQuery("SELECT status FROM \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("status\nfinished\n");
                        assertParquetMatchesQuery(
                                "SELECT * FROM ct WHERE ts IN '2024-01-01'",
                                exportRoot + File.separator + "composite_export" + File.separator + "2024-01-01.parquet"
                        );
                        assertParquetMatchesQuery(
                                "SELECT * FROM ct WHERE ts IN '2024-01-03'",
                                exportRoot + File.separator + "composite_export" + File.separator + "2024-01-03.parquet"
                        );
                    });

            testCopyExport(stmt, test);
        });
    }

    /**
     * The enqueue-time composite check in {@code CopyExportFactory} runs on a transient reader that the
     * factory closes straight away, while the export worker opens its own, later reader. When WAL apply turns
     * a partition composite in between, that partition no longer spans file rows {@code [0, liveRows)}, so the
     * partition-by-partition encoder reads the right NUMBER of rows from the wrong PLACE: the export reports
     * {@code finished} while dropping every relocated live row. The worker re-resolves the export mode on the
     * very reader it reads from, so the transition routes the export through the materializing path.
     */
    @Test
    public void testCopyToParquetExportsPartitionTurnedCompositeAfterEnqueue() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");

        assertMemoryLeak(() -> {
            execute("TRUNCATE TABLE IF EXISTS \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\"");
            execute("CREATE TABLE ct AS (SELECT x::INT i," +
                    " timestamp_sequence('2024-01-01', 1_000_000L) ts FROM long_sequence(2000))" +
                    " TIMESTAMP(ts) PARTITION BY DAY WAL");
            // A later, plain day, so 2024-01-01 is never the active partition and the backfill is O3.
            execute("INSERT INTO ct VALUES (999_999, '2024-01-03T00:00:00.000000Z')");
            drainWalQueue();
            try (TableReader reader = engine.getReader(engine.verifyTableName("ct"))) {
                Assert.assertFalse("the table must be plain when COPY is enqueued",
                        reader.getTxFile().hasCompositePartitions());
            }
            engine.releaseAllReaders();

            // No export job runs yet, so the task waits in the queue. That orders the transition below
            // strictly after the enqueue-time mode decision and strictly before the worker's own snapshot.
            runAndFetchCopyExportID("COPY ct TO 'transition_export' WITH FORMAT parquet", sqlExecutionContext);

            // Lands only inside 2024-01-01 and makes it composite.
            execute("INSERT INTO ct SELECT x::INT + 70_000 i," +
                    " timestamp_sequence('2024-01-01T00:00:00.500000Z', 1_000_000L) ts FROM long_sequence(40)");
            drainWalQueue();
            try (TableReader reader = engine.getReader(engine.verifyTableName("ct"))) {
                Assert.assertTrue("2024-01-01 must be composite for this test to mean anything",
                        reader.getTxFile().isPartitionComposite(0));
            }
            engine.releaseAllReaders();

            try (CopyExportRequestJob job = new CopyExportRequestJob(engine)) {
                Assert.assertTrue("the queued export must be picked up", job.run());
            }

            assertQuery("SELECT status FROM \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\" LIMIT -1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("status\nfinished\n");
            assertParquetMatchesQuery(
                    "SELECT * FROM ct WHERE ts IN '2024-01-01'",
                    exportRoot + File.separator + "transition_export" + File.separator + "2024-01-01.parquet"
            );
            assertParquetMatchesQuery(
                    "SELECT * FROM ct WHERE ts IN '2024-01-03'",
                    exportRoot + File.separator + "transition_export" + File.separator + "2024-01-03.parquet"
            );
        });
    }

    /**
     * A table name that needs quoting, exported through the temp table {@code CopyExportFactory} builds at
     * enqueue time. The source table name doubles as the select text, and an unquoted {@code src ct} parses as
     * table {@code src} aliased {@code ct}: with a table named {@code src} around, the export then silently
     * materializes THAT table and reports success over another table's data.
     */
    @Test
    public void testCopyToParquetExportsCompositeTableWhoseNameNeedsQuoting() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");

        assertMemoryLeak(() -> {
            execute("TRUNCATE TABLE IF EXISTS \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\"");
            createDecoyTableAndCompositeTableNeedingQuotes();

            runAndFetchCopyExportID("COPY \"src ct\" TO 'quoted_enqueue_export' WITH FORMAT parquet", sqlExecutionContext);
            try (CopyExportRequestJob job = new CopyExportRequestJob(engine)) {
                Assert.assertTrue("the queued export must be picked up", job.run());
            }

            assertQuery("SELECT status FROM \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\" LIMIT -1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("status\nfinished\n");
            assertParquetMatchesQuery(
                    "SELECT * FROM \"src ct\" WHERE ts IN '2024-01-01'",
                    exportRoot + File.separator + "quoted_enqueue_export" + File.separator + "2024-01-01.parquet"
            );
            assertParquetMatchesQuery(
                    "SELECT * FROM \"src ct\" WHERE ts IN '2024-01-03'",
                    exportRoot + File.separator + "quoted_enqueue_export" + File.separator + "2024-01-03.parquet"
            );
        });
    }

    /**
     * The same quoting, on the worker-side materializing fallback: the table is still plain when COPY is
     * enqueued, so the select text is built by {@code SQLSerialParquetExporter.materializingOp()} instead. Both
     * routes have to spell the source table the same way, or this one exports the decoy table.
     */
    @Test
    public void testCopyToParquetExportsTableTurnedCompositeAfterEnqueueWhoseNameNeedsQuoting() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");

        assertMemoryLeak(() -> {
            execute("TRUNCATE TABLE IF EXISTS \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\"");
            createDecoyTable();
            createTableNeedingQuotes();

            // Enqueued while plain, so the export is a direct table read and carries no create operation.
            runAndFetchCopyExportID("COPY \"src ct\" TO 'quoted_transition_export' WITH FORMAT parquet", sqlExecutionContext);

            makeFirstPartitionComposite();

            try (CopyExportRequestJob job = new CopyExportRequestJob(engine)) {
                Assert.assertTrue("the queued export must be picked up", job.run());
            }

            assertQuery("SELECT status FROM \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\" LIMIT -1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("status\nfinished\n");
            assertParquetMatchesQuery(
                    "SELECT * FROM \"src ct\" WHERE ts IN '2024-01-01'",
                    exportRoot + File.separator + "quoted_transition_export" + File.separator + "2024-01-01.parquet"
            );
            assertParquetMatchesQuery(
                    "SELECT * FROM \"src ct\" WHERE ts IN '2024-01-03'",
                    exportRoot + File.separator + "quoted_transition_export" + File.separator + "2024-01-03.parquet"
            );
        });
    }

    /**
     * The worker-side materializing fallback keeps the USER's table name on the task - only the temp table name
     * the exporter hands to {@code dropTempTable()} names the temp table. A temp table creation that fails
     * before the token is resolved leaves {@code dropTempTable()} to resolve the name it was given, so a
     * signature that resolved {@code task.getTableName()} instead would resolve, and drop, the very table the
     * user asked to export.
     */
    @Test
    public void testCopyToParquetKeepsSourceTableWhenTempTableCreationFails() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1K");

        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int mkdirs(Path path, int mode) {
                // The temp table's own directory, which is named after the "copy.<id>" table. The export's
                // temp FILE directory is "tmp_<id>", so only the table creation fails here.
                if (Utf8s.containsAscii(path, File.separator + "copy.")) {
                    return -1;
                }
                return super.mkdirs(path, mode);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("TRUNCATE TABLE IF EXISTS \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\"");
            execute("CREATE TABLE ct AS (SELECT x::INT i," +
                    " timestamp_sequence('2024-01-01', 1_000_000L) ts FROM long_sequence(2000))" +
                    " TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO ct VALUES (999_999, '2024-01-03T00:00:00.000000Z')");
            drainWalQueue();

            // Enqueued while plain, so the export is a direct table read: the task carries the user's own
            // table name and the worker is the one that builds the temp table.
            runAndFetchCopyExportID("COPY ct TO 'drop_guard_export' WITH FORMAT parquet", sqlExecutionContext);

            execute("INSERT INTO ct SELECT x::INT + 70_000 i," +
                    " timestamp_sequence('2024-01-01T00:00:00.500000Z', 1_000_000L) ts FROM long_sequence(40)");
            drainWalQueue();
            try (TableReader reader = engine.getReader(engine.verifyTableName("ct"))) {
                Assert.assertTrue("2024-01-01 must be composite for this test to mean anything",
                        reader.getTxFile().isPartitionComposite(0));
            }
            engine.releaseAllReaders();

            try (CopyExportRequestJob job = new CopyExportRequestJob(engine)) {
                Assert.assertTrue("the queued export must be picked up", job.run());
            }

            assertQuery("SELECT phase, status FROM \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\"")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            phase	status
                            wait_to_run	started
                            wait_to_run	finished
                            populating_data_to_temp_table	started
                            dropping_temp_table	started
                            dropping_temp_table	finished
                            populating_data_to_temp_table	failed
                            """);

            Assert.assertNotNull("the user's own table must survive a failed temp table creation",
                    engine.getTableTokenIfExists("ct"));
            assertQuery("SELECT count() FROM ct").noLeakCheck().noRandomAccess().expectSize().returns("count\n2041\n");
        });
    }

    private static Thread createJobThread(Job job, CountDownLatch workCount, AtomicBoolean stop, int workerId) {
        return new Thread(() -> {
            try {
                while (!stop.get()) {
                    if (job.run()) {
                        break;
                    }
                    Os.sleep(10);
                }
            } finally {
                Path.clearThreadLocals();
                workCount.countDown();
            }
        });
    }

    // Helper methods for copy export operations
    private static void awaitExportsDrained() {
        while (engine.getCopyExportContext().getActiveExportId() != -1) {
            Os.pause();
        }
    }

    private static void fetchCopyExportID(RecordCursorFactory factory) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertTrue(cursor.hasNext());
            Assert.assertNotNull(cursor.getRecord().getStrA(0));
        }
    }

    private static void runAndFetchCopyExportID(String copySql, SqlExecutionContext sqlExecutionContext) throws SqlException {
        try (
                RecordCursorFactory factory = select(copySql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            Assert.assertTrue(cursor.hasNext());
            CharSequence value = cursor.getRecord().getStrA(0);
            Assert.assertNotNull(value);
        }
    }

    private synchronized static void testCopyExport(CopyExportRunnable statement, CopyExportRunnable test, boolean blocked, int waitCount) throws Exception {
        testCopyExport(statement, test, blocked, waitCount, null);
    }

    private synchronized static void testCopyExport(CopyExportRunnable statement, CopyExportRunnable test, boolean blocked, int waitCount, Callable<Exception> callback) throws Exception {
        CountDownLatch processed = new CountDownLatch(waitCount);
        execute("truncate table if exists \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\"");
        ObjList<CopyExportRequestJob> jobs = new ObjList<>();
        ObjList<Thread> threads = new ObjList<>();
        AtomicBoolean stop = new AtomicBoolean();
        try {
            for (int i = 0; i < 4; i++) {
                CopyExportRequestJob copyRequestJob = new CopyExportRequestJob(engine, callback);
                jobs.add(copyRequestJob);
                Thread processingThread = createJobThread(copyRequestJob, processed, stop, i);
                threads.add(processingThread);
                processingThread.start();
            }
            statement.run();
            if (blocked) {
                processed.await();
            }
            drainWalQueue(engine);
            test.run();
        } finally {
            stop.set(true);
            for (int i = 0, n = threads.size(); i < n; i++) {
                threads.getQuick(i).join();
            }
            Misc.freeObjList(jobs);
        }
    }

    private synchronized static void testCopyExport(CopyExportRunnable statement, CopyExportRunnable test, Callable<Exception> callback) throws Exception {
        testCopyExport(statement, test, true, 1, callback);
    }

    private synchronized static void testCopyExport(CopyExportRunnable statement, CopyExportRunnable test) throws Exception {
        testCopyExport(statement, test, true, 1);
    }

    private void assertCopyAuthorizesSelectOnAllColumns(String copySql) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x INT, y STRING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2023-01-01T10:00:00.000Z', 1, 'a')");
            final ColumnRecordingSecurityContext securityContext = new ColumnRecordingSecurityContext();
            try (
                    SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1)
                            .with(securityContext, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                    RecordCursorFactory factory = select(copySql, context)
            ) {
                // COPY authorizes every exported column at compile time
                Assert.assertEquals("[ts,x,y]", securityContext.selectColumns.toString());

                // and the export job authorizes them again, since a caller can execute the factory long after compilation
                securityContext.selectColumns.clear();
                securityContext.isSelectDenied = true;
                CopyExportRunnable stmt = () -> {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                };
                CopyExportRunnable test = () ->
                        assertEventually(() -> assertQuery("SELECT status, message FROM \"sys.copy_export_log\" LIMIT -1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        status\tmessage
                                        failed\tpermission denied [table=t]
                                        """));
                testCopyExport(stmt, test);
                Assert.assertEquals("[ts,x,y]", securityContext.selectColumns.toString());
                Assert.assertFalse("a denied export must not write its file", exportFileExists("t"));
            }
        });
    }

    private void assertCopyOfFusedJoinGroupByAfterBuildTableGrowth(
            String keyType,
            String keyExpr,
            String joinType,
            String fileName
    ) throws Exception {
        // f holds 10 rows and d holds 5, so the fused GROUP BY builds d and presizes its key table
        // by d's rows. COPY compiles the SELECT when it queues the export, and the export job runs
        // that factory later with no way to compile it again. The callback grows d to 21 rows,
        // past twice f's rows, after the export is queued and before it starts.
        execute("CREATE TABLE f (k " + keyType + ", v LONG)");
        execute("CREATE TABLE d (k " + keyType + ", g SYMBOL)");
        execute("INSERT INTO f SELECT " + keyExpr + ", x FROM long_sequence(10)");
        final String insertIntoD = "INSERT INTO d SELECT " + keyExpr + ", ('g' || (x % 2))::SYMBOL FROM long_sequence(";
        execute(insertIntoD + "5)");
        final String selectSql = "SELECT d.g, sum(f.v) FROM f " + joinType + "JOIN d ON f.k = d.k GROUP BY d.g";
        assertQuery(selectSql)
                .noLeakCheck()
                .assertsPlanContaining("Async Hash Join Group By", "inputSwapped: false");

        final String expected = """
                g\tsum
                g0\t106
                g1\t121
                """;
        CopyExportRunnable statement = () -> runAndFetchCopyExportID(
                "COPY (" + selectSql + ") TO '" + fileName + "' WITH FORMAT PARQUET",
                sqlExecutionContext
        );
        Callable<Exception> callback = () -> {
            execute(insertIntoD + "16)");
            return null;
        };
        CopyExportRunnable test = () -> assertEventually(() -> {
            assertQuery("SELECT num_exported_files, status FROM \"sys.copy_export_log\" LIMIT -1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("num_exported_files\tstatus\n1\tfinished\n");
            assertQuery("SELECT * FROM read_parquet('" + exportRoot + File.separator + fileName + ".parquet') ORDER BY g")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
        testCopyExport(statement, test, callback);

        // A new compile of the same SELECT returns the rows that the export wrote.
        assertQuery(selectSql + " ORDER BY g")
                .noLeakCheck()
                .expectSize()
                .returns(expected);
    }

    private void assertEventually(TestUtils.EventualCode assertion) throws Exception {
        TestUtils.assertEventually(assertion, 5, exceptionTypesToCatch);
    }

    private void assertMyViewExportKeepsIdentity(String source, String fileName) throws Exception {
        CopyExportRunnable stmt = () ->
                runAndFetchCopyExportID("copy " + source + " to '" + fileName + "' with format parquet", sqlExecutionContext);

        CopyExportRunnable test = () ->
                assertEventually(() -> {
                    assertQuery("SELECT status FROM \"sys.copy_export_log\" LIMIT -1")
                            .noLeakCheck()
                            .expectSize()
                            .returns("status\nfinished\n");
                    // sym belongs to the view; the decoy table has a "decoy" column instead, so exporting
                    // it fails this read outright.
                    assertQuery("select sym, v from read_parquet('" + exportRoot + File.separator + fileName + ".parquet')")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    sym\tv
                                    BBB\t5.0
                                    """);
                });

        testCopyExport(stmt, test);
    }

    private void assertParquetExportOfConvertedColumn(String srcType, String srcValueExpr, String dstType, String expectedReadback) throws Exception {
        assertParquetExportOfConvertedColumn(srcType, srcValueExpr, dstType, expectedReadback, false);
    }

    private void assertParquetExportOfConvertedColumn(
            String srcType,
            String srcValueExpr,
            String dstType,
            String expectedReadback,
            boolean isMetadataCacheClearedBeforeCompile
    ) throws Exception {
        // Seed a WAL table, convert its single partition to parquet, then ALTER the column
        // type so the parquet partition carries a lazily-converted column. COPY (SELECT *)
        // detects the pending conversion and materializes it before export. Read the exported
        // file back via read_parquet (which reads the file as-is, with no lazy conversion) and
        // compare to the converted values the normal query path produces.
        execute("CREATE TABLE pt (s " + srcType + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO pt SELECT " + srcValueExpr + " AS s, " +
                "timestamp_sequence('2024-01-01T00:00:00.000000Z', 600_000_000) AS ts FROM long_sequence(6)");
        drainWalQueue();
        execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        drainWalQueue();
        execute("ALTER TABLE pt ALTER COLUMN s TYPE " + dstType);
        drainWalQueue();

        final TableToken tableToken = engine.getTableTokenIfExists("pt");
        CopyExportRunnable stmt = () -> {
            if (isMetadataCacheClearedBeforeCompile) {
                try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
                    metadataRW.clearCache();
                }
                try (MetadataCacheReader metadataRO = engine.getMetadataCache().readLock()) {
                    Assert.assertNull(metadataRO.getTable(tableToken));
                }
            }
            runAndFetchCopyExportID("COPY (SELECT * FROM pt) TO 'converted_col_export' WITH FORMAT parquet", sqlExecutionContext);
        };

        CopyExportRunnable test = () ->
                assertEventually(() -> {
                    assertQuery("SELECT status FROM \"" + configuration.getSystemTableNamePrefix() + "copy_export_log\" LIMIT -1")
                            .noLeakCheck()
                            .expectSize()
                            .returns("status\nfinished\n");
                    assertQuery("SELECT s, ts FROM read_parquet('" + exportRoot + File.separator + "converted_col_export.parquet')")
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns(expectedReadback);
                });

        testCopyExport(stmt, test);
    }

    /**
     * Exports {@code select} with COPY into a single file and checks the export log, the file's ts and x
     * columns in file order, and that the file declares no designated timestamp (no {@code .timestamp()}),
     * since its rows do not ascend. When the SELECT is deterministic, the whole file, BINARY payloads
     * included, must also match the SELECT run directly.
     */
    private void assertTempTableCopyExport(
            String select,
            String options,
            String fileName,
            String expectedTsAndX,
            boolean isDeterministic
    ) throws Exception {
        final String parquetPath = exportRoot + File.separator + fileName + ".parquet";
        CopyExportRunnable stmt = () -> runAndFetchCopyExportID(
                "COPY (" + select + ") TO '" + fileName + "' WITH FORMAT PARQUET" + options,
                sqlExecutionContext
        );
        CopyExportRunnable test = () -> assertEventually(() -> {
            assertQuery("SELECT export_path, num_exported_files, status, message FROM \"sys.copy_export_log\" LIMIT -1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("export_path\tnum_exported_files\tstatus\tmessage\n" + parquetPath + "\t1\tfinished\t\n");
            assertQuery("SELECT ts, x FROM read_parquet('" + parquetPath + "')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedTsAndX);
            if (isDeterministic) {
                assertParquetMatchesQuery(select, parquetPath);
            }
        });
        testCopyExport(stmt, test);
    }

    private void assertParquetHasNoDesignatedTimestamp(String parquetPath) throws SqlException {
        try (RecordCursorFactory factory = select("read_parquet('" + parquetPath + "')")) {
            Assert.assertEquals(-1, factory.getMetadata().getTimestampIndex());
        }
    }

    private void assertParquetRowGroupCount(String parquetPath, int expectedRowGroupCount) {
        final FilesFacade ff = configuration.getFilesFacade();
        long fd = -1;
        long addr = 0;
        long fileSize = 0;
        try (Path path = new Path(); ParquetFileDecoder decoder = new ParquetFileDecoder()) {
            path.of(parquetPath).$();
            fd = TableUtils.openRO(ff, path.$(), LogFactory.getLog(CopyExportTest.class));
            fileSize = ff.length(fd);
            addr = TableUtils.mapRO(ff, fd, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
            decoder.of(addr, fileSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            Assert.assertEquals(expectedRowGroupCount, decoder.metadata().getRowGroupCount());
        } finally {
            if (addr != 0) {
                ff.munmap(addr, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
            }
            if (fd != -1) {
                ff.close(fd);
            }
        }
    }

    /**
     * Creates {@code t (ts, x, b BINARY)} with 6 rows, ts = 2024-01-01 + 12h * (x - 1) and x = 1..6, so
     * ORDER BY ts DESC returns {@link #DESC_EXPORT_ROWS}.
     */
    private void createDescExportSource(String partitionByClause) throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, x LONG, b BINARY) TIMESTAMP(ts)" + partitionByClause);
        execute("INSERT INTO t SELECT timestamp_sequence('2024-01-01', 43_200_000_000L), x, rnd_bin(4, 4, 0) FROM long_sequence(6)");
    }

    /**
     * Creates tables {@code a} and {@code c (ts, x, b BINARY)}; each holds its row count at 12h steps from
     * its start, with x counting up from its first value.
     */
    private void createUnionExportSources(String aStart, long aFirstX, int aRows, String cStart, long cFirstX, int cRows) throws Exception {
        execute("CREATE TABLE a (ts TIMESTAMP, x LONG, b BINARY) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE c (ts TIMESTAMP, x LONG, b BINARY) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO a SELECT timestamp_sequence('" + aStart + "', 43_200_000_000L), x + " + (aFirstX - 1)
                + ", rnd_bin(4, 4, 0) FROM long_sequence(" + aRows + ")");
        execute("INSERT INTO c SELECT timestamp_sequence('" + cStart + "', 43_200_000_000L), x + " + (cFirstX - 1)
                + ", rnd_bin(4, 4, 0) FROM long_sequence(" + cRows + ")");
    }

    /**
     * A table {@code src}, which an unquoted {@code src ct} select text resolves to - the export that takes
     * that text reports success over THIS table's rows. Its columns differ from {@code "src ct"}'s, so the
     * parquet comparison names the confusion rather than just failing on values.
     */
    private void createDecoyTable() throws Exception {
        execute("CREATE TABLE src AS (SELECT 'decoy' s," +
                " timestamp_sequence('2024-01-01', 1_000_000L) ts FROM long_sequence(3))" +
                " TIMESTAMP(ts) PARTITION BY DAY");
    }

    private void createDecoyTableAndCompositeTableNeedingQuotes() throws Exception {
        createDecoyTable();
        createTableNeedingQuotes();
        makeFirstPartitionComposite();
    }

    private void createTableNeedingQuotes() throws Exception {
        execute("CREATE TABLE \"src ct\" AS (SELECT x::INT i," +
                " timestamp_sequence('2024-01-01', 1_000_000L) ts FROM long_sequence(2000))" +
                " TIMESTAMP(ts) PARTITION BY DAY WAL");
        // A later, plain day, so 2024-01-01 is never the active partition and the backfill is O3.
        execute("INSERT INTO \"src ct\" VALUES (999_999, '2024-01-03T00:00:00.000000Z')");
        drainWalQueue();
    }

    private void makeFirstPartitionComposite() throws Exception {
        // Lands only inside 2024-01-01 and makes it composite.
        execute("INSERT INTO \"src ct\" SELECT x::INT + 70_000 i," +
                " timestamp_sequence('2024-01-01T00:00:00.500000Z', 1_000_000L) ts FROM long_sequence(40)");
        drainWalQueue();
        try (TableReader reader = engine.getReader(engine.verifyTableName("src ct"))) {
            Assert.assertTrue("2024-01-01 must be composite for this test to mean anything",
                    reader.getTxFile().isPartitionComposite(0));
        }
        engine.releaseAllReaders();
    }

    private void assertParquetMatchesQuery(String query, String parquetPath) throws Exception {
        StringSink expectedSink = new StringSink();
        StringSink actualSink = new StringSink();
        TestUtils.printSql(engine, sqlExecutionContext, query, expectedSink);
        TestUtils.printSql(engine, sqlExecutionContext, "SELECT * FROM read_parquet('" + parquetPath + "')", actualSink);
        TestUtils.assertEquals(expectedSink, actualSink);
    }

    private boolean exportFileExists(String fileName) {
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path()) {
            path.of(exportRoot).concat(fileName).put(".parquet").$();
            return ff.exists(path.$());
        }
    }

    private void waitForActiveExport() throws Exception {
        // Wait for an export to be in the active state (running)
        TestUtils.assertEventually(() -> {
            long exportId = engine.getCopyExportContext().getActiveExportId();
            Assert.assertNotEquals("No active export found", -1L, exportId);
        }, 5, exceptionTypesToCatch);
    }

    @FunctionalInterface
    public interface CopyExportRunnable {
        void run() throws Exception;
    }

    private static final class ColumnRecordingSecurityContext extends AllowAllSecurityContext {
        final ObjList<CharSequence> selectColumns = new ObjList<>();
        volatile boolean isSelectDenied;

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            for (int i = 0, n = columnNames.size(); i < n; i++) {
                selectColumns.add(Chars.toString(columnNames.getQuick(i)));
            }
            if (isSelectDenied) {
                throw CairoException.nonCritical().put("permission denied [table=").put(tableToken.getTableName()).put(']');
            }
        }
    }

    static {
        exceptionTypesToCatch.add(SqlException.class);
        exceptionTypesToCatch.add(AssertionError.class);
    }

}
