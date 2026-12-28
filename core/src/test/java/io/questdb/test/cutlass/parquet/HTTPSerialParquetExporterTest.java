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

package io.questdb.test.cutlass.parquet;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cutlass.parquet.CopyExportRequestTask;
import io.questdb.cutlass.parquet.HTTPSerialParquetExporter;
import io.questdb.cutlass.parquet.HybridColumnMaterializer;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.cutlass.text.CopyExportContext;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.CreateTableOperationImpl;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.ParquetTestUtils;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class HTTPSerialParquetExporterTest extends AbstractCairoTest {

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // read_parquet() reads the exported files from the input root
        inputRoot = TestUtils.unchecked(() -> temp.newFolder("export").getAbsolutePath());
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_ROOT, inputRoot);
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testCursorExportKeepsSymbolMapWhileTableGrows() throws Exception {
        Overrides.assumeLegacyEngine("tests CURSOR_BASED HybridColumnMaterializer over legacy SymbolMapReader");
        // A slow client suspends a CURSOR_BASED export of a kept SYMBOL column between row groups, and a writer commits
        // rows with new symbols before the export resumes. The export holds its cursor, and the table reader with its
        // symbol map under it, so the file holds the rows and symbols of the query from before the insert.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE growing (sym SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO growing SELECT 's' || (x % 7), x, timestamp_sequence('2024-01-01', 60_000_000L) FROM long_sequence(50)");
            drainWalQueue();
            final String query = "SELECT g.sym, g.v FROM growing g CROSS JOIN long_sequence(1)";

            final CopyExportContext copyExportContext = engine.getCopyExportContext();
            final CopyExportContext.ExportTaskEntry entry = copyExportContext.assignExportEntry(
                    sqlExecutionContext.getSecurityContext(),
                    "growing table test",
                    "",
                    null,
                    CopyExportContext.CopyTrigger.HTTP
            );
            final AtomicInteger callbackCount = new AtomicInteger();
            final ByteArrayOutputStream fileBytes = new ByteArrayOutputStream();
            final TestExporter exporter = new TestExporter();
            RecordCursorFactory factory = null;
            RecordCursor cursor = null;
            HybridColumnMaterializer materializer = null;
            DirectLongList columnData = null;
            CopyExportRequestTask task = null;
            try {
                final ParquetExportMode expectedMode = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH
                        ? ParquetExportMode.BATCH_COLUMNS
                        : ParquetExportMode.CURSOR_BASED;
                factory = select(query);
                Assert.assertEquals(expectedMode, ParquetExportMode.determineExportMode(factory, false, sqlExecutionContext));
                cursor = factory.getCursor(sqlExecutionContext);
                materializer = new HybridColumnMaterializer();
                if (expectedMode == ParquetExportMode.BATCH_COLUMNS) {
                    materializer.setUpBatch((BatchRecordCursorFactory) ParquetExportMode.unwrapFactory(factory), cursor, ResultBatch.of(cursor), sqlExecutionContext.getMemoryTracker());
                } else {
                    materializer.setUp(factory.getMetadata(), cursor);
                }
                Assert.assertEquals(ColumnType.SYMBOL, materializer.getAdjustedMetadata().getColumnType(0));
                columnData = new DirectLongList(8, MemoryTag.NATIVE_PARQUET_EXPORTER);
                task = new CopyExportRequestTask();
                task.of(
                        entry,
                        null,
                        "growing",
                        "",
                        configuration.getParquetExportCompressionCodec(),
                        configuration.getParquetExportCompressionLevel(),
                        10,
                        configuration.getParquetExportDataPageSize(),
                        configuration.isParquetExportStatisticsEnabled(),
                        configuration.getParquetExportVersion(),
                        configuration.isParquetExportRawArrayEncoding(),
                        sqlExecutionContext.getNowTimestampType(),
                        sqlExecutionContext.getNow(sqlExecutionContext.getNowTimestampType()),
                        false,
                        null,
                        factory.getMetadata(),
                        (dataPtr, dataLen) -> {
                            if (callbackCount.getAndIncrement() == 0) {
                                // The client is slow to read the first row group: the export resends it later.
                                execute("INSERT INTO growing SELECT 'new' || x, 1_000 + x, timestamp_sequence('2024-01-03', 60_000_000L) FROM long_sequence(20)");
                                drainWalQueue();
                                throw PeerIsSlowToReadException.INSTANCE;
                            }
                            for (long i = 0; i < dataLen; i++) {
                                fileBytes.write(Unsafe.getByte(dataPtr + i));
                            }
                        },
                        expectedMode,
                        null,
                        null,
                        -1,
                        configuration.getParquetExportBloomFilterFpp(),
                        null
                );
                task.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                if (expectedMode == ParquetExportMode.BATCH_COLUMNS) {
                    task.getStreamPartitionParquetExporter().setUpBatch(materializer);
                } else {
                    task.getStreamPartitionParquetExporter().setUp(materializer.getAdjustedMetadata());
                }
                exporter.of(task);
                exporter.setExportMode(expectedMode);
                exporter.setupCursorBasedExport(cursor, materializer, columnData);
                cursor = null;

                Assert.assertThrows(PeerIsSlowToReadException.class, exporter::process);
                // the table must hold the new rows before the export resumes
                assertQuery("SELECT count() FROM growing")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n70\n");
                Assert.assertEquals(CopyExportRequestTask.Phase.SUCCESS, exporter.process());
                Assert.assertTrue("the export must write several row groups", callbackCount.get() > 2);
            } finally {
                exporter.clearExportResources();
                Misc.free(cursor);
                Misc.free(task);
                Misc.free(materializer);
                Misc.free(columnData);
                Misc.free(factory);
                copyExportContext.releaseEntry(entry);
            }

            final String parquetPath = inputRoot + File.separator + "growing.parquet";
            java.nio.file.Files.write(java.nio.file.Path.of(parquetPath), fileBytes.toByteArray());
            ParquetTestUtils.assertRowGroupCount(parquetPath, configuration.getFilesFacade(), 5);
            ParquetTestUtils.assertColumnTypes(parquetPath, configuration.getFilesFacade(), ColumnType.SYMBOL, 0);
            // the rows of the first insert: sym is 's' || (x % 7) and v is x, for x of 1 to 50
            final StringBuilder expectedRows = new StringBuilder("sym\tv\n");
            for (int x = 1; x <= 50; x++) {
                expectedRows.append('s').append(x % 7).append('\t').append(x).append('\n');
            }
            assertQuery("SELECT * FROM read_parquet('" + parquetPath + "')")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedRows);
        });
    }

    @Test
    public void testBatchCompletionRetainsTotalRowsAfterCallbackResume() throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            assertCompletionRetainsTotalRowsAfterCallbackResume(ParquetExportMode.BATCH_COLUMNS);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    @Test
    public void testHybridCompletionRetainsTotalRowsAfterCallbackResume() throws Exception {
        assertCompletionRetainsTotalRowsAfterCallbackResume(ParquetExportMode.CURSOR_BASED);
    }

    private void assertCompletionRetainsTotalRowsAfterCallbackResume(ParquetExportMode mode) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hybrid_progress AS (SELECT x FROM long_sequence(3))");
            final CopyExportContext copyExportContext = engine.getCopyExportContext();
            final CopyExportContext.ExportTaskEntry entry = copyExportContext.assignExportEntry(
                    sqlExecutionContext.getSecurityContext(),
                    "hybrid progress test",
                    "",
                    null,
                    CopyExportContext.CopyTrigger.HTTP
            );
            final long copyId = entry.getId();
            final AtomicInteger callbackCount = new AtomicInteger();
            final LogCapture capture = new LogCapture();
            final TestExporter exporter = new TestExporter();
            RecordCursorFactory factory = null;
            RecordCursor cursor = null;
            HybridColumnMaterializer materializer = null;
            DirectLongList columnData = null;
            CopyExportRequestTask task = null;
            try {
                factory = select("hybrid_progress");
                cursor = factory.getCursor(sqlExecutionContext);
                materializer = new HybridColumnMaterializer();
                if (mode == ParquetExportMode.BATCH_COLUMNS) {
                    materializer.setUpBatch((BatchRecordCursorFactory) ParquetExportMode.unwrapFactory(factory), cursor, ResultBatch.of(cursor), sqlExecutionContext.getMemoryTracker());
                } else {
                    materializer.setUp(factory.getMetadata(), cursor);
                }
                columnData = new DirectLongList(8, MemoryTag.NATIVE_PARQUET_EXPORTER);
                task = new CopyExportRequestTask();
                task.of(
                        entry,
                        null,
                        "hybrid_progress",
                        "",
                        configuration.getParquetExportCompressionCodec(),
                        configuration.getParquetExportCompressionLevel(),
                        mode == ParquetExportMode.BATCH_COLUMNS ? 2 : configuration.getParquetExportRowGroupSize(),
                        configuration.getParquetExportDataPageSize(),
                        configuration.isParquetExportStatisticsEnabled(),
                        configuration.getParquetExportVersion(),
                        configuration.isParquetExportRawArrayEncoding(),
                        sqlExecutionContext.getNowTimestampType(),
                        sqlExecutionContext.getNow(sqlExecutionContext.getNowTimestampType()),
                        false,
                        null,
                        factory.getMetadata(),
                        (dataPtr, dataLen) -> {
                            if (callbackCount.getAndIncrement() == 0) {
                                throw PeerIsSlowToReadException.INSTANCE;
                            }
                        },
                        mode,
                        null,
                        null,
                        -1,
                        configuration.getParquetExportBloomFilterFpp(),
                        null
                );
                task.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                if (mode == ParquetExportMode.BATCH_COLUMNS) {
                    task.getStreamPartitionParquetExporter().setUpBatch(materializer);
                } else {
                    task.getStreamPartitionParquetExporter().setUp(materializer.getAdjustedMetadata());
                }
                exporter.of(task);
                exporter.setExportMode(mode);
                exporter.setupCursorBasedExport(cursor, materializer, columnData);
                cursor = null;

                capture.start();
                Assert.assertThrows(PeerIsSlowToReadException.class, exporter::process);
                Assert.assertEquals(CopyExportRequestTask.Phase.SUCCESS, exporter.process());
                // The log writer thread appends a record to the capture char by char,
                // so wait for the closing bracket of the line before asserting on its tail.
                capture.waitForRegex("hybrid stream export completed \\[id=[^,]+, totalRows=\\d+\\]");
                capture.assertLogged(", totalRows=3]");

                final CopyExportContext.ExportTaskData progress = new CopyExportContext.ExportTaskData();
                Assert.assertTrue(copyExportContext.getAndCopyEntry(copyId, progress));
                Assert.assertEquals(3, progress.getStreamingSendRowCount());
                Assert.assertTrue("callback must resume after suspension", callbackCount.get() > 1);
            } finally {
                capture.stop();
                exporter.clearExportResources();
                Misc.free(cursor);
                Misc.free(task);
                Misc.free(materializer);
                Misc.free(columnData);
                Misc.free(factory);
                copyExportContext.releaseEntry(entry);
            }
        });
    }

    @Test
    public void testTempTableDroppedOnceOnDisconnectAfterBackpressure() throws Exception {
        assertMemoryLeak(() -> assertTempTableOwnerLifecycle(true));
    }

    @Test
    public void testTempTableOfExplicitReadsFailsToOpenAndExportsAgain() throws Exception {
        // the export reads the frames of its temp table, which explicit reads have none of, so that it maps that table
        // alone: a failure to open it leaves the context's later plans reading explicitly, and drops the table; the
        // compile restores the request of its caller
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        assertMemoryLeak(() -> {
            final String tempTable = "temp_export_failing";
            final AtomicBoolean isFailing = new AtomicBoolean(true);
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (isFailing.get() && Utf8s.containsAscii(name, tempTable) && Utf8s.endsWithAscii(name, TableUtils.TXN_FILE_NAME)) {
                        return -1;
                    }
                    return super.openRO(name);
                }
            };
            execute("CREATE TABLE stored_bin AS (SELECT x, rnd_bin(1, 8, 2) b FROM long_sequence(5))");
            // a BINARY column, which only the frames of a scan pass on, makes the export materialize a temp table
            final String selectSql = "SELECT x, b FROM stored_bin";
            final SqlExecutionContextImpl parentExecutionContext = (SqlExecutionContextImpl) sqlExecutionContext;
            final CopyExportContext copyExportContext = engine.getCopyExportContext();
            final QueryEngine previousEngine = parentExecutionContext.getQueryEngine();
            parentExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory selectFactory = select(selectSql)) {
                Assert.assertEquals(ParquetExportMode.TEMP_TABLE, ParquetExportMode.determineExportMode(selectFactory, false, parentExecutionContext));
                final AtomicLong exportedBytes = new AtomicLong();
                for (int i = 0; i < 2; i++) {
                    final CopyExportContext.ExportTaskEntry entry = copyExportContext.assignExportEntry(
                            parentExecutionContext.getSecurityContext(),
                            "COPY (" + selectSql + ") TO 'ignored'",
                            "",
                            null,
                            CopyExportContext.CopyTrigger.HTTP
                    );
                    final TempTableProbeExporter exporter = new TempTableProbeExporter(parentExecutionContext);
                    final CopyExportRequestTask task = new CopyExportRequestTask();
                    // the request for page frames of the caller, which the export restores: none, then that of an
                    // enclosing compile
                    final boolean isCallerPageFrameRead = i == 1;
                    parentExecutionContext.setPageFrameRead(isCallerPageFrameRead);
                    try {
                        ofTempTable(task, entry, selectFactory, selectSql, tempTable, (dataPtr, dataLen) -> exportedBytes.addAndGet(dataLen));
                        task.setMemoryTracker(parentExecutionContext.getMemoryTracker());
                        exporter.of(task);
                        exporter.setExportMode(ParquetExportMode.TEMP_TABLE);
                        if (i == 0) {
                            // the compile of the temp table's read fails as it opens the table
                            final SqlException e = Assert.assertThrows(SqlException.class, exporter::process);
                            TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
                            Assert.assertEquals(0, exportedBytes.get());
                            isFailing.set(false);
                        } else {
                            Assert.assertEquals(CopyExportRequestTask.Phase.SUCCESS, exporter.process());
                            Assert.assertTrue(exportedBytes.get() > 0);
                        }
                        Assert.assertEquals(1, exporter.dropCount);
                        Assert.assertNull(engine.getTableTokenIfExists(tempTable));
                    } finally {
                        try {
                            exporter.clearExportResources();
                        } finally {
                            task.close();
                            copyExportContext.releaseEntry(entry);
                        }
                    }
                    Assert.assertEquals(isCallerPageFrameRead, parentExecutionContext.isPageFrameRead());
                    parentExecutionContext.setPageFrameRead(false);
                    try (RecordCursorFactory factory = select(selectSql)) {
                        Assert.assertFalse(((BatchRecordCursorFactory) ParquetExportMode.unwrapFactory(factory)).hasFrameRows());
                    }
                }
            } finally {
                parentExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTempTableReusesProtocolQueryOwner() throws Exception {
        assertMemoryLeak(() -> assertTempTableOwnerLifecycle(false));
    }

    @Test
    public void testTimerForwardingUsesOnlyLiveExportModeOwner() throws Exception {
        assertMemoryLeak(() -> {
            final ProbeTask task = new ProbeTask();
            final TestExporter exporter = new TestExporter();
            final TimerProbePageFrameCursor pageFrameBackedCursor = new TimerProbePageFrameCursor();
            final TimerProbePageFrameCursor tempTableCursor = new TimerProbePageFrameCursor();
            try {
                task.pageFrameCursor = tempTableCursor;
                exporter.setTask(task);
                exporter.setExportMode(ParquetExportMode.PAGE_FRAME_BACKED);
                exporter.setupPageFrameBackedExport(pageFrameBackedCursor, null, null);
                exporter.suspendCursorTimer();
                Assert.assertEquals(1, pageFrameBackedCursor.suspendCount);
                Assert.assertEquals(0, pageFrameBackedCursor.resumeCount);
                exporter.resumeCursorTimer();
                Assert.assertEquals(1, pageFrameBackedCursor.suspendCount);
                Assert.assertEquals(1, pageFrameBackedCursor.resumeCount);
                Assert.assertEquals("PAGE_FRAME_BACKED must use its streaming cursor only", 0, tempTableCursor.suspendCount);
                Assert.assertEquals("PAGE_FRAME_BACKED must use its streaming cursor only", 0, tempTableCursor.resumeCount);

                exporter.clearExportResources();
                Assert.assertEquals(1, pageFrameBackedCursor.closeCount);

                exporter.suspendCursorTimer();
                exporter.resumeCursorTimer();
                Assert.assertEquals(
                        "cleared PAGE_FRAME_BACKED owner must not receive timer calls",
                        0,
                        pageFrameBackedCursor.staleTimerCallCount
                );

                exporter.setExportMode(ParquetExportMode.TEMP_TABLE);
                exporter.suspendCursorTimer();
                exporter.resumeCursorTimer();
                Assert.assertEquals(1, tempTableCursor.suspendCount);
                Assert.assertEquals(1, tempTableCursor.resumeCount);

                exporter.clearExportResources();
                exporter.suspendCursorTimer();
                exporter.resumeCursorTimer();
                Assert.assertEquals("cleared exporter must stop forwarding", 1, tempTableCursor.suspendCount);
                Assert.assertEquals("cleared exporter must stop forwarding", 1, tempTableCursor.resumeCount);
            } finally {
                exporter.clearExportResources();
                pageFrameBackedCursor.close();
                tempTableCursor.close();
                task.close();
            }
        });
    }

    private void assertTempTableOwnerLifecycle(boolean disconnectAfterBackpressure) throws Exception {
        final String sourceTable = "temp_export_source";
        final String tempTable = "temp_export_materialized";
        final String selectSql = "SELECT x FROM " + sourceTable;
        execute("CREATE TABLE " + sourceTable + " AS (SELECT x FROM long_sequence(3))");

        final CopyExportContext copyExportContext = engine.getCopyExportContext();
        final CopyExportContext.ExportTaskEntry entry = copyExportContext.assignExportEntry(
                sqlExecutionContext.getSecurityContext(),
                "COPY (" + selectSql + ") TO 'ignored'",
                "",
                null,
                CopyExportContext.CopyTrigger.HTTP
        );
        final CopyExportRequestTask task = new CopyExportRequestTask();
        final QueryRegistry queryRegistry = engine.getQueryRegistry();
        final SqlExecutionContextImpl parentExecutionContext = (SqlExecutionContextImpl) sqlExecutionContext;
        final TempTableProbeExporter exporter = new TempTableProbeExporter(parentExecutionContext);
        final AtomicInteger callbackCount = new AtomicInteger();
        long ownerId = -1;
        try (RecordCursorFactory selectFactory = select(selectSql)) {
            ofTempTable(task, entry, selectFactory, selectSql, tempTable, (dataPtr, dataLen) -> {
                if (callbackCount.getAndIncrement() == 0) {
                    throw PeerIsSlowToReadException.INSTANCE;
                }
            });

            final AtomicInteger registrationCount = new AtomicInteger();
            queryRegistry.setListener((query, queryId, context) -> {
                if ("<PENDING>".contentEquals(query) && registrationCount.incrementAndGet() > 1) {
                    throw new AssertionError("TEMP_TABLE export attempted a second query admission");
                }
            });
            ownerId = queryRegistry.registerOwner(entry.getSqlText(), parentExecutionContext);
            Assert.assertEquals(ownerId, parentExecutionContext.getQueryRegistryOwnerId());
            final MemoryTracker ownerMemoryTracker = parentExecutionContext.getMemoryTracker();
            final SecurityContext ownerSecurityContext = parentExecutionContext.getSecurityContext();
            task.setMemoryTracker(ownerMemoryTracker);
            exporter.of(task);
            exporter.setExportMode(ParquetExportMode.TEMP_TABLE);

            Assert.assertThrows(PeerIsSlowToReadException.class, exporter::process);
            if (disconnectAfterBackpressure) {
                exporter.clearExportResources();
                exporter.clearExportResources();
                Assert.assertEquals("disconnect must not resume the response callback", 1, callbackCount.get());
            } else {
                Assert.assertEquals(CopyExportRequestTask.Phase.SUCCESS, exporter.process());
                Assert.assertTrue("export must resume after client backpressure", callbackCount.get() > 1);
            }
            Assert.assertEquals("all nested SELECT work must retain the single protocol owner", 1, registrationCount.get());
            Assert.assertEquals("materialized temporary table must be dropped exactly once", 1, exporter.dropCount);
            Assert.assertNull("temporary table cursor must be released", task.getPageFrameCursor());
            Assert.assertNull(engine.getTableTokenIfExists(tempTable));
            Assert.assertEquals(ownerId, parentExecutionContext.getQueryRegistryOwnerId());
            Assert.assertSame(ownerMemoryTracker, parentExecutionContext.getMemoryTracker());
            Assert.assertSame(ownerSecurityContext, parentExecutionContext.getSecurityContext());
        } finally {
            queryRegistry.setListener(null);
            try {
                exporter.clearExportResources();
            } finally {
                try {
                    task.close();
                } finally {
                    if (ownerId > -1) {
                        queryRegistry.unregister(ownerId, parentExecutionContext);
                        Assert.assertEquals(-1, parentExecutionContext.getQueryRegistryOwnerId());
                    }
                    copyExportContext.releaseEntry(entry);
                }
            }
        }
    }

    /**
     * Sets {@code task} up to export the rows of {@code selectSql}, which {@code selectFactory} compiles, through temp
     * table {@code tempTable}, writing the Parquet bytes to {@code writeCallback}.
     */
    private static void ofTempTable(CopyExportRequestTask task, CopyExportContext.ExportTaskEntry entry, RecordCursorFactory selectFactory,
                                    String selectSql, String tempTable, CopyExportRequestTask.StreamWriteParquetCallBack writeCallback) throws SqlException {
        final CreateTableOperationImpl createOp = new CreateTableOperationImpl(
                selectSql,
                tempTable,
                PartitionBy.NONE,
                false,
                configuration.getDefaultSymbolCapacity(),
                entry.getSqlText().toString(),
                false
        );
        createOp.setBatchSize(configuration.getParquetExportBatchSize());
        createOp.setTableKind(TableUtils.TABLE_KIND_TEMP_PARQUET_EXPORT);
        createOp.validateAndUpdateMetadataFromSelect(
                selectFactory.getMetadata(),
                selectFactory.getScanDirection(),
                configuration.getMaxFileNameLength()
        );
        task.of(
                entry,
                createOp,
                tempTable,
                "",
                configuration.getParquetExportCompressionCodec(),
                configuration.getParquetExportCompressionLevel(),
                configuration.getParquetExportRowGroupSize(),
                configuration.getParquetExportDataPageSize(),
                configuration.isParquetExportStatisticsEnabled(),
                configuration.getParquetExportVersion(),
                configuration.isParquetExportRawArrayEncoding(),
                sqlExecutionContext.getNowTimestampType(),
                sqlExecutionContext.getNow(sqlExecutionContext.getNowTimestampType()),
                false,
                null,
                selectFactory.getMetadata(),
                writeCallback,
                ParquetExportMode.TEMP_TABLE,
                selectSql,
                null,
                -1,
                configuration.getParquetExportBloomFilterFpp(),
                null
        );
    }

    private static final class ProbeTask extends CopyExportRequestTask {
        private PageFrameCursor pageFrameCursor;

        @Override
        public @Nullable PageFrameCursor getPageFrameCursor() {
            return pageFrameCursor;
        }
    }

    private static final class TempTableProbeExporter extends HTTPSerialParquetExporter {
        private int dropCount;

        private TempTableProbeExporter(SqlExecutionContextImpl parentExecutionContext) {
            super(engine, parentExecutionContext);
        }

        @Override
        protected void dropTempTable(CopyExportContext.ExportTaskEntry entry, CharSequence tempTableName, TableToken tableToken) {
            dropCount++;
            super.dropTempTable(entry, tempTableName, tableToken);
        }
    }

    private static final class TestExporter extends HTTPSerialParquetExporter {
        private TestExporter() {
            super(engine, (SqlExecutionContextImpl) HTTPSerialParquetExporterTest.sqlExecutionContext);
        }

        private void setTask(CopyExportRequestTask task) {
            this.task = task;
        }
    }

    private static final class TimerProbePageFrameCursor implements PageFrameCursor {
        private int closeCount;
        private boolean isClosed;
        private int resumeCount;
        private int staleTimerCallCount;
        private int suspendCount;

        @Override
        public void calculateSize(RecordCursor.Counter counter) {
        }

        @Override
        public void close() {
            if (!isClosed) {
                closeCount++;
                isClosed = true;
            }
        }

        @Override
        public ColumnMapping getColumnMapping() {
            return null;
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
        public boolean isExternal() {
            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public @Nullable PageFrame next(long skipTarget) {
            return null;
        }

        @Override
        public void resumeTimer() {
            resumeCount++;
            if (isClosed) {
                staleTimerCallCount++;
            }
        }

        @Override
        public long size() {
            return 0;
        }

        @Override
        public boolean supportsSizeCalculation() {
            return true;
        }

        @Override
        public void suspendTimer() {
            suspendCount++;
            if (isClosed) {
                staleTimerCallCount++;
            }
        }

        @Override
        public void toTop() {
        }
    }
}
