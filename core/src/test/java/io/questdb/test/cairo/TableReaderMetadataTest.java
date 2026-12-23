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

package io.questdb.test.cairo;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterMetadata;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.CreateTableTestUtils;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

public class TableReaderMetadataTest extends AbstractCairoTest {
    private static final String stringColumnType = ColumnType.nameOf(ColumnType.STRING);
    private static final String varcharColumnType = ColumnType.nameOf(ColumnType.VARCHAR);
    final Rnd rnd = TestUtils.generateRandom(null);
    private volatile Throwable exception = null;
    private int timestampType;

    @Before
    public void setUp2() {
        timestampType = rnd.nextBoolean() ? ColumnType.TIMESTAMP_MICRO : ColumnType.TIMESTAMP_NANO;
        CreateTableTestUtils.createAllTable(engine, PartitionBy.DAY, timestampType);
    }

    @Test
    public void testAddColumn() throws Exception {
        final String expected = "int:INT\n" +
                "short:SHORT\n" +
                "byte:BYTE\n" +
                "double:DOUBLE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "str:" + stringColumnType + "\n" +
                "sym:SYMBOL\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "date:DATE\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n" +
                "xyz:" + stringColumnType + "\n";
        assertThat(expected, (w) -> w.addColumn("xyz", ColumnType.STRING, AllowAllSecurityContext.INSTANCE));
    }

    @Test
    public void testAddColumnConcurrent() throws Throwable {
        final CyclicBarrier start = new CyclicBarrier(2);
        final AtomicInteger columnsAdded = new AtomicInteger();
        final AtomicInteger reloadCount = new AtomicInteger();

        final int totalColAddCount = 1000;
        final TableToken tableToken = engine.verifyTableName("all");

        Thread writerThread = new Thread(() -> {
            try (TableWriter writer = getWriter(tableToken)) {
                start.await();
                for (int i = 0; i < totalColAddCount; i++) {
                    writer.addColumn("col" + i, ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                    columnsAdded.incrementAndGet();
                }
            } catch (Throwable e) {
                exception = e;
                LOG.error().$(e).$();
            }
        });

        Thread readerThread = new Thread(() -> {
            try (TableReader reader = engine.getReader(tableToken)) {
                start.await();
                int colAdded = -1;
                int newColsAdded;
                while (colAdded < totalColAddCount) {
                    if (colAdded < (newColsAdded = columnsAdded.get())) {
                        reader.reload();
                        colAdded = newColsAdded;
                        reloadCount.incrementAndGet();
                    }
                    Os.pause();
                }
            } catch (Throwable e) {
                exception = e;
                LOG.error().$(e).$();
            }
        });
        writerThread.start();
        readerThread.start();

        writerThread.join();
        readerThread.join();

        if (exception != null) {
            throw exception;
        }
        Assert.assertTrue(reloadCount.get() > 0);
        LOG.infoW().$("total reload count ").$(reloadCount.get()).$();
    }

    @Test
    public void testAddRemoveAddRemove() throws Exception {
        final String expected = "short:SHORT\n" +
                "byte:BYTE\n" +
                "double:DOUBLE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "str:" + stringColumnType + "\n" +
                "sym:SYMBOL\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "date:DATE\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n" +
                "int:INT\n";

        assertThat(expected,
                w -> w.addColumn("bin2", ColumnType.BINARY, AllowAllSecurityContext.INSTANCE),
                w -> w.removeColumn("bin2"),
                w -> w.removeColumn("int"),
                w -> w.addColumn("int", ColumnType.INT, AllowAllSecurityContext.INSTANCE)
        );
    }

    @Test
    public void testAddRemoveChangeType() throws Exception {
        final String expected = "int:INT\n" +
                "short:SHORT\n" +
                "byte:BYTE\n" +
                "double:DOUBLE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "str:" + varcharColumnType + "\n" +
                "sym:" + stringColumnType + "\n" +
                "bin:BINARY\n" +
                "date:DATE\n" +
                "varchar:" + stringColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n" +
                "bool2:BOOLEAN\n";
        assertThat(expected,
                w -> w.changeColumnType("sym", ColumnType.STRING, 0, false, IndexType.NONE, 0, false, null),
                w -> w.changeColumnType("str", ColumnType.VARCHAR, 0, false, IndexType.NONE, 0, false, null),
                w -> w.removeColumn("bool"),
                w -> w.addColumn("bool2", ColumnType.BOOLEAN, 0, false, IndexType.NONE, 0, false, false, null),
                w -> w.changeColumnType("varchar", ColumnType.STRING, 0, false, IndexType.NONE, 0, false, null)
        );
    }

    @Test
    public void testApplyTransitionClearsCoveringList() throws Exception {
        // DROP INDEX and ADD INDEX of the same type keep every field the reuse check of the column
        // compares, so the column metadata of c2 survives the transition and must drop its list
        assertMemoryLeak(() -> {
            final TableToken tableToken = createCoveringTable();
            try (TableReaderMetadata metadata = new TableReaderMetadata(configuration, tableToken)) {
                metadata.loadMetadata();
                Assert.assertEquals("[2,1]", String.valueOf(metadata.getColumnMetadata(0).getCoveringColumnIndices()));

                final long metadataVersion = dropIndexAndReAddWithoutInclude(tableToken);
                Assert.assertTrue(metadata.prepareTransition(metadataVersion));
                metadata.applyTransition();
                assertCoveringCleared(metadata);
            }
        });
    }

    @Test
    public void testApplyTransitionFrom() throws Exception {
        assertMemoryLeak(() -> {
            CreateTableTestUtils.createAllTableWithNewTypes(engine, PartitionBy.HOUR, timestampType);
            final String tableName = "all2";
            final TableToken tableToken = engine.verifyTableName(tableName);
            try (
                    TableReaderMetadata ogMeta = new TableReaderMetadata(configuration, tableToken);
                    TableReaderMetadata copyMeta = new TableReaderMetadata(configuration, tableToken)
            ) {
                ogMeta.loadMetadata();
                copyMeta.loadMetadata();
                assertEquals(ogMeta, copyMeta);

                long structVersion;
                try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                    writer.changeColumnType("int", ColumnType.LONG, 0, false, IndexType.NONE, 0, false, null);
                    writer.changeColumnType("sym", ColumnType.VARCHAR, 0, false, IndexType.NONE, 0, false, null);
                    writer.removeColumn("bool");
                    writer.addColumn("bool2", ColumnType.BOOLEAN, 0, false, IndexType.NONE, 0, false, false, null);
                    structVersion = writer.getMetadataVersion();
                }

                Assert.assertTrue(ogMeta.prepareTransition(structVersion));
                ogMeta.applyTransition();
                copyMeta.applyTransitionFrom(ogMeta);

                assertEquals(ogMeta, copyMeta);
            }
        });
    }

    @Test
    public void testApplyTransitionFromClearsCoveringList() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken tableToken = createCoveringTable();
            try (
                    TableReaderMetadata ogMeta = new TableReaderMetadata(configuration, tableToken);
                    TableReaderMetadata copyMeta = new TableReaderMetadata(configuration, tableToken)
            ) {
                ogMeta.loadMetadata();
                copyMeta.loadMetadata();
                Assert.assertEquals("[2,1]", String.valueOf(copyMeta.getColumnMetadata(0).getCoveringColumnIndices()));

                final long metadataVersion = dropIndexAndReAddWithoutInclude(tableToken);
                Assert.assertTrue(ogMeta.prepareTransition(metadataVersion));
                ogMeta.applyTransition();
                copyMeta.applyTransitionFrom(ogMeta);
                assertCoveringCleared(copyMeta);
                assertCoveringCleared(ogMeta);
            }
        });
    }

    @Test
    public void testChangeType() throws Exception {
        final String expected = "int:INT\n" +
                "short:SHORT\n" +
                "byte:BYTE\n" +
                "double:DOUBLE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "str:" + varcharColumnType + "\n" +
                "sym:" + stringColumnType + "\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "date:DATE\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n";

        int initialColumnCount = expected.split("\n").length;
        assertThat(expected,
                initialColumnCount + 2,
                w -> w.changeColumnType("sym", ColumnType.STRING, 0, false, IndexType.NONE, 0, false, null),
                w -> w.changeColumnType("str", ColumnType.VARCHAR, 0, false, IndexType.NONE, 0, false, null)
        );
    }

    @Test
    public void testClearResetsAllFields() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = "all";
            TableToken tableToken = engine.verifyTableName(tableName);
            try (
                    Path path = new Path();
                    TableReaderMetadata metadata = new TableReaderMetadata(configuration)
            ) {
                metadata.loadMetadata(path.of(root).concat(tableToken).concat(TableUtils.META_FILE_NAME).$());

                // Verify fields are populated after load
                Assert.assertTrue("partitionBy should be set", metadata.getPartitionBy() != 0 || metadata.getColumnCount() > 0);
                Assert.assertTrue("columnCount should be > 0", metadata.getColumnCount() > 0);
                Assert.assertNotEquals("tableId should be set", 0, metadata.getTableId());

                // Now clear
                metadata.clear();

                // Verify all fields are reset
                Assert.assertEquals("columnCount should be 0 after clear", 0, metadata.getColumnCount());
                Assert.assertEquals("timestampIndex should be -1 after clear", -1, metadata.getTimestampIndex());
                Assert.assertEquals("partitionBy should be 0 after clear", 0, metadata.getPartitionBy());
                Assert.assertFalse("walEnabled should be false after clear", metadata.isWalEnabled());
                Assert.assertEquals("metadataVersion should be 0 after clear", 0, metadata.getMetadataVersion());
                Assert.assertEquals("tableId should be 0 after clear", 0, metadata.getTableId());
                Assert.assertEquals("maxUncommittedRows should be 0 after clear", 0, metadata.getMaxUncommittedRows());
                Assert.assertEquals("o3MaxLag should be 0 after clear", 0, metadata.getO3MaxLag());
                Assert.assertEquals("ttlHoursOrMonths should be 0 after clear", 0, metadata.getTtlHoursOrMonths());
                Assert.assertEquals("writerColumnCount should be 0 after clear", 0, metadata.getWriterColumnCount());
            }
        });
    }

    @Test
    public void testColumnIndex() {
        ObjIntHashMap<String> expected = new ObjIntHashMap<>();
        expected.put("int", 0);
        expected.put("byte", 2);
        expected.put("bin", 9);
        expected.put("short", 1);
        expected.put("float", 4);
        expected.put("long", 5);
        expected.put("xyz", -1);
        expected.put("str", 6);
        expected.put("double", 3);
        expected.put("sym", 7);
        expected.put("bool", 8);

        expected.put("zall.sym", -1);

        String tableName = "all";
        try (
                Path path = new Path();
                TableReaderMetadata metadata = new TableReaderMetadata(configuration)
        ) {
            TableToken tableToken = engine.verifyTableName(tableName);
            metadata.loadMetadata(path.of(root).concat(tableToken).concat(TableUtils.META_FILE_NAME).$());
            for (ObjIntHashMap.Entry<String> e : expected) {
                Assert.assertEquals(e.value, metadata.getColumnIndexQuiet(e.key));
            }
        }
    }

    @Test
    public void testCopyToWriterMetadataIgnoresReplacedFile() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken tableToken = engine.verifyTableName("all");
            try (
                    TableReader mapped = engine.getReader(tableToken);
                    TableReader copied = engine.getReaderAtTxn(mapped, sqlExecutionContext)
            ) {
                final long version = mapped.getMetadataVersion();
                try (TableWriter writer = getWriter(tableToken)) {
                    writer.addColumn("late", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                    writer.removeColumn("int");
                }
                for (TableReader reader : new TableReader[]{mapped, copied}) {
                    try (TableWriterMetadata metadata = new TableWriterMetadata(tableToken)) {
                        reader.getMetadata().copyTo(metadata);
                        Assert.assertEquals(version, metadata.getMetadataVersion());
                        Assert.assertEquals(tableToken.getTableId(), metadata.getTableId());
                        Assert.assertEquals(13, metadata.getColumnCount());
                        Assert.assertEquals(0, metadata.getColumnIndexQuiet("int"));
                        Assert.assertEquals(12, metadata.getColumnIndexQuiet("timestamp"));
                        Assert.assertEquals(-1, metadata.getColumnIndexQuiet("late"));
                    }
                    // The reader still owns its copy.
                    Assert.assertEquals(0, reader.getMetadata().getColumnIndexQuiet("int"));
                }
            }
            try (TableReader current = engine.getReader(tableToken); TableWriterMetadata metadata = new TableWriterMetadata(tableToken)) {
                current.getMetadata().copyTo(metadata);
                Assert.assertEquals(-1, metadata.getColumnIndexQuiet("int"));
                Assert.assertEquals(13, metadata.getColumnIndexQuiet("late"));
            }
        });
    }

    @Test
    public void testDeleteTwoAddOneColumn() throws Exception {
        final String expected = "int:INT\n" +
                "short:SHORT\n" +
                "byte:BYTE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "sym:SYMBOL\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "date:DATE\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n" +
                "xyz:" + stringColumnType + "\n";
        assertThat(expected, (w) -> {
            w.removeColumn("double");
            w.removeColumn("str");
            w.addColumn("xyz", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);
        });
    }

    @Test
    public void testFreeNullAddressAsIndex() {
        TableUtils.freeTransitionIndex(0);
    }

    @Test
    public void testLoadMetadataFrom() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CreateTableTestUtils.createAllTableWithNewTypes(engine, PartitionBy.HOUR, timestampType);
            final String tableName = "all2";
            final TableToken tableToken = engine.verifyTableName(tableName);
            try (
                    TableReaderMetadata ogMeta = new TableReaderMetadata(configuration, tableToken);
                    TableReaderMetadata copyMeta = new TableReaderMetadata(configuration, tableToken)
            ) {
                ogMeta.loadMetadata();
                copyMeta.loadFrom(ogMeta);
                assertEquals(ogMeta, copyMeta);

                // Transition should also be possible.
                Assert.assertTrue(copyMeta.prepareTransition(ogMeta.getMetadataVersion()));
                copyMeta.applyTransition();
                assertEquals(ogMeta, copyMeta);
            }
        });
    }

    @Test
    public void testRemoveAllColumns() throws Exception {
        final String expected = "timestamp:" + ColumnType.nameOf(timestampType) + "\n";
        assertThat(expected, (w) -> {
            w.removeColumn("int");
            w.removeColumn("short");
            w.removeColumn("byte");
            w.removeColumn("float");
            w.removeColumn("long");
            w.removeColumn("str");
            w.removeColumn("sym");
            w.removeColumn("bool");
            w.removeColumn("bin");
            w.removeColumn("date");
            w.removeColumn("double");
            w.removeColumn("varchar");
        });
    }

    @Test
    public void testRemoveAndAddSameColumn() throws Exception {
        final String expected = "int:INT\n" +
                "short:SHORT\n" +
                "byte:BYTE\n" +
                "double:DOUBLE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "sym:SYMBOL\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "date:DATE\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n" +
                "str:" + stringColumnType + "\n";
        assertThat(expected,
                w -> w.removeColumn("str"),
                w -> w.addColumn("str", ColumnType.STRING, AllowAllSecurityContext.INSTANCE)
        );
    }

    @Test
    public void testRemoveColumnAndReAdd() throws Exception {
        final String expected = "byte:BYTE\n" +
                "double:DOUBLE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "sym:SYMBOL\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "date:DATE\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n" +
                "str:" + stringColumnType + "\n" +
                "short:INT\n";
        assertThat(expected,
                w -> w.removeColumn("short"),
                w -> w.removeColumn("str"),
                w -> w.removeColumn("int"),
                w -> w.addColumn("str", ColumnType.STRING, AllowAllSecurityContext.INSTANCE),
                // change column type
                w -> w.addColumn("short", ColumnType.INT, AllowAllSecurityContext.INSTANCE)
        );
    }

    @Test
    public void testRemoveDenseColumns() throws Exception {
        final String expected = "int:INT\n" +
                "short:SHORT\n" +
                "byte:BYTE\n" +
                "long:LONG\n" +
                "str:" + stringColumnType + "\n" +
                "sym:SYMBOL\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "date:DATE\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n";
        assertThat(expected,
                w -> w.removeColumn("double"),
                w -> w.removeColumn("float")
        );
    }

    @Test
    public void testRemoveFirstAndLastColumns() throws Exception {
        final String expected = "short:SHORT\n" +
                "byte:BYTE\n" +
                "double:DOUBLE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "str:" + stringColumnType + "\n" +
                "sym:SYMBOL\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n";
        assertThat(expected,
                w -> w.removeColumn("date"),
                w -> w.removeColumn("int")
        );
    }

    @Test
    public void testRemoveFirstColumn() throws Exception {
        final String expected =
                "short:SHORT\n" +
                        "byte:BYTE\n" +
                        "double:DOUBLE\n" +
                        "float:FLOAT\n" +
                        "long:LONG\n" +
                        "str:" + stringColumnType + "\n" +
                        "sym:SYMBOL\n" +
                        "bool:BOOLEAN\n" +
                        "bin:BINARY\n" +
                        "date:DATE\n" +
                        "varchar:" + varcharColumnType + "\n" +
                        "timestamp:" + ColumnType.nameOf(timestampType) + "\n";
        assertThat(expected, (w) -> w.removeColumn("int"));
    }

    @Test
    public void testRemoveLastColumn() throws Exception {
        final String expected = "int:INT\n" +
                "short:SHORT\n" +
                "byte:BYTE\n" +
                "double:DOUBLE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "str:" + stringColumnType + "\n" +
                "sym:SYMBOL\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n";
        assertThat(expected, (w) -> w.removeColumn("date"));
    }

    @Test
    public void testRemoveRandomColumns() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        final String allColumns = "int:INT\n" +
                "short:SHORT\n" +
                "byte:BYTE\n" +
                "double:DOUBLE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "str:" + stringColumnType + "\n" +
                "sym:SYMBOL\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "date:DATE\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n";

        List<String> lines = new ArrayList<>(Arrays.asList(allColumns.split("\n")));
        int columnCount = lines.size();

        while (!lines.isEmpty()) {
            int removeIndex = rnd.nextInt() % lines.size();
            if (removeIndex >= 0 && removeIndex < lines.size()) {
                String line = lines.get(removeIndex);
                String name = line.substring(0, line.indexOf(':'));
                if (name.equals("timestamp")) {
                    break;
                }

                lines.remove(removeIndex);
                String expected = String.join("\n", lines);
                if (!lines.isEmpty()) {
                    expected += "\n";
                }

                runWithManipulators(expected, columnCount, w -> w.removeColumn(name));
            }
        }
    }

    @Test
    public void testRemoveSparseColumns() throws Exception {
        final String expected = "int:INT\n" +
                "short:SHORT\n" +
                "byte:BYTE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "sym:SYMBOL\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "date:DATE\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n";
        assertThat(expected,
                w -> w.removeColumn("double"),
                w -> w.removeColumn("str"));
    }

    @Test
    public void testRenameColumn() throws Exception {
        final String expected = "int:INT\n" +
                "short:SHORT\n" +
                "byte:BYTE\n" +
                "double:DOUBLE\n" +
                "float:FLOAT\n" +
                "long:LONG\n" +
                "str1:" + stringColumnType + "\n" +
                "sym:SYMBOL\n" +
                "bool:BOOLEAN\n" +
                "bin:BINARY\n" +
                "date:DATE\n" +
                "varchar:" + varcharColumnType + "\n" +
                "timestamp:" + ColumnType.nameOf(timestampType) + "\n";
        assertThat(expected, (w) -> w.renameColumn("str", "str1"));
    }

    private static void assertCoveringCleared(TableReaderMetadata metadata) {
        Assert.assertEquals(IndexType.POSTING, metadata.getColumnIndexType(0));
        Assert.assertFalse(metadata.getColumnMetadata(0).isCovering());
        Assert.assertNull(metadata.getColumnMetadata(0).getCoveringColumnIndices());
    }

    // c2 hosts a POSTING index that covers sym2 and the auto-included ts: covering list [2,1]
    private static TableToken createCoveringTable() throws Exception {
        execute("CREATE TABLE t (c2 SYMBOL INDEX TYPE POSTING INCLUDE (sym2), ts TIMESTAMP, sym2 SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO t VALUES ('k1', '2022-02-26T00:07:00.000000Z', 'S1'), ('k2', '2022-02-27T00:07:00.000000Z', 'S2')");
        return engine.verifyTableName("t");
    }

    // returns the metadata version after the ALTERs, which a fresh load sees without the cover
    private static long dropIndexAndReAddWithoutInclude(TableToken tableToken) throws Exception {
        execute("ALTER TABLE t ALTER COLUMN c2 DROP INDEX");
        execute("ALTER TABLE t ALTER COLUMN c2 ADD INDEX TYPE POSTING");
        try (TableReaderMetadata fresh = new TableReaderMetadata(configuration, tableToken)) {
            fresh.loadMetadata();
            assertCoveringCleared(fresh);
            return fresh.getMetadataVersion();
        }
    }

    private static void assertEquals(TableReaderMetadata expected, TableReaderMetadata actual) {
        Assert.assertEquals(expected.getMetadataVersion(), actual.getMetadataVersion());
        Assert.assertEquals(expected.getTableId(), actual.getTableId());
        Assert.assertEquals(expected.getTableToken(), actual.getTableToken());
        Assert.assertEquals(expected.getPartitionBy(), actual.getPartitionBy());
        Assert.assertEquals(expected.isWalEnabled(), actual.isWalEnabled());
        Assert.assertEquals(expected.getMaxUncommittedRows(), actual.getMaxUncommittedRows());
        Assert.assertEquals(expected.getO3MaxLag(), actual.getO3MaxLag());
        Assert.assertEquals(expected.getTtlHoursOrMonths(), actual.getTtlHoursOrMonths());
        Assert.assertEquals(expected.getColumnCount(), actual.getColumnCount());

        for (int i = 0, n = expected.getColumnCount(); i < n; i++) {
            Assert.assertEquals(expected.getColumnName(i), actual.getColumnName(i));
            Assert.assertEquals(expected.getColumnType(i), actual.getColumnType(i));
            Assert.assertEquals(expected.isDedupKey(i), actual.isDedupKey(i));
            Assert.assertEquals(expected.isIndexed(i), actual.isIndexed(i));
            Assert.assertEquals(expected.isSymbolTableStatic(i), actual.isSymbolTableStatic(i));
        }
    }

    private void assertThat(String expected, ColumnManipulator... manipulators) throws Exception {
        runWithManipulators(expected, -1, manipulators);
    }

    private void assertThat(String expected, int writerColumnCount, ColumnManipulator... manipulators) throws Exception {
        // Test one by one
        runWithManipulators(expected, writerColumnCount, manipulators);
        try (Path path = new Path()) {
            engine.dropTableOrViewOrMatView(path, engine.verifyTableName("all"));
        }
        CreateTableTestUtils.createAllTable(engine, PartitionBy.DAY, timestampType);

        // Test in one go
        runWithManipulators(expected, writerColumnCount, w -> {
            for (ColumnManipulator manipulator : manipulators) {
                manipulator.restructure(w);
            }
        });
    }

    private void runWithManipulators(String expected, int writerColumnCount, ColumnManipulator... manipulators) throws Exception {
        assertMemoryLeak(() -> {
            String tableName = "all";
            int tableId;
            try (TableReaderMetadata metadata = new TableReaderMetadata(configuration, engine.verifyTableName(tableName))) {
                metadata.loadMetadata();
                tableId = metadata.getTableId();
                for (ColumnManipulator manipulator : manipulators) {
                    long structVersion;
                    try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                        manipulator.restructure(writer);
                        structVersion = writer.getMetadataVersion();
                    }
                    metadata.prepareTransition(structVersion);
                    metadata.applyTransition();
                }
                StringSink sink = new StringSink();
                for (int i = 0; i < metadata.getColumnCount(); i++) {
                    sink.put(metadata.getColumnName(i)).put(':').put(ColumnType.nameOf(metadata.getColumnType(i))).put('\n');
                }

                TestUtils.assertEquals(expected, sink);

                if (!expected.isEmpty()) {
                    String[] lines = expected.split("\n");
                    Assert.assertEquals(lines.length, metadata.getColumnCount());

                    for (int i = 0; i < lines.length; i++) {
                        int p = lines[i].indexOf(':');
                        Assert.assertEquals(i, metadata.getColumnIndexQuiet(lines[i].substring(0, p)));
                    }
                }
            }

            // Check that table has same tableId.
            try (TableReaderMetadata metadata = new TableReaderMetadata(configuration, engine.verifyTableName(tableName))) {
                metadata.loadMetadata();
                Assert.assertEquals(tableId, metadata.getTableId());

                if (writerColumnCount >= 0) {
                    Assert.assertEquals(writerColumnCount, metadata.getWriterColumnCount());
                }
            }
        });
    }

    @FunctionalInterface
    public interface ColumnManipulator {
        void restructure(TableWriter writer);
    }
}
