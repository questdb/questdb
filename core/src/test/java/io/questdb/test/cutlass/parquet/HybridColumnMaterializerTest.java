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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EmptySymbolMapReader;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.cutlass.parquet.HybridColumnMaterializer;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.groupby.MapSymbolColumn;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.cairo.Overrides;
import org.junit.Assert;
import org.junit.Test;

public class HybridColumnMaterializerTest extends AbstractCairoTest {

    @Test
    public void testClearReleasesProjectionFunctionState() throws Exception {
        Overrides.assumeLegacyEngine("tests VirtualRecordCursorFactory page-frame-backed materializer");
        // A page-frame-backed export initializes the projection's functions itself, and the exporters clear the
        // materializer at the end of every export, before the factory closes or goes back to the select cache.
        // json_extract() grows its native result and padded-input sinks lazily when rows are materialized and
        // releases them together with its JSON pointer in cursorClosed().
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('{\"p\":\"" + "a".repeat(256 * 1024) + "\"}', '2024-01-01T00:00:00.000000Z')");
            try (
                    RecordCursorFactory factory = select("SELECT json_extract(v, '$.p') p, ts FROM t");
                    HybridColumnMaterializer materializer = new HybridColumnMaterializer();
                    DirectLongList columnData = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_EXPORTER)
            ) {
                final VirtualRecordCursorFactory projection = (VirtualRecordCursorFactory) ParquetExportMode.unwrapFactory(factory);
                try (PageFrameCursor frameCursor = projection.getBaseFactory().getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)) {
                    final long memoryBefore = QueryAssertion.getMemUsedByFactories()
                            - Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_EXPORTER);
                    materializer.setUpPageFrameBacked(projection, frameCursor, sqlExecutionContext);
                    final PageFrame frame = frameCursor.next();
                    Assert.assertNotNull(frame);
                    Assert.assertEquals(1L, materializer.buildColumnDataFromPageFrame(frameCursor, frame, columnData));
                    final long allocated = QueryAssertion.getMemUsedByFactories()
                            - Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_EXPORTER)
                            - memoryBefore;
                    Assert.assertTrue("projection evaluation allocates " + allocated + " bytes", allocated >= 256 * 1024);
                    materializer.clear();
                    final long kept = QueryAssertion.getMemUsedByFactories()
                            - Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_EXPORTER)
                            - memoryBefore;
                    Assert.assertEquals("the cleared materializer keeps " + kept + " bytes", 0L, kept);
                }
            }
        });
    }

    @Test
    public void testColumnReferenceWithoutStaticSymbolTableExportsSymbolAsString() throws Exception {
        Overrides.assumeLegacyEngine("tests HybridColumnMaterializer SYMBOL pass-through over legacy SymbolMapReader");
        // The export keeps a SYMBOL column that column references serve only when each reference on the way to the
        // table's symbol map has a static symbol table. Each case runs twice over t's symbol map, with static symbol
        // tables and without, so only the static flag decides between SYMBOL and STRING.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL)");
            execute("INSERT INTO t VALUES ('a'), ('b')");
            try (
                    RecordCursorFactory factory = select("SELECT sym FROM t");
                    RecordCursor tableCursor = factory.getCursor(sqlExecutionContext)
            ) {
                final SymbolTable tableSymbolMap = tableCursor.getSymbolTable(0);
                for (boolean isStatic : new boolean[]{true, false}) {
                    final SymbolColumn column = new SymbolColumn(0, isStatic);
                    column.init(tableCursor, sqlExecutionContext);
                    final MapSymbolColumn mapColumn = new MapSymbolColumn(0, 0, isStatic);
                    mapColumn.init(tableCursor, sqlExecutionContext);
                    // a column reference with a static symbol table over the column reference
                    final SymbolColumn staticReference = staticReferenceTo(column);
                    if (isStatic) {
                        assertSymbolKept(column, tableSymbolMap);
                        assertSymbolKept(mapColumn, tableSymbolMap);
                        assertSymbolKept(staticReference, tableSymbolMap);
                    } else {
                        // Each reference reaches t's symbol map, so only the static flag keeps the export from
                        // resolving keys through it.
                        Assert.assertSame(tableSymbolMap, column.getSourceSymbolTable());
                        assertSymbolWrittenAsText(column);
                        Assert.assertSame(tableSymbolMap, mapColumn.getSourceSymbolTable());
                        assertSymbolWrittenAsText(mapColumn);
                        Assert.assertSame(column, staticReference.getSourceSymbolTable());
                        assertSymbolWrittenAsText(staticReference);
                    }
                }
            }
        });
    }

    @Test
    public void testComputedSymbolFunctionUnderLeftJoinExportsAsString() throws Exception {
        Overrides.assumeLegacyEngine("tests legacy NullIncludingSymbolTable pass-through in HybridColumnMaterializer");
        // A LEFT JOIN wraps a null-free static symbol table on its null-extended side in
        // NullIncludingSymbolTable. Pass-through table columns keep isPassThrough=true so Parquet
        // export stays SYMBOL, while computed symbol functions like lag(sym, 0) and first(sym)
        // set isPassThrough=false and export as STRING.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (id INT)");
            execute("INSERT INTO l VALUES (1), (2), (3)");
            execute("CREATE TABLE r (id INT, sym SYMBOL)");
            execute("INSERT INTO r VALUES (1, 'aa'), (2, 'bb')");

            try (
                    HybridColumnMaterializer materializer = new HybridColumnMaterializer();
                    RecordCursorFactory passThroughFactory = select("SELECT l.id, r.sym FROM l LEFT JOIN r ON (l.id = r.id)");
                    RecordCursor passThroughCursor = passThroughFactory.getCursor(sqlExecutionContext)
            ) {
                final SymbolTable st = passThroughCursor.getSymbolTable(1);
                Assert.assertNotNull(st.getStaticSymbolTable());
                Assert.assertTrue(st.getStaticSymbolTable().containsNullValue());
                Assert.assertNotNull(st.getBackingSymbolMapReader());
                materializer.setUp(passThroughFactory.getMetadata(), passThroughCursor);
                Assert.assertEquals(ColumnType.SYMBOL, materializer.getAdjustedMetadata().getColumnType(1));
                Assert.assertNotNull(materializer.getCursorSymbolMap(1));
            }

            final String[] computedQueries = {
                    "SELECT l.id, w.g FROM l LEFT JOIN (SELECT id, lag(sym, 0) OVER (ORDER BY id) g FROM r) w ON (l.id = w.id)",
                    "SELECT l.id, w.g FROM l LEFT JOIN (SELECT id, first(sym) g FROM r GROUP BY id) w ON (l.id = w.id)"
            };
            for (String sql : computedQueries) {
                try (
                        HybridColumnMaterializer materializer = new HybridColumnMaterializer();
                        RecordCursorFactory factory = select(sql);
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final SymbolTable st = cursor.getSymbolTable(1);
                    Assert.assertNotNull(st.getStaticSymbolTable());
                    Assert.assertTrue(st.getStaticSymbolTable().containsNullValue());
                    Assert.assertNull(sql, st.getBackingSymbolMapReader());
                    materializer.setUp(factory.getMetadata(), cursor);
                    Assert.assertEquals(sql, ColumnType.STRING, materializer.getAdjustedMetadata().getColumnType(1));
                    Assert.assertNull(sql, materializer.getCursorSymbolMap(1));
                }
            }
        });
    }

    @Test
    public void testCursorWithoutSymbolTablesExportsSymbolAsString() throws Exception {
        // A cursor that serves no symbol tables gives the export no symbol map to resolve keys through, so the export
        // writes its static SYMBOL column as STRING, from the text of each row.
        assertMemoryLeak(() -> assertSymbolWrittenAsText(null));
    }

    @Test
    public void testNullIncludingSymbolTablePassThroughFlag() throws Exception {
        Overrides.assumeLegacyEngine("casts scan symbol table to legacy SymbolMapReader");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL)");
            execute("INSERT INTO t VALUES ('a'), ('b')");
            try (
                    RecordCursorFactory factory = select("SELECT sym FROM t");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final SymbolMapReader reader = (SymbolMapReader) cursor.getSymbolTable(0);
                final NullIncludingSymbolTable passThrough = new NullIncludingSymbolTable(reader, false, true);
                Assert.assertSame(reader, passThrough.getBackingSymbolMapReader());
                assertSymbolKept(passThrough, reader);

                final NullIncludingSymbolTable nonPassThrough = new NullIncludingSymbolTable(reader, false, false);
                Assert.assertNull(nonPassThrough.getBackingSymbolMapReader());
                assertSymbolWrittenAsText(nonPassThrough);

                final NullIncludingSymbolTable defaultWrapped = new NullIncludingSymbolTable(reader, false);
                Assert.assertNull(defaultWrapped.getBackingSymbolMapReader());

                final StaticSymbolTable view = reader.newSymbolTableView();
                Assert.assertSame(reader, view.getBackingSymbolMapReader());
                final SymbolTable owned = NullIncludingSymbolTable.wrapOwned(view);
                try {
                    Assert.assertTrue(owned instanceof NullIncludingSymbolTable);
                    Assert.assertSame(reader, owned.getBackingSymbolMapReader());
                    Assert.assertTrue(SymbolMapReaderImpl.isViewOfSameReader(owned, reader));
                    Assert.assertTrue(SymbolMapReaderImpl.isViewOfSameReader(owned, nonPassThrough));
                    Assert.assertFalse(SymbolMapReaderImpl.isViewOfSameReader(passThrough, reader));
                    Assert.assertEquals("a", owned.valueOfOnce(0).toString());
                    Assert.assertEquals(0, ((StaticSymbolTable) owned).keyOf("a", 0));
                } finally {
                    Misc.freeIfCloseable(owned);
                }
            }
        });
    }

    @Test
    public void testSetUpForgetsKeptSymbolColumnsOfPreviousExport() throws Exception {
        Overrides.assumeLegacyEngine("tests HybridColumnMaterializer CURSOR_BASED reuse over legacy SymbolMapReader");
        // The exporters reuse one materializer: an export that keeps a SYMBOL column at column 0 leaves no symbol map
        // behind for the INT column 0 of the next export.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL, v INT)");
            execute("INSERT INTO t VALUES ('a', 1), ('b', 2)");
            try (
                    HybridColumnMaterializer materializer = new HybridColumnMaterializer();
                    DirectLongList columnData = new DirectLongList(14, MemoryTag.NATIVE_PARQUET_EXPORTER);
                    RecordCursorFactory symbolFirstFactory = select("SELECT t.sym, t.v FROM t CROSS JOIN long_sequence(1)");
                    RecordCursorFactory intFirstFactory = select("SELECT t.v, t.sym FROM t CROSS JOIN long_sequence(1)")
            ) {
                try (RecordCursor cursor = symbolFirstFactory.getCursor(sqlExecutionContext)) {
                    materializer.setUp(symbolFirstFactory.getMetadata(), cursor);
                    Assert.assertEquals(ColumnType.SYMBOL, materializer.getAdjustedMetadata().getColumnType(0));
                    Assert.assertEquals(2, materializer.buildColumnDataFromCursor(cursor, columnData, 10));
                    assertKeptSymbolColumnData(columnData, 0);
                    assertNoSymbolMap(columnData, 1);
                }
                materializer.clear();
                try (RecordCursor cursor = intFirstFactory.getCursor(sqlExecutionContext)) {
                    materializer.setUp(intFirstFactory.getMetadata(), cursor);
                    Assert.assertEquals(ColumnType.INT, materializer.getAdjustedMetadata().getColumnType(0));
                    Assert.assertEquals(ColumnType.SYMBOL, materializer.getAdjustedMetadata().getColumnType(1));
                    Assert.assertEquals(2, materializer.buildColumnDataFromCursor(cursor, columnData, 10));
                    assertNoSymbolMap(columnData, 0);
                    assertKeptSymbolColumnData(columnData, 1);
                }
            }
        });
    }

    @Test
    public void testSymbolTableWithoutTableSymbolMapExportsSymbolAsString() throws Exception {
        // The export keeps a SYMBOL column only when its keys resolve through a table's symbol map with mapped memory.
        // When the cursor serves a symbol map without that memory, the export writes the text of each row.
        assertMemoryLeak(() -> {
            try (MemoryCARWImpl valuesMemory = new MemoryCARWImpl(1024, 1, MemoryTag.NATIVE_DEFAULT)) {
                final SymbolTable[] symbolTables = {
                        // a symbol map with values but without offsets
                        new EmptySymbolMapReader() {
                            @Override
                            public MemoryR getSymbolValuesColumn() {
                                return valuesMemory;
                            }
                        },
                        // a symbol map without memory
                        EmptySymbolMapReader.INSTANCE
                };
                for (SymbolTable symbolTable : symbolTables) {
                    assertSymbolWrittenAsText(symbolTable);
                }
            }
        });
    }

    // The 7 longs of a kept SYMBOL column: the keys a and b have, 0 and 1, and the two-symbol map of t.sym.
    private static void assertKeptSymbolColumnData(DirectLongList columnData, int columnIndex) {
        final long base = columnIndex * 7L;
        Assert.assertEquals(0, columnData.get(base));
        Assert.assertEquals(2 * Integer.BYTES, columnData.get(base + 2));
        Assert.assertEquals(0, Unsafe.getInt(columnData.get(base + 1)));
        Assert.assertEquals(1, Unsafe.getInt(columnData.get(base + 1) + Integer.BYTES));
        Assert.assertNotEquals(0, columnData.get(base + 3));
        Assert.assertNotEquals(0, columnData.get(base + 5));
        Assert.assertEquals(2, columnData.get(base + 6));
    }

    // The 7 longs of a fixed-size column carry no aux vector and no symbol map.
    private static void assertNoSymbolMap(DirectLongList columnData, int columnIndex) {
        final long base = columnIndex * 7L;
        for (int i = 3; i < 7; i++) {
            Assert.assertEquals("long " + i + " of column " + columnIndex, 0, columnData.get(base + i));
        }
    }

    // Exports a static SYMBOL column whose cursor serves symbolTable and asserts that the export keeps it as SYMBOL,
    // with its keys resolved through tableSymbolMap. It runs only setUp(), because the cursor's record does not serve
    // the keys that a kept column reads.
    private static void assertSymbolKept(SymbolTable symbolTable, SymbolTable tableSymbolMap) {
        try (
                HybridColumnMaterializer materializer = new HybridColumnMaterializer();
                SymbolTextCursor cursor = new SymbolTextCursor(symbolTable)
        ) {
            materializer.setUp(staticSymbolMetadata(), cursor);
            Assert.assertEquals(ColumnType.SYMBOL, materializer.getAdjustedMetadata().getColumnType(0));
            Assert.assertSame(tableSymbolMap, materializer.getCursorSymbolMap(0));
        }
    }

    // Exports a static SYMBOL column whose cursor serves symbolTable, or no symbol table when it is null, and asserts
    // that the export writes it as STRING, from the text of each row.
    private static void assertSymbolWrittenAsText(SymbolTable symbolTable) {
        try (
                HybridColumnMaterializer materializer = new HybridColumnMaterializer();
                DirectLongList columnData = new DirectLongList(7, MemoryTag.NATIVE_PARQUET_EXPORTER);
                SymbolTextCursor cursor = new SymbolTextCursor(symbolTable, "abc", null, "de")
        ) {
            materializer.setUp(staticSymbolMetadata(), cursor);
            Assert.assertEquals(ColumnType.STRING, materializer.getAdjustedMetadata().getColumnType(0));

            Assert.assertEquals(3, materializer.buildColumnDataFromCursor(cursor, columnData, 10));
            // [column top, data address, data size, aux address, aux size, 0, 0]
            Assert.assertEquals(7, columnData.size());
            Assert.assertEquals(0, columnData.get(0));
            Assert.assertEquals(0, columnData.get(5));
            Assert.assertEquals(0, columnData.get(6));
            // A STRING value is its UTF-16 length and chars, -1 for NULL.
            final long dataAddress = columnData.get(1);
            final long dataSize = columnData.get(2);
            final StringSink sink = new StringSink();
            long offset = 0;
            while (offset < dataSize) {
                final int length = Unsafe.getInt(dataAddress + offset);
                offset += Integer.BYTES;
                if (length < 0) {
                    sink.put("null");
                } else {
                    for (int i = 0; i < length; i++) {
                        sink.put(Unsafe.getChar(dataAddress + offset));
                        offset += Character.BYTES;
                    }
                }
                sink.put('\n');
            }
            Assert.assertEquals("abc\nnull\nde\n", sink.toString());
            // The aux vector holds the offset of each value.
            Assert.assertEquals(3 * Long.BYTES, columnData.get(4));
            Assert.assertEquals(0, Unsafe.getLong(columnData.get(3)));
            Assert.assertEquals(Integer.BYTES + 3 * Character.BYTES, Unsafe.getLong(columnData.get(3) + Long.BYTES));
            Assert.assertEquals(2 * Integer.BYTES + 3 * Character.BYTES, Unsafe.getLong(columnData.get(3) + 2 * Long.BYTES));
        }
    }

    // A column reference with a static symbol table, whose source serves symbolTable for its column.
    private static SymbolColumn staticReferenceTo(SymbolTable symbolTable) {
        final SymbolColumn reference = new SymbolColumn(0, true);
        try (SymbolTextCursor source = new SymbolTextCursor(symbolTable)) {
            reference.init(source, sqlExecutionContext);
        }
        return reference;
    }

    // The metadata of one SYMBOL column with a static symbol table.
    private static GenericRecordMetadata staticSymbolMetadata() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.NONE, 0, true, null));
        return metadata;
    }

    // A cursor over one SYMBOL column that serves the given symbol table, or, when that is null, keeps RecordCursor's
    // default getSymbolTable(), which serves no symbol table.
    private static class SymbolTextCursor implements NoRandomAccessRecordCursor {
        private final Record record = new Record() {
            @Override
            public int getInt(int col) {
                throw new UnsupportedOperationException("the export must read the text of the symbol");
            }

            @Override
            public CharSequence getSymA(int col) {
                return symbols[row];
            }
        };
        private final SymbolTable symbolTable;
        private final String[] symbols;
        private int row = -1;

        private SymbolTextCursor(SymbolTable symbolTable, String... symbols) {
            this.symbolTable = symbolTable;
            this.symbols = symbols;
        }

        @Override
        public void close() {
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return symbolTable != null ? symbolTable : NoRandomAccessRecordCursor.super.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            return ++row < symbols.length;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public long size() {
            return symbols.length;
        }

        @Override
        public void toTop() {
            row = -1;
        }
    }
}
