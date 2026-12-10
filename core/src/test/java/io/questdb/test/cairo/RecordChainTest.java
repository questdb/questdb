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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordChain;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.std.BinarySequence;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.CreateTableTestUtils;
import io.questdb.test.griffin.engine.TestBinarySequence;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class RecordChainTest extends AbstractCairoTest {
    public static final long SIZE_4M = 4 * 1024 * 1024L;
    private static final BytecodeAssembler asm = new BytecodeAssembler();
    private static final EntityColumnFilter entityColumnFilter = new EntityColumnFilter();

    @Test
    public void testClear() throws Exception {
        assertMemoryLeak(() -> {
            CreateTableTestUtils.createTestTable(10000, new Rnd(), new TestRecord.ArrayBinarySequence());
            try (TableReader reader = newOffPoolReader(configuration, "x")) {
                entityColumnFilter.of(reader.getColumnCount());
                RecordSink recordSink = RecordSinkFactory.getInstance(configuration, asm, reader.getMetadata(), entityColumnFilter);
                try (RecordChain chain = new RecordChain(reader.getMetadata(), recordSink, SIZE_4M, Integer.MAX_VALUE)) {
                    Assert.assertFalse(chain.hasNext());
                    populateChain(chain, reader);
                    chain.toTop();
                    Assert.assertTrue(chain.hasNext());
                    chain.clear();
                    chain.toTop();
                    Assert.assertFalse(chain.hasNext());
                }
            }
        });
    }

    @Test
    public void testPseudoRandomAccess() throws Exception {
        assertMemoryLeak(() -> {
            int N = 10000;
            CreateTableTestUtils.createTestTable(N, new Rnd(), new TestRecord.ArrayBinarySequence());
            try (
                    TableReader reader = newOffPoolReader(configuration, "x");
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
            ) {
                entityColumnFilter.of(reader.getMetadata().getColumnCount());
                RecordSink recordSink = RecordSinkFactory.getInstance(configuration, asm, reader.getMetadata(), entityColumnFilter);
                try (RecordChain chain = new RecordChain(reader.getMetadata(), recordSink, SIZE_4M, Integer.MAX_VALUE)) {
                    LongList rows = new LongList();
                    Record cursorRecord = cursor.getRecord();

                    chain.setSymbolTableResolver(cursor);

                    long o = -1L;
                    while (cursor.hasNext()) {
                        o = chain.put(cursorRecord, o);
                        rows.add(o);
                    }

                    Assert.assertEquals(N, rows.size());
                    cursor.toTop();

                    final Record rec = chain.getRecordB();
                    cursor.toTop();

                    for (int i = 0, n = rows.size(); i < n; i++) {
                        long row = rows.getQuick(i);
                        Assert.assertTrue(cursor.hasNext());
                        chain.recordAt(rec, row);
                        Assert.assertEquals(row, rec.getRowId());
                        assertSame(cursorRecord, rec, reader.getMetadata());
                    }
                }
            }
        });
    }

    @Test
    public void testReuseWithClear() throws Exception {
        testChainReuseWithClearFunction(RecordChain::clear);
    }

    @Test
    public void testReuseWithClose() throws Exception {
        testChainReuseWithClearFunction(RecordChain::close);
    }

    @Test
    public void testReuseWithReleaseCursor() throws Exception {
        testChainReuseWithClearFunction(RecordChain::close);
    }

    @Test
    public void testSkipAndRefill() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("y", ColumnType.INT));
            metadata.add(new TableColumnMetadata("z", ColumnType.INT));

            ListColumnFilter filter = new ListColumnFilter();
            filter.add(1);
            filter.add(-2);
            filter.add(3);

            RecordSink sink = RecordSinkFactory.getInstance(configuration, asm, metadata, filter);

            long[] cols = new long[metadata.getColumnCount()];

            final ObjList<Function> funcs = new ObjList<>();
            funcs.add(new LongFunction() {
                @Override
                public long getLong(Record rec) {
                    return cols[0];
                }

                @Override
                public boolean isThreadSafe() {
                    return true;
                }
            });

            funcs.add(null);
            funcs.add(new IntFunction() {
                @Override
                public int getInt(Record rec) {
                    return (int) cols[2];
                }

                @Override
                public boolean isThreadSafe() {
                    return true;
                }
            });

            final VirtualRecord rec = new VirtualRecord(funcs);
            try (RecordChain chain = new RecordChain(metadata, sink, SIZE_4M, Integer.MAX_VALUE)) {
                long o = -1;
                cols[0] = 100;
                cols[2] = 200;
                o = chain.put(rec, o);

                // out of band update of column
                Unsafe.putInt(chain.addressOf(chain.getOffsetOfColumn(o, 1)), 55);

                cols[0] = 110;
                cols[2] = 210;
                o = chain.put(rec, o);
                Unsafe.putInt(chain.getAddress(o, 1), 66);

                AbstractCairoTest.sink.clear();
                chain.toTop();
                final Record r = chain.getRecord();
                while (chain.hasNext()) {
                    TestUtils.println(r, metadata, AbstractCairoTest.sink);
                }

                String expected = """
                        100\t55\t200
                        110\t66\t210
                        """;

                TestUtils.assertEquals(expected, AbstractCairoTest.sink);
            }
        });
    }

    @Test
    public void testSkipAndRefillVarSize() throws Exception {
        // The var-size counterpart of testSkipAndRefill, on the linked chain, whose row
        // header starts with the next-row pointer: a skipped var-size column takes its own
        // slot, reads NULL until refilled, and putArray() refills the right one.
        TestUtils.assertMemoryLeak(() -> {
            final int arrayType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
            GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("a", ColumnType.VARCHAR));
            metadata.add(new TableColumnMetadata("w", arrayType));
            metadata.add(new TableColumnMetadata("b", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("v", ColumnType.VARCHAR));
            metadata.add(new TableColumnMetadata("d", ColumnType.BINARY));

            ListColumnFilter filter = new ListColumnFilter();
            filter.add(1);
            filter.add(-2);
            filter.add(3);
            filter.add(-4);
            filter.add(5);

            // values of columns a and b, at record indexes 0 and 2, and of column d
            final String[] values = new String[2];
            final TestBinarySequence[] bin = new TestBinarySequence[1];
            final Record rec = new Record() {
                @Override
                public BinarySequence getBin(int col) {
                    return bin[0];
                }

                @Override
                public CharSequence getStrA(int col) {
                    return values[col / 2];
                }

                @Override
                public Utf8Sequence getVarcharA(int col) {
                    final String value = values[col / 2];
                    return value != null ? new Utf8String(value) : null;
                }
            };

            for (int copierType : new int[]{RecordSinkFactory.SINK_TYPE_SINGLE_METHOD, RecordSinkFactory.SINK_TYPE_LOOPING}) {
                final CairoConfiguration copierConfiguration = new CairoConfigurationWrapper(configuration) {
                    @Override
                    public int getCopierType() {
                        return copierType;
                    }
                };
                RecordSink sink = RecordSinkFactory.getInstance(copierConfiguration, asm, metadata, filter);
                try (
                        RecordChain chain = new RecordChain(metadata, sink, SIZE_4M, Integer.MAX_VALUE);
                        DirectArray array = new DirectArray(configuration)
                ) {
                    values[0] = "a0";
                    values[1] = "b0";
                    bin[0] = new TestBinarySequence().of(new byte[]{1, 2, 3});
                    final long row0 = chain.put(rec, -1);
                    values[0] = null;
                    values[1] = "b1";
                    bin[0] = null;
                    final long row1 = chain.put(rec, row0);

                    array.setType(arrayType);
                    array.setDimLen(0, 2);
                    array.applyShape();
                    array.putDouble(0, 1.5);
                    array.putDouble(1, 2.5);
                    chain.putArray(row0, 1, array);
                    array.putDouble(0, 3.5);
                    chain.putArray(row1, 1, array);

                    AbstractCairoTest.sink.clear();
                    chain.toTop();
                    final Record r = chain.getRecord();
                    while (chain.hasNext()) {
                        TestUtils.println(r, metadata, AbstractCairoTest.sink);
                    }
                    TestUtils.assertEquals(
                            """
                                    a0\t[1.5,2.5]\tb0\t\t00000000 01 02 03
                                    \t[3.5,2.5]\tb1\t\t
                                    """,
                            AbstractCairoTest.sink
                    );
                }
            }
        });
    }

    @Test
    public void testWriteAndRead() throws Exception {
        assertMemoryLeak(
                () -> {
                    final int N = 10000 * 2;
                    CreateTableTestUtils.createTestTable(N, new Rnd(), new TestRecord.ArrayBinarySequence());
                    try (TableReader reader = newOffPoolReader(configuration, "x")) {
                        entityColumnFilter.of(reader.getMetadata().getColumnCount());
                        RecordSink recordSink = RecordSinkFactory.getInstance(configuration, asm, reader.getMetadata(), entityColumnFilter);

                        try (RecordChain chain = new RecordChain(reader.getMetadata(), recordSink, 4 * 1024 * 1024L, Integer.MAX_VALUE)) {
                            populateChain(chain, reader);
                            assertChain(chain, N, reader);
                            assertChain(chain, N, reader);
                        }
                    }
                }
        );
    }

    @Test
    public void testSymbolTableCacheResolvesOnceAndClearsOnReset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sym_t (s1 SYMBOL, s2 SYMBOL)");
            execute("INSERT INTO sym_t VALUES ('a', 'x'), ('b', 'y'), (NULL, 'z'), ('a', NULL)");
            try (TableReader reader = getReader("sym_t")) {
                entityColumnFilter.of(reader.getMetadata().getColumnCount());
                final RecordSink recordSink = RecordSinkFactory.getInstance(configuration, asm, reader.getMetadata(), entityColumnFilter);
                try (
                        RecordChain chain = new RecordChain(reader.getMetadata(), recordSink, 4 * 1024 * 1024L, Integer.MAX_VALUE);
                        TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
                ) {
                    final AtomicInteger s1Lookups = new AtomicInteger();
                    final AtomicInteger s2Lookups = new AtomicInteger();
                    final ObjList<NullIncludingSymbolTable> wrapped = new ObjList<>();
                    final SymbolTableSource countingSource = new SymbolTableSource() {
                        @Override
                        public SymbolTable getSymbolTable(int columnIndex) {
                            if (columnIndex == 0) {
                                s1Lookups.incrementAndGet();
                                return NullIncludingSymbolTable.wrapBorrowed(cursor.getSymbolTable(0), 0, wrapped);
                            }
                            if (columnIndex == 1) {
                                s2Lookups.incrementAndGet();
                                return cursor.getSymbolTable(1);
                            }
                            return null;
                        }

                        @Override
                        public SymbolTable newSymbolTable(int columnIndex) {
                            return cursor.newSymbolTable(columnIndex);
                        }
                    };

                    final Record srcRecord = cursor.getRecord();
                    long offset = -1L;
                    while (cursor.hasNext()) {
                        offset = chain.put(srcRecord, offset);
                    }

                    chain.setSymbolTableResolver(countingSource);
                    final Record rec = chain.getRecord();
                    final String[] expectedS1 = {"a", "b", null, "a"};
                    final String[] expectedS2 = {"x", "y", "z", null};

                    // First full pass: each symbol column resolves once across all getSymA/getSymB reads.
                    chain.toTop();
                    int idx = 0;
                    while (chain.hasNext()) {
                        TestUtils.assertEquals(expectedS1[idx], rec.getSymA(0));
                        TestUtils.assertEquals(expectedS1[idx], rec.getSymB(0));
                        TestUtils.assertEquals(expectedS2[idx], rec.getSymA(1));
                        TestUtils.assertEquals(expectedS2[idx], rec.getSymB(1));
                        idx++;
                    }
                    Assert.assertEquals(4, idx);
                    Assert.assertEquals(1, s1Lookups.get());
                    Assert.assertEquals(1, s2Lookups.get());

                    // Re-reading without reset must still hit the cached tables (no extra lookups).
                    chain.toTop();
                    while (chain.hasNext()) {
                        rec.getSymA(0);
                        rec.getSymA(1);
                    }
                    Assert.assertEquals(1, s1Lookups.get());
                    Assert.assertEquals(1, s2Lookups.get());

                    // Resetting the resolver invalidates the cache.
                    chain.setSymbolTableResolver(countingSource);
                    chain.toTop();
                    Assert.assertTrue(chain.hasNext());
                    TestUtils.assertEquals("a", rec.getSymA(0));
                    TestUtils.assertEquals("x", rec.getSymA(1));
                    Assert.assertEquals(2, s1Lookups.get());
                    Assert.assertEquals(2, s2Lookups.get());

                    // Clearing the chain also invalidates the cache.
                    chain.clear();
                    cursor.toTop();
                    offset = -1L;
                    while (cursor.hasNext()) {
                        offset = chain.put(srcRecord, offset);
                    }
                    chain.toTop();
                    Assert.assertTrue(chain.hasNext());
                    TestUtils.assertEquals("a", rec.getSymA(0));
                    TestUtils.assertEquals("x", rec.getSymA(1));
                    Assert.assertEquals(3, s1Lookups.get());
                    Assert.assertEquals(3, s2Lookups.get());
                }
            }
        });
    }

    private static void populateChain(RecordChain chain, TableReader reader) {
        try (TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)) {
            final Record record = cursor.getRecord();
            chain.setSymbolTableResolver(cursor);
            long o = -1L;
            while (cursor.hasNext()) {
                o = chain.put(record, o);
            }
        }
    }

    private void assertChain(RecordChain chain, long expectedCount, TableReader reader) {
        long count = 0L;
        chain.toTop();
        Record chainRecord = chain.getRecord();
        try (TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)) {
            Record readerRecord = cursor.getRecord();
            chain.setSymbolTableResolver(cursor);

            while (chain.hasNext()) {
                Assert.assertTrue(cursor.hasNext());
                assertSame(readerRecord, chainRecord, reader.getMetadata());
                count++;
            }
            Assert.assertEquals(expectedCount, count);
        }
    }

    private void assertSame(Record expected, Record actual, RecordMetadata metadata) {
        for (int i = 0; i < metadata.getColumnCount(); i++) {
            switch (ColumnType.tagOf(metadata.getColumnType(i))) {
                case ColumnType.INT:
                    Assert.assertEquals(expected.getInt(i), actual.getInt(i));
                    break;
                case ColumnType.IPv4:
                    Assert.assertEquals(expected.getIPv4(i), actual.getIPv4(i));
                    break;
                case ColumnType.DOUBLE:
                    Assert.assertEquals(expected.getDouble(i), actual.getDouble(i), 0.000000001D);
                    break;
                case ColumnType.LONG:
                    Assert.assertEquals(expected.getLong(i), actual.getLong(i));
                    break;
                case ColumnType.DATE:
                    Assert.assertEquals(expected.getDate(i), actual.getDate(i));
                    break;
                case ColumnType.TIMESTAMP:
                    Assert.assertEquals(expected.getTimestamp(i), actual.getTimestamp(i));
                    break;
                case ColumnType.BOOLEAN:
                    Assert.assertEquals(expected.getBool(i), actual.getBool(i));
                    break;
                case ColumnType.BYTE:
                    Assert.assertEquals(expected.getByte(i), actual.getByte(i));
                    break;
                case ColumnType.SHORT:
                    Assert.assertEquals(expected.getShort(i), actual.getShort(i));
                    break;
                case ColumnType.SYMBOL:
                    TestUtils.assertEquals(expected.getSymA(i), actual.getSymA(i));
                    break;
                case ColumnType.FLOAT:
                    Assert.assertEquals(expected.getFloat(i), actual.getFloat(i), 0.00000001f);
                    break;
                case ColumnType.STRING:
                    CharSequence e = expected.getStrA(i);
                    CharSequence cs1 = actual.getStrA(i);
                    CharSequence cs2 = actual.getStrB(i);
                    TestUtils.assertEquals(e, cs1);
                    Assert.assertFalse(cs1 != null && cs1 == cs2);
                    TestUtils.assertEquals(e, cs2);
                    if (cs1 == null) {
                        Assert.assertEquals(TableUtils.NULL_LEN, actual.getStrLen(i));
                    } else {
                        Assert.assertEquals(cs1.length(), actual.getStrLen(i));
                    }
                    break;
                case ColumnType.VARCHAR:
                    Utf8Sequence us = expected.getVarcharA(i);
                    Utf8Sequence us1 = actual.getVarcharA(i);
                    Utf8Sequence us2 = actual.getVarcharB(i);
                    TestUtils.assertEquals(us, us1);
                    Assert.assertFalse(us1 != null && us1 == us2);
                    TestUtils.assertEquals(us, us2);
                    if (us1 == null) {
                        Assert.assertEquals(TableUtils.NULL_LEN, actual.getVarcharSize(i));
                    } else {
                        Assert.assertEquals(us1.size(), actual.getVarcharSize(i));
                    }
                    if (us != null && us1 != null && us2 != null) {
                        Assert.assertEquals(us.isAscii(), us1.isAscii());
                        Assert.assertEquals(us.isAscii(), us2.isAscii());
                    }
                    break;
                case ColumnType.BINARY:
                    TestUtils.assertEquals(expected.getBin(i), actual.getBin(i), actual.getBinLen(i));
                    break;
                case ColumnType.UUID:
                    Assert.assertEquals(expected.getLong128Hi(i), actual.getLong128Hi(i));
                    Assert.assertEquals(expected.getLong128Lo(i), actual.getLong128Lo(i));
                    break;
                case ColumnType.DECIMAL8:
                    Assert.assertEquals(expected.getDecimal8(i), actual.getDecimal8(i));
                    break;
                case ColumnType.DECIMAL16:
                    Assert.assertEquals(expected.getDecimal16(i), actual.getDecimal16(i));
                    break;
                case ColumnType.DECIMAL32:
                    Assert.assertEquals(expected.getDecimal32(i), actual.getDecimal32(i));
                    break;
                case ColumnType.DECIMAL64:
                    Assert.assertEquals(expected.getDecimal64(i), actual.getDecimal64(i));
                    break;
                case ColumnType.DECIMAL128: {
                    Decimal128 expectedDecimal = new Decimal128();
                    expected.getDecimal128(i, expectedDecimal);
                    Decimal128 actualDecimal = new Decimal128();
                    actual.getDecimal128(i, actualDecimal);
                    Assert.assertEquals(expectedDecimal, actualDecimal);
                    break;
                }
                case ColumnType.DECIMAL256: {
                    Decimal256 expectedDecimal = new Decimal256();
                    expected.getDecimal256(i, expectedDecimal);
                    Decimal256 actualDecimal = new Decimal256();
                    actual.getDecimal256(i, actualDecimal);
                    Assert.assertEquals(expectedDecimal, actualDecimal);
                    break;
                }
                default:
                    throw CairoException.critical(0).put("Record chain does not support: ").put(ColumnType.nameOf(metadata.getColumnType(i)));
            }
        }
    }

    private void testChainReuseWithClearFunction(ClearFunc clear) throws Exception {
        assertMemoryLeak(() -> {
            final int N = 10000;
            Rnd rnd = new Rnd();

            // in the spirit of using only what's available in this package
            // we create temporary table the hard way

            CreateTableTestUtils.createTestTable(N, rnd, new TestRecord.ArrayBinarySequence());
            try (TableReader reader = newOffPoolReader(configuration, "x")) {
                entityColumnFilter.of(reader.getMetadata().getColumnCount());
                RecordSink recordSink = RecordSinkFactory.getInstance(configuration, asm, reader.getMetadata(), entityColumnFilter);
                try (RecordChain chain = new RecordChain(reader.getMetadata(), recordSink, 4 * 1024 * 1024L, Integer.MAX_VALUE)) {
                    populateChain(chain, reader);
                    assertChain(chain, N, reader);

                    clear.clear(chain);

                    populateChain(chain, reader);
                    assertChain(chain, N, reader);
                }
            }
        });
    }

    @FunctionalInterface
    private interface ClearFunc {
        void clear(RecordChain chain);
    }
}
