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

package io.questdb.test.griffin.batch;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

public class BatchRuntimeWireBindRegressionTest extends AbstractCairoTest {

    @Test
    public void testBatchIndexFetchCompactsPendingIdsAndAccumulatesDecodeCountAcrossOomHalving() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 32);
        node1.setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 16 * 1024L);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_wide (id LONG, s SYMBOL INDEX, payload VARCHAR, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // First row group holds 1-byte payloads (sampled), followed by wide 4 KiB payloads
            // spanning multiple input batches so OOM halving compacts pendingIds repeatedly.
            execute("""
                    INSERT INTO t_wide
                    SELECT x, ('k' || (x % 4))::SYMBOL,
                        (CASE WHEN x <= 32 THEN 'a' ELSE rpad('w', 4_096, 'w') END)::VARCHAR,
                        timestamp_sequence(0, 1_000)
                    FROM long_sequence(2_500)
                    """);
            execute("INSERT INTO t_wide VALUES (2501, 'k0', 'x', '1970-01-02')");
            execute("ALTER TABLE t_wide CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-02'");

            final String tail = "t_wide WHERE ts IN '1970-01-01' AND s IN ('k0', 'k1', 'k2') ORDER BY s, ts";
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            printSql("SELECT /*+ no_index(t_wide) */ id, s, payload, ts FROM " + tail, expected);

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT id, s, payload, ts FROM " + tail)) {
                node1.setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024L);
                final PlanAnalysis evidence;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(expected.toString(), cursor, factory.getMetadata(), true, actual);
                    evidence = metrics.metrics();
                } finally {
                    node1.setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
                Assert.assertTrue("expected BatchRecordCursorFactory", factory.getBaseFactory() instanceof BatchRecordCursorFactory);
                Assert.assertTrue("expected fetch decodes accumulated across OOM retries", evidence.getMetric(Metric.FETCH_DECODES) > 0);
                Assert.assertTrue("expected emitted batch bytes reported", evidence.getMetric(Metric.EMITTED_BATCH_BYTES) > 0);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testBatchRecordCrossTypeReadingAndSinkTrimming() throws Exception {
        assertMemoryLeak(() -> {
            final byte[] invalidBytes = new byte[]{'a', 'b', (byte) 0xFF};
            final byte[] emojiBytes = "\uD83D\uDE00".getBytes(StandardCharsets.UTF_8);
            final byte[] cafeBytes = "caf\u00e9".getBytes(StandardCharsets.UTF_8);
            final byte[] asciiBytes = "hello".getBytes(StandardCharsets.UTF_8);
            final String bigNonAscii = "\u00e9".repeat(70_000);
            final byte[] bigNonAsciiBytes = bigNonAscii.getBytes(StandardCharsets.UTF_8);

            final long dataSize = asciiBytes.length + cafeBytes.length + emojiBytes.length + invalidBytes.length + bigNonAsciiBytes.length;
            final long rawData = Unsafe.malloc(dataSize, MemoryTag.NATIVE_DEFAULT);
            final int dictCount = 6;
            final long dictAuxSize = (long) dictCount * 16L;
            final long dictAux = Unsafe.malloc(dictAuxSize, MemoryTag.NATIVE_DEFAULT);
            final int rows = 10;
            final long dictCodesSize = (long) rows * Integer.BYTES;
            final long dictCodes = Unsafe.malloc(dictCodesSize, MemoryTag.NATIVE_DEFAULT);

            final ObjList<String> symValues = new ObjList<>();
            symValues.add("");
            symValues.add("alpha");
            symValues.add("caf\u00e9-\uD83D\uDE00");
            symValues.add(bigNonAscii);
            symValues.add("\uD800a");
            symValues.add("\uD800");
            symValues.add("\uDC00");
            final StringSink symViewA = new StringSink();
            final StringSink symViewB = new StringSink();
            final StringSink symViewOnce = new StringSink();
            final SymbolTable symTable = new SymbolTable() {
                @Override
                public CharSequence valueBOf(int key) {
                    if (key == VALUE_IS_NULL) {
                        return null;
                    }
                    symViewB.clear();
                    symViewB.put(symValues.getQuick(key));
                    return symViewB;
                }

                @Override
                public CharSequence valueOf(int key) {
                    if (key == VALUE_IS_NULL) {
                        return null;
                    }
                    symViewA.clear();
                    symViewA.put(symValues.getQuick(key));
                    return symViewA;
                }

                @Override
                public CharSequence valueOfOnce(int key) {
                    if (key == VALUE_IS_NULL) {
                        return null;
                    }
                    symViewOnce.clear();
                    symViewOnce.put(symValues.getQuick(key));
                    return symViewOnce;
                }
            };

            try (
                    BatchView batch = new BatchView(4, rows);
                    BatchRecord record = new BatchRecord()
            ) {
                batch.open(null);
                batch.setRowCount(rows);

                // Col 0: LAYOUT_VARCHAR (NULL, "", ASCII, 2-byte UTF-8, 4-byte emoji, invalid UTF-8, >64 KiB non-ASCII)
                long p = rawData;
                final long asciiPtr = copyBytes(p, asciiBytes);
                p += asciiBytes.length;
                final long cafePtr = copyBytes(p, cafeBytes);
                p += cafeBytes.length;
                final long emojiPtr = copyBytes(p, emojiBytes);
                p += emojiBytes.length;
                final long invalidPtr = copyBytes(p, invalidBytes);
                p += invalidBytes.length;
                final long bigPtr = copyBytes(p, bigNonAsciiBytes);

                writeSliceEntry(dictAux, 0, 0, 0, true, false);
                writeSliceEntry(dictAux, 1, asciiPtr, asciiBytes.length, true, false);
                writeSliceEntry(dictAux, 2, cafePtr, cafeBytes.length, false, false);
                writeSliceEntry(dictAux, 3, emojiPtr, emojiBytes.length, false, false);
                writeSliceEntry(dictAux, 4, invalidPtr, invalidBytes.length, false, false);
                writeSliceEntry(dictAux, 5, bigPtr, bigNonAsciiBytes.length, false, false);

                // Row mapping for LAYOUT_DICT: -1 (NULL), 0 (""), 1 ("hello"), 2 ("cafe"), 3 (emoji), 4 (invalid), 5 (>64KiB), 1, 1, 1
                Unsafe.putInt(dictCodes, -1);
                Unsafe.putInt(dictCodes + 4L, 0);
                Unsafe.putInt(dictCodes + 8L, 1);
                Unsafe.putInt(dictCodes + 12L, 2);
                Unsafe.putInt(dictCodes + 16L, 3);
                Unsafe.putInt(dictCodes + 20L, 4);
                Unsafe.putInt(dictCodes + 24L, 5);
                Unsafe.putInt(dictCodes + 28L, 1);
                Unsafe.putInt(dictCodes + 32L, 1);
                Unsafe.putInt(dictCodes + 36L, 1);

                final ColumnBuffer varcharBuf = batch.getBuffer(0, ColumnType.VARCHAR, rows);
                varcharBuf.clear();
                varcharBuf.appendVarchar(null);
                varcharBuf.appendVarchar(Utf8String.EMPTY);
                varcharBuf.appendVarchar(new Utf8String("hello"));
                varcharBuf.appendVarchar(new Utf8String("caf\u00e9"));
                varcharBuf.appendVarchar(new Utf8String("\uD83D\uDE00"));
                varcharBuf.appendVarchar(new Utf8String(invalidBytes, false));
                varcharBuf.appendVarchar(new Utf8String(bigNonAscii));
                varcharBuf.appendVarchar(new Utf8String("hello"));
                varcharBuf.appendVarchar(new Utf8String("hello"));
                varcharBuf.appendVarchar(new Utf8String("hello"));
                varcharBuf.publish(batch.getColumn(0), null);

                // Col 1: LAYOUT_DICT (with NULL code -1, valid entries, invalid UTF-8, and >64 KiB)
                batch.getColumn(1).ofDict(dictCodes, dictCodesSize, dictAux, dictAuxSize, 1L);
                batch.getColumn(1).mapIdentity(0);

                // Col 2: LAYOUT_STRING (NULL, "", ASCII, 2-byte UTF-8, 4-byte emoji, "ok", >64 KiB non-ASCII, lone surrogates)
                final ColumnBuffer strBuf = batch.getBuffer(2, ColumnType.STRING, rows);
                strBuf.clear();
                strBuf.appendStr(null);
                strBuf.appendStr("");
                strBuf.appendStr("hello");
                strBuf.appendStr("caf\u00e9");
                strBuf.appendStr("\uD83D\uDE00");
                strBuf.appendStr("ok");
                strBuf.appendStr(bigNonAscii);
                strBuf.appendStr("\uD800a");
                strBuf.appendStr("\uD800");
                strBuf.appendStr("\uDC00");
                strBuf.publish(batch.getColumn(2), null);

                // Col 3: LAYOUT_FIXED SYMBOL (VALUE_IS_NULL, "", "alpha", "cafe-emoji", "alpha", "", >64 KiB, lone surrogates)
                final ColumnBuffer symBuf = batch.getBuffer(3, ColumnType.SYMBOL, rows);
                symBuf.clear();
                symBuf.appendSymbolKey(SymbolTable.VALUE_IS_NULL);
                symBuf.appendSymbolKey(0);
                symBuf.appendSymbolKey(1);
                symBuf.appendSymbolKey(2);
                symBuf.appendSymbolKey(1);
                symBuf.appendSymbolKey(0);
                symBuf.appendSymbolKey(3);
                symBuf.appendSymbolKey(4);
                symBuf.appendSymbolKey(5);
                symBuf.appendSymbolKey(6);
                symBuf.publish(batch.getColumn(3), symTable);

                record.of(batch);

                // Verify VARCHAR (col 0) and DICT (col 1) cross-read as STRING
                for (int col : new int[]{0, 1}) {
                    record.setRow(0);
                    Assert.assertNull(record.getStrA(col));
                    Assert.assertNull(record.getStrB(col));
                    Assert.assertEquals(TableUtils.NULL_LEN, record.getStrLen(col));
                    Assert.assertEquals(TableUtils.NULL_LEN, record.getVarcharSize(col));

                    record.setRow(1);
                    Assert.assertEquals("", record.getStrA(col).toString());
                    Assert.assertEquals(0, record.getStrLen(col));

                    record.setRow(2);
                    final CharSequence asciiA = record.getStrA(col);
                    Assert.assertEquals("hello", asciiA.toString());
                    Assert.assertEquals(5, record.getStrLen(col));

                    // A/B independence across non-ASCII rows
                    record.setRow(3);
                    final CharSequence cafeA = record.getStrA(col);
                    Assert.assertEquals("caf\u00e9", cafeA.toString());
                    Assert.assertEquals(4, record.getStrLen(col));
                    Assert.assertEquals(5, record.getVarcharSize(col));

                    record.setRow(4);
                    final CharSequence emojiB = record.getStrB(col);
                    Assert.assertEquals("\uD83D\uDE00", emojiB.toString());
                    // UTF-16 length (surrogate pair = 2) vs UTF-8 byte size (= 4)
                    Assert.assertEquals(2, record.getStrLen(col));
                    Assert.assertEquals(4, record.getVarcharSize(col));
                    // Reading B must not clobber A
                    Assert.assertTrue(Chars.equals(cafeA, "caf\u00e9"));

                    // Invalid UTF-8 reads as null / NULL_LEN
                    record.setRow(5);
                    Assert.assertNull(record.getStrA(col));
                    Assert.assertNull(record.getStrB(col));
                    Assert.assertEquals(TableUtils.NULL_LEN, record.getStrLen(col));

                    // >64 KiB non-ASCII value
                    record.setRow(6);
                    Assert.assertEquals(bigNonAscii.length(), record.getStrLen(col));
                    Assert.assertEquals(bigNonAscii, record.getStrA(col).toString());
                    Assert.assertEquals(bigNonAscii, record.getStrB(col).toString());
                }

                // Verify STRING (col 2) cross-read as VARCHAR
                record.setRow(0);
                Assert.assertNull(record.getVarcharA(2));
                Assert.assertNull(record.getVarcharB(2));
                Assert.assertEquals(TableUtils.NULL_LEN, record.getVarcharSize(2));

                record.setRow(1);
                Assert.assertEquals(0, record.getVarcharA(2).size());
                Assert.assertEquals(0, record.getVarcharSize(2));

                record.setRow(3);
                final Utf8Sequence strCafeA = record.getVarcharA(2);
                Assert.assertTrue(Utf8s.equals(new Utf8String("caf\u00e9"), strCafeA));
                Assert.assertEquals(5, record.getVarcharSize(2));

                record.setRow(4);
                final Utf8Sequence strEmojiB = record.getVarcharB(2);
                Assert.assertEquals(4, strEmojiB.size());
                Assert.assertEquals(4, record.getVarcharSize(2));
                Assert.assertTrue(Utf8s.equals(new Utf8String("caf\u00e9"), strCafeA));

                record.setRow(6);
                Assert.assertEquals(bigNonAsciiBytes.length, record.getVarcharA(2).size());
                Assert.assertEquals(bigNonAsciiBytes.length, record.getVarcharB(2).size());

                // Verify SYMBOL (col 3) cross-read as VARCHAR
                record.setRow(0);
                Assert.assertNull(record.getVarcharA(3));
                Assert.assertNull(record.getVarcharB(3));
                Assert.assertEquals(TableUtils.NULL_LEN, record.getVarcharSize(3));

                record.setRow(1);
                Assert.assertEquals(0, record.getVarcharA(3).size());
                Assert.assertEquals(0, record.getVarcharSize(3));

                record.setRow(2);
                final Utf8Sequence symAlphaA = record.getVarcharA(3);
                Assert.assertTrue(Utf8s.equals(new Utf8String("alpha"), symAlphaA));

                record.setRow(3);
                final Utf8Sequence symNonAsciiB = record.getVarcharB(3);
                Assert.assertTrue(Utf8s.equals(new Utf8String("caf\u00e9-\uD83D\uDE00"), symNonAsciiB));
                Assert.assertEquals(10, record.getVarcharSize(3));
                Assert.assertTrue(Utf8s.equals(new Utf8String("alpha"), symAlphaA));

                record.setRow(6);
                Assert.assertEquals(bigNonAsciiBytes.length, record.getVarcharA(3).size());
                Assert.assertEquals(bigNonAsciiBytes.length, record.getVarcharB(3).size());

                // Calling getStrLen on SYMBOL must not clobber a live getSymA/getStrA view
                record.setRow(2);
                final CharSequence liveSymA = record.getStrA(3);
                Assert.assertTrue(Chars.equals(liveSymA, "alpha"));
                record.setRow(3);
                Assert.assertEquals("caf\u00e9-\uD83D\uDE00".length(), record.getStrLen(3));
                Assert.assertTrue("getStrLen(SYMBOL) must not clobber getStrA view", Chars.equals(liveSymA, "alpha"));

                // Unpaired surrogates on STRING (col 2) and SYMBOL (col 3) must match Utf8s encoding size
                for (int col : new int[]{2, 3}) {
                    for (int r = 7; r <= 9; r++) {
                        record.setRow(r);
                        final int expectedSize = record.getVarcharA(col).size();
                        Assert.assertEquals("col=" + col + ", row=" + r, expectedSize, record.getVarcharSize(col));
                        Assert.assertEquals("col=" + col + ", row=" + r, expectedSize, record.getVarcharB(col).size());
                    }
                }

                // Trimming oversized (>64 KiB) sinks on of(null) keeps subsequent reads clean
                record.of(null);
                record.of(batch);
                record.setRow(3);
                Assert.assertEquals("caf\u00e9", record.getStrA(0).toString());
                Assert.assertEquals("caf\u00e9", record.getStrB(1).toString());
                Assert.assertTrue(Utf8s.equals(new Utf8String("caf\u00e9"), record.getVarcharA(2)));
                Assert.assertTrue(Utf8s.equals(new Utf8String("caf\u00e9-\uD83D\uDE00"), record.getVarcharB(3)));
            } finally {
                Unsafe.free(dictCodes, dictCodesSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(dictAux, dictAuxSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(rawData, dataSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testBindVariableInsideTableFunctionSubqueryArgumentInvalidatesOnTypeChange() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_tf (id LONG, k INT)");
            execute("INSERT INTO t_tf VALUES (2, 1), (3, 1), (5, 2)");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Direct bind variable in table-function argument
                final String directSql = "SELECT generate_series FROM generate_series(1L, $1) ORDER BY generate_series";
                bindVariableService.clear();
                bindVariableService.setLong(0, 3L);
                try (RecordCursorFactory factory = select(directSql)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("generate_series\n1\n2\n3\n", cursor, factory.getMetadata(), true);
                    }
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "2");
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected TableReferenceOutOfDateException when table-function bind type changes");
                    } catch (TableReferenceOutOfDateException expected) {
                        // expected
                    }
                }

                // Bind variable inside a subquery argument to a table function
                final String subquerySql = "SELECT generate_series FROM generate_series(1, CASE WHEN (SELECT count() > 0 FROM t_tf WHERE k = $1) THEN 3 ELSE 4 END, 1) ORDER BY generate_series";
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                try (RecordCursorFactory factory = select(subquerySql)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("generate_series\n1\n2\n3\n", cursor, factory.getMetadata(), true);
                    }

                    // Rebinding $1 inside the table-function subquery argument to STRING must invalidate the plan
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "2");
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected TableReferenceOutOfDateException when table-function subquery bind type changes");
                    } catch (TableReferenceOutOfDateException expected) {
                        // expected
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testDynamicBindInCteAndSubqueryNoTableReferenceOutOfDate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_dyn (x LONG)");
            execute("INSERT INTO t_dyn VALUES (5), (10), (20)");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final ObjList<String> queries = new ObjList<>();
                queries.add("WITH c AS (SELECT * FROM t_dyn WHERE x IN ($1, 10)) SELECT x FROM c ORDER BY x");
                queries.add("SELECT x FROM (SELECT * FROM t_dyn WHERE x IN ($1, 10)) ORDER BY x");
                for (int i = 0, n = queries.size(); i < n; i++) {
                    final String sql = queries.getQuick(i);
                    bindVariableService.clear();
                    bindVariableService.setLong(0, 5L);
                    try (RecordCursorFactory factory = select(sql)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertCursor("x\n5\n10\n", cursor, factory.getMetadata(), true);
                        }

                        // Rebind $1 to STRING on the same compiled factory: must not throw TableReferenceOutOfDateException
                        bindVariableService.clear();
                        bindVariableService.setStr(0, "5");
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertCursor("x\n5\n10\n", cursor, factory.getMetadata(), true);
                        }

                        // Rebind $1 to VARCHAR on the same compiled factory
                        bindVariableService.clear();
                        bindVariableService.setVarchar(0, new Utf8String("20"));
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertCursor("x\n10\n20\n", cursor, factory.getMetadata(), true);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testFalliblePreparedExpressionsFailAtOpenOnEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_t (s VARCHAR, b BINARY, ts TIMESTAMP, ip IPV4)");

            final ObjList<QueryEngine> engines = new ObjList<>();
            engines.add(QueryEngine.LEGACY);
            engines.add(QueryEngine.BATCH);
            final ObjList<String> tzFunctions = new ObjList<>();
            tzFunctions.add("to_timezone");
            tzFunctions.add("to_utc");
            final ObjList<String> likeOps = new ObjList<>();
            likeOps.add("LIKE");
            likeOps.add("ILIKE");
            final ObjList<String> ipv4Queries = new ObjList<>();
            ipv4Queries.add("SELECT ip << $1 FROM empty_t");
            ipv4Queries.add("SELECT ip <<= $1 FROM empty_t");
            ipv4Queries.add("SELECT $1 >> ip FROM empty_t");
            ipv4Queries.add("SELECT $1 >>= ip FROM empty_t");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                for (int eIdx = 0, en = engines.size(); eIdx < en; eIdx++) {
                    sqlExecutionContext.setQueryEngine(engines.getQuick(eIdx));

                    // split_part with $1 = 0 must fail at open on empty table
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 1);
                    try (RecordCursorFactory factory = select("SELECT split_part(s, ',', $1) FROM empty_t")) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertCursor("split_part\n", cursor, factory.getMetadata(), true);
                        }
                        bindVariableService.clear();
                        bindVariableService.setInt(0, 0);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getVarcharA(0);
                            }
                            Assert.fail("expected split_part($1=0) to fail on empty table");
                        } catch (CairoException | SqlException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "field position must not be zero");
                        }
                    }

                    // timestamp_floor with invalid offset / timezone bind variable must fail at open on empty table
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "00:00");
                    bindVariableService.setStr(1, "UTC");
                    try (RecordCursorFactory factory = select("SELECT timestamp_floor('1h', ts, '1970-01-01'::TIMESTAMP, $1, $2) FROM empty_t")) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertCursor("timestamp_floor\n", cursor, factory.getMetadata(), true);
                        }
                        bindVariableService.clear();
                        bindVariableService.setStr(0, "bad_offset");
                        bindVariableService.setStr(1, "UTC");
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getTimestamp(0);
                            }
                            Assert.fail("expected invalid timestamp_floor offset to fail on empty table");
                        } catch (CairoException | SqlException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "invalid offset");
                        }

                        bindVariableService.clear();
                        bindVariableService.setStr(0, "00:00");
                        bindVariableService.setStr(1, "Not/A_Zone");
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getTimestamp(0);
                            }
                            Assert.fail("expected invalid timestamp_floor timezone to fail on empty table");
                        } catch (CairoException | SqlException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "invalid timezone");
                        }
                    }

                    // to_timezone and to_utc with invalid timezone bind variable must fail at open on empty table
                    for (int i = 0, n = tzFunctions.size(); i < n; i++) {
                        final String fn = tzFunctions.getQuick(i);
                        bindVariableService.clear();
                        bindVariableService.setStr(0, "UTC");
                        try (RecordCursorFactory factory = select("SELECT " + fn + "(ts, $1) FROM empty_t")) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                assertCursor(fn + "\n", cursor, factory.getMetadata(), true);
                            }
                            bindVariableService.clear();
                            bindVariableService.setStr(0, "Not/A_Zone");
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getTimestamp(0);
                                }
                                Assert.fail("expected " + fn + "(ts, 'Not/A_Zone') to fail on empty table");
                            } catch (CairoException | SqlException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "invalid timezone");
                            }
                        }
                    }

                    // LIKE and ILIKE with trailing escape bind variable must fail at open on empty table
                    for (int i = 0, n = likeOps.size(); i < n; i++) {
                        final String op = likeOps.getQuick(i);
                        bindVariableService.clear();
                        bindVariableService.setStr(0, "a%");
                        try (RecordCursorFactory factory = select("SELECT s " + op + " $1 FROM empty_t")) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                assertCursor("column\n", cursor, factory.getMetadata(), true);
                            }
                            bindVariableService.clear();
                            bindVariableService.setStr(0, "\\");
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getBool(0);
                                }
                                Assert.fail("expected " + op + " with trailing escape to fail on empty table");
                            } catch (CairoException | SqlException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "LIKE pattern must not end with escape character");
                            }
                        }
                    }

                    // IPv4 containment operators with invalid CIDR bind variable must fail at open on empty table
                    for (int i = 0, n = ipv4Queries.size(); i < n; i++) {
                        final String sql = ipv4Queries.getQuick(i);
                        bindVariableService.clear();
                        bindVariableService.setStr(0, "10.0.0.0/8");
                        try (RecordCursorFactory factory = select(sql)) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                assertCursor("column\n", cursor, factory.getMetadata(), true);
                            }
                            bindVariableService.clear();
                            bindVariableService.setStr(0, "not_a_cidr");
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getBool(0);
                                }
                                Assert.fail("expected " + sql + " with invalid CIDR to fail on empty table");
                            } catch (CairoException | SqlException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "invalid argument");
                            }
                        }
                    }

                    // base64(Ui) requires a positive constant maxLength
                    bindVariableService.clear();
                    try (RecordCursorFactory ignore = select("SELECT base64(b, 0) FROM empty_t")) {
                        Assert.fail("expected base64(b, 0) to fail");
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "maxLength has to be greater than 0");
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testInferredStringBindReboundAsVarcharInCaseAndCoalesceConcurrentExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_str (id INT, s STRING)");
            execute("INSERT INTO t_str VALUES (1, 'one'), (2, NULL)");

            final String sql = "SELECT id, CASE WHEN id = 1 THEN $1 ELSE s END c1, COALESCE($1, s) c2 FROM t_str WHERE (s = $1 OR id > 0) ORDER BY id";
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Leave $1 undefined at compile time so WHERE s = $1 infers its type as STRING
                // with isPredefined == false and CASE/COALESCE reuse that inferred STRING bind.
                bindVariableService.clear();
                try (RecordCursorFactory factory = select(sql)) {
                    Assert.assertEquals(ColumnType.STRING, factory.getMetadata().getColumnType(1));
                    Assert.assertEquals(ColumnType.STRING, factory.getMetadata().getColumnType(2));

                    bindVariableService.setStr(0, "hello");
                    final BindVariableServiceImpl secondBinds = new BindVariableServiceImpl(configuration);
                    secondBinds.setVarchar(0, new Utf8String("world"));
                    try (
                            RecordCursor firstCursor = factory.getCursor(sqlExecutionContext);
                            SqlExecutionContextImpl secondCtx = new SqlExecutionContextImpl(engine, 1)
                    ) {
                        secondCtx.with(AllowAllSecurityContext.INSTANCE, secondBinds, null);
                        secondCtx.setQueryEngine(QueryEngine.BATCH);
                        // Holding firstCursor open forces BatchRecordCursorFactory to build a newExecution()
                        // via FunctionInstantiator while $1 is bound as VARCHAR.
                        try (RecordCursor secondCursor = factory.getCursor(secondCtx)) {
                            final StringSink out2 = new StringSink();
                            TestUtils.assertCursor(
                                    """
                                            id\tc1\tc2
                                            1\tworld\tworld
                                            2\t\tworld
                                            """,
                                    secondCursor,
                                    factory.getMetadata(),
                                    true,
                                    out2
                            );
                        }
                        final StringSink out1 = new StringSink();
                        TestUtils.assertCursor(
                                """
                                        id\tc1\tc2
                                        1\thello\thello
                                        2\t\thello
                                        """,
                                firstCursor,
                                factory.getMetadata(),
                                true,
                                out1
                        );
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testOuterCrossJoinAndZeroOffsetLagLeadSymbolTableNullability() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a_sym (id INT)");
            execute("INSERT INTO a_sym VALUES (1), (2)");
            execute("CREATE TABLE b_sym (id INT, sym SYMBOL)");
            execute("INSERT INTO b_sym VALUES (1, 'x'), (2, 'y')");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Non-equi LEFT JOIN lowers to OUTER_CROSS on BATCH; build sym column can emit NULL.
                try (RecordCursorFactory factory = select("SELECT a.id, b.sym FROM a_sym a LEFT JOIN b_sym b ON a.id > b.id ORDER BY a.id, b.sym")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final SymbolTable sym = cursor.getSymbolTable(1);
                        Assert.assertTrue("expected StaticSymbolTable", sym instanceof StaticSymbolTable);
                        Assert.assertTrue("OUTER_CROSS build symbol table must report containsNullValue()", ((StaticSymbolTable) sym).containsNullValue());

                        final SymbolTable cloned = cursor.newSymbolTable(1);
                        try {
                            Assert.assertTrue("expected StaticSymbolTable from newSymbolTable()", cloned instanceof StaticSymbolTable);
                            Assert.assertTrue("OUTER_CROSS newSymbolTable() must report containsNullValue()", ((StaticSymbolTable) cloned).containsNullValue());
                        } finally {
                            Misc.freeIfCloseable(cloned);
                        }

                        final StringSink out = new StringSink();
                        TestUtils.assertCursor(
                                """
                                        id\tsym
                                        1\t
                                        2\tx
                                        """,
                                cursor,
                                factory.getMetadata(),
                                true,
                                out
                        );
                    }
                }

                // lag(sym, 0) / lead(sym, 0) over non-null symbol never synthesize NULL; lag(sym, 1) does.
                try (RecordCursorFactory factory = select("SELECT sym, lag(sym, 0) OVER (ORDER BY id) l0, lead(sym, 0) OVER (ORDER BY id) d0, lag(sym, 1) OVER (ORDER BY id) l1 FROM b_sym")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(((StaticSymbolTable) cursor.getSymbolTable(1)).containsNullValue());
                        Assert.assertFalse(((StaticSymbolTable) cursor.getSymbolTable(2)).containsNullValue());
                        Assert.assertTrue(((StaticSymbolTable) cursor.getSymbolTable(3)).containsNullValue());
                        final StringSink out = new StringSink();
                        TestUtils.assertCursor(
                                """
                                        sym\tl0\td0\tl1
                                        x\tx\tx\t
                                        y\ty\ty\tx
                                        """,
                                cursor,
                                factory.getMetadata(),
                                true,
                                out
                        );
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testPredefinedStringNoOpCastRejectsVarcharRebind() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_cast (id INT)");
            execute("INSERT INTO t_cast VALUES (1)");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                bindVariableService.clear();
                bindVariableService.setStr(0, "abc");
                try (RecordCursorFactory factory = select("SELECT $1::STRING s FROM t_cast")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("s\nabc\n", cursor, factory.getMetadata(), true);
                    }

                    bindVariableService.clear();
                    bindVariableService.setVarchar(0, new Utf8String("xyz"));
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected TableReferenceOutOfDateException when predefined STRING no-op cast is rebound as VARCHAR");
                    } catch (TableReferenceOutOfDateException expected) {
                        // expected
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testResultBatchEnsureRowsRejectsNonPositiveMaxRows() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = compiler.compile("SELECT x FROM long_sequence(10)", sqlExecutionContext).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final ResultBatch batch = ResultBatch.of(cursor);
                Assert.assertNotNull(batch);
                for (long bad : new long[]{0L, -1L, Long.MIN_VALUE}) {
                    try {
                        batch.ensureRows(bad);
                        Assert.fail("expected IllegalArgumentException for maxRows=" + bad);
                    } catch (IllegalArgumentException expected) {
                        TestUtils.assertContains(expected.getMessage(), "maxRows must be positive");
                    }
                }
                Assert.assertTrue(batch.ensureRows(2));
                Assert.assertTrue(batch.remaining() > 0);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    private static long copyBytes(long dest, byte[] src) {
        for (int i = 0; i < src.length; i++) {
            Unsafe.putByte(dest + i, src[i]);
        }
        return dest;
    }

    private static void writeSliceEntry(long auxAddr, int index, long ptr, int len, boolean isAscii, boolean isNull) {
        final long entry = auxAddr + index * 16L;
        final int header = isNull ? VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL : ((len << 4) | (isAscii ? 2 : 0));
        Unsafe.putInt(entry, header);
        Unsafe.putInt(entry + 4L, 0);
        Unsafe.putLong(entry + 8L, ptr);
    }
}
