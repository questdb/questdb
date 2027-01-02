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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.codegen.SqlCodeGenerator;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

public class MemoizationTest extends AbstractCairoTest {
    @Test
    public void testConstantsSingleReadsAndDisabledPolicy() throws Exception {
        assertMemoryLeak(() -> {
            allowFunctionMemoization();
            createRows();
            assertRowsAndMemoizers("SELECT d+1.0 AS value FROM lp_memo", "value\n4.0\n2.0\n3.0\nnull\n", 0);
            assertRowsAndMemoizers("SELECT 7 AS value FROM lp_memo ORDER BY value", "value\n7\n7\n7\n7\n", 0);
            SqlCodeGenerator.ALLOW_FUNCTION_MEMOIZATION = false;
            try {
                assertRowsAndMemoizers("SELECT d+1.0 AS value FROM lp_memo WHERE d>0.0 ORDER BY value DESC LIMIT 2", "value\n4.0\n3.0\n", 0);
            } finally {
                SqlCodeGenerator.ALLOW_FUNCTION_MEMOIZATION = true;
            }
        });
    }

    @Test
    public void testInterleavedRecordsKeepNumericAndTextCachesSeparate() throws Exception {
        assertMemoryLeak(() -> {
            allowFunctionMemoization();
            createRows();
            final String sql = "SELECT v,v AS v2,s,s AS s2,u,u AS u2 FROM (SELECT d+1.0 AS v,id::STRING AS s,id::VARCHAR AS u FROM lp_memo) WHERE v>0.0";
            assertRowsAndMemoizers(sql, "v\tv2\ts\ts2\tu\tu2\n4.0\t4.0\t1\t1\t1\t1\n2.0\t2.0\t2\t2\t2\t2\n3.0\t3.0\t3\t3\t3\t3\n", 3);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                     RecordCursor other = factory.recordCursorSupportsRandomAccess() ? null : factory.getCursor(sqlExecutionContext)) {
                    final Record a = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    final Record b;
                    if (other == null) {
                        b = cursor.getRecordB();
                        cursor.recordAt(b, a.getRowId());
                    } else {
                        Assert.assertTrue(other.hasNext());
                        b = other.getRecord();
                    }
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(2.0, a.getDouble(0), 0.0);
                    final CharSequence strA = a.getStrA(2);
                    final Utf8Sequence varcharA = a.getVarcharA(4);
                    Assert.assertEquals(4.0, b.getDouble(0), 0.0);
                    final CharSequence strB = b.getStrB(2);
                    final Utf8Sequence varcharB = b.getVarcharB(4);
                    TestUtils.assertEquals("2", strA);
                    TestUtils.assertEquals("1", strB);
                    Assert.assertEquals("2", Utf8s.toString(varcharA));
                    Assert.assertEquals("1", Utf8s.toString(varcharB));
                    Assert.assertEquals(2.0, a.getDouble(0), 0.0);
                    TestUtils.assertEquals("2", a.getStrA(2));
                    Assert.assertEquals("2", Utf8s.toString(a.getVarcharA(4)));
                }
            }
        });
    }

    @Test
    public void testMaterializationBoundariesAndAggregateArguments() throws Exception {
        assertMemoryLeak(() -> {
            allowFunctionMemoization();
            createRows();
            assertRowsAndMemoizers("SELECT sum(v),min(v) FROM (SELECT d+1.0 AS v FROM lp_memo)", "sum\tmin\n9.0\t2.0\n", 1);
            assertRowsAndMemoizers("SELECT s,s AS second FROM (SELECT sum(d+1.0) AS s FROM lp_memo)", "s\tsecond\n9.0\t9.0\n", 0);
            assertRowsAndMemoizers("SELECT l.v,l.v AS second FROM (SELECT id,d+1.0 AS v FROM lp_memo) l JOIN lp_memo r ON(id)",
                    "v\tsecond\n4.0\t4.0\n2.0\t2.0\n3.0\t3.0\nnull\tnull\n", 1);
            assertRowsAndMemoizers("SELECT v FROM (SELECT d+1.0 AS v FROM lp_memo LIMIT 2) WHERE v>0.0", "v\n4.0\n2.0\n", 1);
            assertRowsAndMemoizers("SELECT v FROM (SELECT d+1.0 AS v FROM lp_memo LIMIT 2) ORDER BY v", "v\n2.0\n4.0\n", 1);
            assertRowsAndMemoizers("SELECT v,v AS second FROM ((SELECT d+1.0 AS v FROM lp_memo) UNION ALL (SELECT d+2.0 AS v FROM lp_memo))",
                    "v\tsecond\n4.0\t4.0\n2.0\t2.0\n3.0\t3.0\nnull\tnull\n5.0\t5.0\n3.0\t3.0\n4.0\t4.0\nnull\tnull\n", 2);
        });
    }

    @Test
    public void testMemoizedOwnedFunctionSurvivesCompilerResetCloseAndDataChange() throws Exception {
        assertMemoryLeak(() -> {
            allowFunctionMemoization();
            createRows();
            final String sql = "SELECT CASE WHEN id IN (1,2,3,5) THEN d+1.0 ELSE d END AS value FROM lp_memo WHERE d>0.0 ORDER BY value DESC LIMIT 2";
            RecordCursorFactory retained = null;
            try {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    retained = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                    assertMemoizerCount(retained, 1);
                    assertRowsOnly(retained, "value\n4.0\n3.0\n");
                    try (RecordCursorFactory other = compiler.compile("SELECT d+2.0 AS value FROM lp_memo LIMIT 1", sqlExecutionContext).getRecordCursorFactory()) {
                        assertMemoizerCount(other, 0);
                        assertRowsOnly(other, "value\n5.0\n");
                    }
                    compiler.clear();
                    assertRowsOnly(retained, "value\n4.0\n3.0\n");
                }
                assertRowsOnly(retained, "value\n4.0\n3.0\n");
                execute("INSERT INTO lp_memo VALUES (5,10.0)");
                assertRowsOnly(retained, "value\n11.0\n4.0\n");
            } finally {
                Misc.free(retained);
            }
        });
    }

    @Test
    public void testOrderAndRepeatedColumnReferences() throws Exception {
        assertMemoryLeak(() -> {
            allowFunctionMemoization();
            createRows();
            assertRowsAndMemoizers("SELECT d+1.0 AS value FROM lp_memo WHERE d>0.0 ORDER BY value DESC LIMIT 2", "value\n4.0\n3.0\n", 1);
            assertRowsAndMemoizers("SELECT v,v AS second FROM (SELECT d+1.0 AS v FROM lp_memo)",
                    "v\tsecond\n4.0\t4.0\n2.0\t2.0\n3.0\t3.0\nnull\tnull\n", 1);
            assertRowsAndMemoizers("SELECT v+v AS value FROM (SELECT d+1.0 AS v FROM lp_memo)", "value\n8.0\n4.0\n6.0\nnull\n", 1);
            assertRowsAndMemoizers("SELECT v,v AS second FROM (SELECT d+1.0 AS v FROM lp_memo WHERE d>0.0 ORDER BY v LIMIT 2)",
                    "v\tsecond\n2.0\t2.0\n3.0\t3.0\n", 1);
            assertRowsAndMemoizers("SELECT v FROM (SELECT d+1.0 AS v FROM lp_memo) WHERE v>0.0", "v\n4.0\n2.0\n3.0\n", 1);
            assertRowsAndMemoizers("SELECT d::VARCHAR AS value FROM lp_memo WHERE d>0.0 ORDER BY value", "value\n1.0\n2.0\n3.0\n", 1);
        });
    }

    @Test
    public void testRandomProjectionHasNoRandomAccess() throws Exception {
        // a row read again by its row id would draw new random values, so a projection with any rnd_*() function,
        // rnd_interval() included, offers no random access, unlike the scan below it
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(3))");
            for (String projection : new String[]{"rnd_int()", "rnd_interval()", "rnd_interval()::STRING", "timestamp_shuffle(0, 1_000_000)"}) {
                try (RecordCursorFactory factory = select("SELECT x, " + projection + " r FROM t")) {
                    Assert.assertFalse(projection, factory.recordCursorSupportsRandomAccess());
                }
            }
            // BatchRecordCursorFactory does not expose random access; deterministic projections on LEGACY keep base random access.
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                try (RecordCursorFactory factory = select("SELECT x, x + 1 r FROM t")) {
                    Assert.assertTrue(factory.recordCursorSupportsRandomAccess());
                }
            }
        });
    }

    @Test
    public void testRandomTimestampSortOrdersTheValuesItDrew() throws Exception {
        // timestamp_shuffle() draws a new value on every read: the sort orders the value it read once per row
        final Rnd model = new Rnd(42, 24);
        final long[] values = new long[8];
        for (int i = 0; i < values.length; i++) {
            values[i] = model.nextPositiveLong() % 1_000_000;
        }
        Arrays.sort(values);
        final StringSink expected = new StringSink();
        expected.put("t\n");
        for (long value : values) {
            MicrosFormatUtils.appendDateTimeUSec(expected, value);
            expected.put('\n');
        }
        assertMemoryLeak(() -> {
            try (RecordCursorFactory factory = select("SELECT timestamp_shuffle(0, 1_000_000) t FROM long_sequence(8) ORDER BY t")) {
                // the function takes the context's generator when the cursor opens
                sqlExecutionContext.setRandom(new Rnd(42, 24));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                }
            }
        });
    }

    @Test
    public void testSharedPolicyHonoursFunctionRequestAndTransfersOwnership() throws Exception {
        assertMemoryLeak(() -> {
            allowFunctionMemoization();
            final ObjList<TrackingDouble> instances = new ObjList<>();
            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            descriptors.add(new FunctionFactoryDescriptor(new RecordFreeFunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.ROW;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.DOUBLE;
                }

                @Override
                public String getSignature() {
                    return "lp_memo_requested()";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final TrackingDouble function = new TrackingDouble();
                    instances.add(function);
                    return function;
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("lp_memo_requested", descriptors);
            try {
                final String sql = "SELECT lp_memo_requested() AS value FROM long_sequence(2)";
                try (RecordCursorFactory factory = select(sql)) {
                    assertMemoizerCount(factory, 1);
                    final TrackingDouble requested = instances.getLast();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1.0, record.getDouble(0), 0.0);
                        Assert.assertEquals(1.0, record.getDouble(0), 0.0);
                        Assert.assertEquals(sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? 2 : 1, requested.readCount);
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2.0, record.getDouble(0), 0.0);
                    }
                    Assert.assertEquals(0, requested.closeCount);
                }
                for (int i = 0, n = instances.size(); i < n; i++) {
                    Assert.assertEquals(1, instances.getQuick(i).closeCount);
                }
                SqlCodeGenerator.ALLOW_FUNCTION_MEMOIZATION = false;
                try (RecordCursorFactory factory = select(sql)) {
                    assertMemoizerCount(factory, 0);
                } finally {
                    SqlCodeGenerator.ALLOW_FUNCTION_MEMOIZATION = true;
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("lp_memo_requested");
            }
        });
    }

    @Test
    public void testStoredBinaryColumnReadTwiceIsNotMemoized() throws Exception {
        assertMemoryLeak(() -> {
            allowFunctionMemoization();
            execute("CREATE TABLE lp_bin AS (SELECT x, rnd_bin(16, 16, 0) b FROM long_sequence(3))");
            assertRowsAndMemoizers("SELECT length(z) + y n, length(z) m FROM (SELECT b z, x + 1 y FROM lp_bin)",
                    "n\tm\n18\t16\n19\t16\n20\t16\n", 0);
            assertRowsAndMemoizers("SELECT count() FROM (SELECT z, z z2, y FROM (SELECT b z, x + 1 y FROM lp_bin)) WHERE base64(z, 100) <> base64(z2, 100)",
                    "count\n0\n", 0);
            assertRowsAndMemoizers("SELECT count() FROM (SELECT rnd_bin(16, 16, 0) v, v v2 FROM long_sequence(50)) WHERE base64(v, 100) <> base64(v2, 100)",
                    "count\n0\n", 1);
        });
    }

    @Test
    public void testVolatileBinaryLengthNullnessAndContentDescribeOneSample() throws Exception {
        assertMemoryLeak(() -> {
            final String source = "(SELECT rnd_bin(1, 1_024, 2) b FROM long_sequence(1_000))";
            assertRowsAndMemoizers("SELECT count() FROM (SELECT length(b) l, base64(b, 2_048) s FROM " + source + ")"
                    + " WHERE CASE WHEN l = -1 THEN s IS NOT NULL ELSE s IS NULL OR length(s) <> (l + 2) / 3 * 4 END", "count\n0\n", 1);
            assertRowsAndMemoizers("SELECT count() FROM (SELECT base64(b, 2_048) s, length(b) l FROM " + source + ")"
                    + " WHERE CASE WHEN s IS NULL THEN l <> -1 ELSE length(s) <> (l + 2) / 3 * 4 END", "count\n0\n", 1);
            assertRowsAndMemoizers("SELECT count() FROM (SELECT b IS NULL n, length(b) l, base64(b, 2_048) s1, base64(b, 2_048) s2 FROM " + source + ")"
                    + " WHERE s1 <> s2 OR (s1 IS NULL) <> n OR n <> (l = -1)", "count\n0\n", 1);

            final ByteCountingRnd rnd = new ByteCountingRnd();
            sqlExecutionContext.setRandom(rnd);
            try (RecordCursorFactory factory = select("SELECT length(b) l, b IS NULL n, b, base64(b, 3) p, base64(b, 2_048) s FROM " + source);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                assertMemoizerCount(factory, 1);
                final Record record = cursor.getRecord();
                final StringSink encoded = new StringSink();
                int nullCount = 0;
                while (cursor.hasNext()) {
                    final long generated = rnd.byteCount;
                    final long length = record.getLong(0);
                    final boolean isNull = record.getBool(1);
                    final BinarySequence bin = record.getBin(2);
                    Assert.assertEquals(generated, rnd.byteCount);
                    Assert.assertEquals(length == -1, isNull);
                    if (isNull) {
                        nullCount++;
                        Assert.assertNull(bin);
                        Assert.assertNull(record.getStrA(3));
                        Assert.assertNull(record.getStrA(4));
                    } else {
                        Assert.assertEquals(length, bin.length());
                        final String prefix = record.getStrA(3).toString();
                        Assert.assertEquals(generated + Math.min(3, length), rnd.byteCount);
                        final CharSequence s = record.getStrA(4);
                        Assert.assertEquals(generated + length, rnd.byteCount);
                        Assert.assertTrue(Chars.startsWith(s, prefix));
                        encoded.clear();
                        Chars.base64Encode(bin, 2_048, encoded);
                        TestUtils.assertEquals(encoded, s);
                        Assert.assertEquals(length, record.getLong(0));
                        Assert.assertEquals(generated + length, rnd.byteCount);
                    }
                }
                Assert.assertTrue(nullCount > 0);
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testVolatileBinaryReadForLengthAndNullnessGeneratesNoPayload() throws Exception {
        assertMemoryLeak(() -> {
            final ByteCountingRnd rnd = new ByteCountingRnd();
            sqlExecutionContext.setRandom(rnd);
            try {
                final StringSink expected = new StringSink();
                expected.put("column\n");
                for (int i = 0; i < 10_000; i++) {
                    expected.put("131072\n");
                }
                assertRowsAndMemoizers("SELECT length(b) + length(b) FROM (SELECT rnd_bin(65_536, 65_536, 0) b FROM long_sequence(10_000))",
                        expected.toString(), 1);
                assertRowsAndMemoizers("SELECT count() FROM (SELECT b IS NULL n, length(b) l FROM (SELECT rnd_bin(65_536, 65_536, 2) b FROM long_sequence(1_000)))"
                        + " WHERE n <> (l = -1)", "count\n0\n", 1);
                Assert.assertEquals(0, rnd.byteCount);
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testVolatileValueOfEveryTypeReadTwiceIsEvaluatedOnce() throws Exception {
        assertMemoryLeak(() -> {
            final String[][] cases = {
                    {"rnd_boolean()", "v <> v2"},
                    {"rnd_byte()", "v <> v2"},
                    {"rnd_short()", "v <> v2"},
                    {"rnd_char()", "v <> v2"},
                    {"rnd_int(0, 1_000_000, 2)", "v <> v2"},
                    {"rnd_long(0, 1_000_000, 2)", "v <> v2"},
                    {"rnd_date('2020-01-01'::DATE, '2021-01-01'::DATE, 2)", "v <> v2"},
                    {"rnd_timestamp('2020-01-01', '2021-01-01', 2)", "v <> v2"},
                    {"rnd_timestamp_ns('2020-01-01', '2021-01-01', 2)", "v <> v2"},
                    {"rnd_float(2)", "v <> v2"},
                    {"rnd_double(2)", "v <> v2"},
                    {"rnd_str(5, 5, 2)", "v <> v2"},
                    {"rnd_symbol(10, 5, 5, 2)", "v <> v2"},
                    {"list('a', 'b', 'c')", "v <> v2"},
                    {"rnd_varchar(5, 5, 2)", "v <> v2"},
                    {"rnd_long256()", "v <> v2"},
                    {"rnd_geohash(5)", "v <> v2"},
                    {"rnd_geohash(10)", "v <> v2"},
                    {"rnd_geohash(20)", "v <> v2"},
                    {"rnd_geohash(30)", "v <> v2"},
                    {"rnd_bin(10, 10, 2)", "base64(v, 100) <> base64(v2, 100)", "base64(v, 100)"},
                    {"rnd_uuid4(2)", "v <> v2"},
                    {"to_long128(rnd_long(0, 1, 0), rnd_long(0, 1, 0))", "v <> v2", "v = to_long128(0, 0)"},
                    {"rnd_ipv4('10.0.0.0/8', 2)", "v <> v2"},
                    {"rnd_double_array(1, 0, 0, 3)", "v[1] <> v2[1]"},
                    {"rnd_decimal(2, 1, 2)", "v <> v2"},
                    {"rnd_decimal(4, 1, 2)", "v <> v2"},
                    {"rnd_decimal(9, 2, 2)", "v <> v2"},
                    {"rnd_decimal(18, 2, 2)", "v <> v2"},
                    {"rnd_decimal(30, 2, 2)", "v <> v2"},
                    {"rnd_decimal(60, 2, 2)", "v <> v2"},
                    {"rnd_interval()", "v::STRING <> v2::STRING"},
            };
            for (String[] c : cases) {
                final String key = c.length > 2 ? c[2] : "v";
                assertRowsAndMemoizers("SELECT count_distinct(coalesce((" + key + ")::STRING, 'NULL')) > 1 changed, sum((" + c[1] + ")::INT) mismatched"
                        + " FROM (SELECT " + c[0] + " v, v v2 FROM long_sequence(50))", "changed\tmismatched\ntrue\t0\n", 1);
            }
        });
    }

    @Test
    public void testVolatileValueReadTwiceIsEvaluatedOnce() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRowsAndMemoizers("SELECT r = r2 AND r + 1 = r3 eq, count() FROM (SELECT rnd_int(1, 1_000_000, 0) r, r r2, r + 1 r3 FROM lp_memo)",
                    "eq\tcount\ntrue\t4\n", 1);
            assertRowsAndMemoizers("SELECT count() FROM (SELECT rnd_int(1, 3, 0) k, k k2 FROM lp_memo) WHERE k <> k2", "count\n0\n", 1);
            assertRowsAndMemoizers("SELECT k = k2 eq, count() FROM (SELECT rnd_int(1, 3, 0) k, k k2 FROM lp_memo) GROUP BY k = k2",
                    "eq\tcount\ntrue\t4\n", 1);
            assertRowsAndMemoizers("SELECT count() FROM (SELECT rnd_int(1, 1_000_000, 0) r, r r2 FROM lp_memo ORDER BY r) WHERE r <> r2", "count\n0\n", 1);
            assertRowsAndMemoizers("SELECT count() FROM (SELECT rnd_geohash(10) g, g g2 FROM lp_memo) WHERE g <> g2", "count\n0\n", 1);
            assertRowsAndMemoizers("SELECT v, v AS v2 FROM (SELECT d + 1.0 AS v FROM lp_memo)", "v\tv2\n4.0\t4.0\n2.0\t2.0\n3.0\t3.0\nnull\tnull\n", 0);
        });
    }

    @Test
    public void testVolatileMemoizationAcrossJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 AS (SELECT x::INT AS id FROM long_sequence(200))");
            execute("CREATE TABLE t2 AS (SELECT x::INT AS id FROM long_sequence(3))");
            execute("CREATE TABLE t2b AS (SELECT x::BYTE AS id FROM long_sequence(3))");

            final String repeatProjectionSql = "SELECT a.r, a.r AS r2 FROM (SELECT id, rnd_byte(1, 100) AS r FROM t1) a JOIN t1 b ON a.id = b.id";
            try (RecordCursorFactory factory = select(repeatProjectionSql);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                assertMemoizerCount(factory, 1);
                final Record record = cursor.getRecord();
                int rowCount = 0;
                while (cursor.hasNext()) {
                    Assert.assertEquals(record.getByte(0), record.getByte(1));
                    rowCount++;
                }
                Assert.assertEquals(200, rowCount);
            }

            final String joinKeySql = "SELECT a.r, b.id FROM (SELECT rnd_byte(1, 3) AS r FROM t1) a JOIN t2b b ON a.r = b.id";
            try (RecordCursorFactory factory = select(joinKeySql);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                assertMemoizerCount(factory, 1);
                final Record record = cursor.getRecord();
                int rowCount = 0;
                while (cursor.hasNext()) {
                    Assert.assertEquals(record.getByte(0), record.getByte(1));
                    rowCount++;
                }
                Assert.assertEquals(200, rowCount);
            }

            assertRowsAndMemoizers(
                    "SELECT count() FROM (SELECT a.r, b.id FROM (SELECT id, rnd_byte(1, 100) AS r FROM t1) a"
                            + " LEFT JOIN t2 b ON a.id = b.id AND a.r > b.id) WHERE id IS NOT NULL AND r <= id",
                    "count\n0\n",
                    1
            );
            assertRowsAndMemoizers(
                    "SELECT count() FROM (SELECT a.r, b.id FROM (SELECT id, rnd_byte(1, 100) AS r FROM t1) a"
                            + " JOIN t1 b ON a.id = b.id AND a.r > b.id) WHERE r <= id",
                    "count\n0\n",
                    1
            );

            // A volatile join key in a full-fat Hash Join must be memoized on both sides so
            // matched output rows agree with the keys hashed and probed.
            assertRowsAndMemoizers(
                    "SELECT count() FROM (WITH x AS (SELECT rnd_int() a, rnd_symbol(4,4,4,2) s FROM long_sequence(50)) "
                            + "SELECT x1.s s1, x2.s s2 FROM x x1 JOIN x x2 ON (s)) WHERE s1 <> s2",
                    "count\n0\n",
                    2
            );
        });
    }

    private void assertMemoizerCount(RecordCursorFactory factory, int expected) {
        final TextPlanSink sink = new TextPlanSink();
        sink.of(factory, sqlExecutionContext);
        final String plan = sink.getSink().toString();
        int count = 0;
        for (int offset = 0; (offset = plan.indexOf("memoize(", offset)) >= 0; offset += 8) {
            count++;
        }
        Assert.assertEquals(plan, sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? 0 : expected, count);
    }

    private void assertRowsAndMemoizers(String sql, String expected, int memoizerCount) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            assertMemoizerCount(factory, memoizerCount);
            assertRowsOnly(factory, expected);
        }
    }

    private void createRows() throws Exception {
        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        execute("CREATE TABLE lp_memo(id INT,d DOUBLE)");
        execute("INSERT INTO lp_memo VALUES (1,3.0),(2,1.0),(3,2.0),(4,null)");
    }

    private static final class ByteCountingRnd extends Rnd {
        private long byteCount;

        @Override
        public byte nextByte() {
            byteCount++;
            return super.nextByte();
        }
    }

    private static final class TrackingDouble extends DoubleFunction implements RecordFreeFunctionFactory.Num {
        private int closeCount;
        private int readCount;

        @Override
        public void close() {
            closeCount++;
        }

        @Override
        public double getDouble(Record rec) {
            return Double.longBitsToDouble(getLong());
        }

        @Override
        public long getLong() {
            return Double.doubleToRawLongBits(++readCount);
        }

        @Override
        public boolean shouldMemoize() {
            return true;
        }
    }
}
