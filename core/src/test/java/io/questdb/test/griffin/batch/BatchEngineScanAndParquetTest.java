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


import io.questdb.BuildInformation;
import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.arr.VarcharArrayParser;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.pool.ResourcePoolSupervisor;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cutlass.pgwire.PGOids;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchUnionAllSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.catalogue.Constants;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.date.SleepFunctionFactory;
import io.questdb.griffin.engine.functions.finance.FinanceUtils;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.Decimals;
import io.questdb.std.DirectIntList;
import io.questdb.std.DoubleList;
import io.questdb.std.Files;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Long256Impl;
import io.questdb.std.Long256Util;
import io.questdb.std.LongHashSet;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.Uuid;
import io.questdb.std.Vect;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.io.RandomAccessFile;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;


public class BatchEngineScanAndParquetTest extends AbstractBatchEngineTest {
    @Test
    public void testArrayColumnTransforms() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x, array[x::double, 2d, 5d] a, array[[1d, 3d, 2d],[8d, 7d, 4d]] m,"
                    + " array[1d, 2d, 3d] b, (x%3)::int i from long_sequence(4103))");
            execute("insert into t values (4104, null, null, null, 1)");
            final String filter = " from t where x%61=1 or x=4104 order by x desc";
            final LongList xs = new LongList();
            xs.add(4104L);
            for (long x = 4088; x >= 1; x -= 61) {
                xs.add(x);
            }
            final StringSink q1 = new StringSink();
            final StringSink q2 = new StringSink();
            final StringSink q3 = new StringSink();
            final StringSink q4 = new StringSink();
            final StringSink q5 = new StringSink();
            for (int row = 0, n = xs.size(); row < n; row++) {
                final long x = xs.getQuick(row);
                final boolean isNull = x == 4104;
                final int i = isNull ? 1 : (int) (x % 3);
                final double xd = (double) x;
                // q1: x, a+b, a-b, a*b, a/b, m+a, a+i, i+a, a-i, i-a, a*i, i*a, a/i, i/a, -a
                q1.put(x);
                if (isNull) {
                    q1.put("\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\n");
                } else {
                    q1.put('\t');
                    appendArray1d(q1, xd + 1.0, 4.0, 8.0);
                    q1.put('\t');
                    appendArray1d(q1, xd - 1.0, 0.0, 2.0);
                    q1.put('\t');
                    appendArray1d(q1, xd, 4.0, 15.0);
                    q1.put('\t');
                    appendArray1d(q1, xd, 1.0, 5.0 / 3.0);
                    q1.put('\t');
                    q1.put('[');
                    appendArray1d(q1, 1.0 + xd, 5.0, 7.0);
                    q1.put(',');
                    appendArray1d(q1, 8.0 + xd, 9.0, 9.0);
                    q1.put(']');
                    q1.put('\t');
                    appendArray1d(q1, xd + i, 2.0 + i, 5.0 + i);
                    q1.put('\t');
                    appendArray1d(q1, i + xd, i + 2.0, i + 5.0);
                    q1.put('\t');
                    appendArray1d(q1, xd - i, 2.0 - i, 5.0 - i);
                    q1.put('\t');
                    appendArray1d(q1, i - xd, i - 2.0, i - 5.0);
                    q1.put('\t');
                    appendArray1d(q1, xd * i, 2.0 * i, 5.0 * i);
                    q1.put('\t');
                    appendArray1d(q1, i * xd, i * 2.0, i * 5.0);
                    q1.put('\t');
                    appendArray1d(q1, xd / i, 2.0 / i, 5.0 / i);
                    q1.put('\t');
                    appendArray1d(q1, i / xd, i / 2.0, i / 5.0);
                    q1.put('\t');
                    appendArray1d(q1, -xd, -2.0, -5.0);
                    q1.put('\n');
                }
                // q2: x, a[i+1], m[1][i+1], m[1:3,2], transpose(m), flatten(transpose(m)),
                //     matmul(m,transpose(m)), array_reverse(m), array_sort(m), array_sort(m,true), array_sort(m,false,true)
                q2.put(x);
                if (isNull) {
                    q2.put("\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\n");
                } else {
                    final double aElem = i == 0 ? xd : (i == 1 ? 2.0 : 5.0);
                    final double mElem = i == 0 ? 1.0 : (i == 1 ? 3.0 : 2.0);
                    q2.put('\t').put(aElem).put('\t').put(mElem)
                            .put("\t[3.0,7.0]\t[[1.0,8.0],[3.0,7.0],[2.0,4.0]]\t[1.0,8.0,3.0,7.0,2.0,4.0]")
                            .put("\t[[14.0,37.0],[37.0,129.0]]\t[[2.0,3.0,1.0],[4.0,7.0,8.0]]")
                            .put("\t[[1.0,2.0,3.0],[4.0,7.0,8.0]]\t[[3.0,2.0,1.0],[8.0,7.0,4.0]]")
                            .put("\t[[1.0,2.0,3.0],[4.0,7.0,8.0]]\n");
                }
                // q3: x, shift(a,i), shift(a,i,5d), array_cum_sum(m), round(m,i), round(a,-1),
                //     array_position(b, x::double), insertion_point(b,2d), insertion_point(b,2d,i=1), a=b, a<>b, a!=b
                q3.put(x);
                if (isNull) {
                    q3.put("\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\ttrue\tfalse\tfalse\n");
                } else {
                    q3.put('\t');
                    if (i == 0) {
                        appendArray1d(q3, xd, 2.0, 5.0);
                    } else if (i == 1) {
                        appendArray1d(q3, Double.NaN, xd, 2.0);
                    } else {
                        appendArray1d(q3, Double.NaN, Double.NaN, xd);
                    }
                    q3.put('\t');
                    if (i == 0) {
                        appendArray1d(q3, xd, 2.0, 5.0);
                    } else if (i == 1) {
                        appendArray1d(q3, 5.0, xd, 2.0);
                    } else {
                        appendArray1d(q3, 5.0, 5.0, xd);
                    }
                    q3.put("\t[1.0,4.0,6.0,14.0,21.0,25.0]\t[[1.0,3.0,2.0],[8.0,7.0,4.0]]\t");
                    appendArray1d(q3, Numbers.roundHalfUp(xd, -1), Numbers.roundHalfUp(2.0, -1), Numbers.roundHalfUp(5.0, -1));
                    q3.put('\t');
                    if (x == 1) {
                        q3.put(1);
                    } else {
                        q3.put("null");
                    }
                    q3.put('\t').put(3).put('\t').put(i == 1 ? 2 : 3).put("\tfalse\ttrue\ttrue\n");
                }
                // q4 (without x=4104): x, array_elem_avg(a,b), array_elem_min(a,b), array_elem_max(a,b),
                //     array_elem_sum(a,b), array_build(2, i+1, a, x::double), array[x::double,i::double], array[a,b]
                if (!isNull) {
                    q4.put(x).put('\t');
                    appendArray1d(q4, (xd + 1.0) / 2.0, 2.0, 4.0);
                    q4.put('\t');
                    appendArray1d(q4, Math.min(xd, 1.0), 2.0, 3.0);
                    q4.put('\t');
                    appendArray1d(q4, Math.max(xd, 1.0), 2.0, 5.0);
                    q4.put('\t');
                    appendArray1d(q4, xd + 1.0, 4.0, 8.0);
                    q4.put("\t[");
                    if (i == 0) {
                        appendArray1d(q4, xd);
                        q4.put(',');
                        appendArray1d(q4, xd);
                    } else if (i == 1) {
                        appendArray1d(q4, xd, 2.0);
                        q4.put(',');
                        appendArray1d(q4, xd, xd);
                    } else {
                        appendArray1d(q4, xd, 2.0, 5.0);
                        q4.put(',');
                        appendArray1d(q4, xd, xd, xd);
                    }
                    q4.put("]\t");
                    appendArray1d(q4, xd, (double) i);
                    q4.put("\t[");
                    appendArray1d(q4, xd, 2.0, 5.0);
                    q4.put(",[1.0,2.0,3.0]]\n");
                }
                // q5: x, a::string, a::varchar, (a::string)::double[], x::double::double[][], b::double[][]
                q5.put(x).put('\t');
                if (isNull) {
                    q5.put("\t\tnull\t[[4104.0]]\tnull\n");
                } else {
                    final StringSink aStr = new StringSink();
                    appendArray1d(aStr, xd, 2.0, 5.0);
                    q5.put(aStr).put('\t').put(aStr).put('\t').put(aStr).put("\t[[")
                            .put(xd).put("]]\t[[1.0,2.0,3.0]]\n");
                }
            }
            assertBatchData("select x, a+b, a-b, a*b, a/b, m+a, a+i, i+a, a-i, i-a, a*i, i*a, a/i, i/a, -a" + filter, q1.toString(), 15);
            assertBatchData("select x, a[i+1], m[1][i+1], m[1:3,2], transpose(m), flatten(transpose(m)),"
                    + " matmul(m,transpose(m)), array_reverse(m), array_sort(m), array_sort(m,true), array_sort(m,false,true)" + filter, q2.toString(), 11);
            assertBatchData("select x, shift(a,i), shift(a,i,5d), array_cum_sum(m), round(m,i), round(a,-1),"
                    + " array_position(b, x::double), insertion_point(b,2d), insertion_point(b,2d,i=1), a=b, a<>b, a!=b" + filter, q3.toString(), 12);
            assertBatchData("select x, array_elem_avg(a,b),array_elem_min(a,b),array_elem_max(a,b),array_elem_sum(a,b),"
                    + " array_build(2, i+1, a, x::double), array[x::double,i::double], array[a,b]" + filter.replace(" or x=4104", ""), q4.toString(), 8);
            assertBatchData("select x, a::string, a::varchar, (a::string)::double[], x::double::double[][], b::double[][]" + filter, q5.toString(), 6);
            assertBatch("select array[x::double, ('bad' || x)::double][1] a from t limit 2", "a\n1.0\n2.0\n", null);
            execute("create table texts(s string, v varchar, k symbol)");
            execute("insert into texts values ('{2,4}', '{3,5}', '{6,8}'), ('x','x','x'), (null,null,null)");
            assertBatchData("select s::double[], v::double[], k::double[], s::double[][], v::double[][], k::double[][] from texts",
                    "[2.0,4.0]\t[3.0,5.0]\t[6.0,8.0]\tnull\tnull\tnull\n"
                            + "null\tnull\tnull\tnull\tnull\tnull\n"
                            + "null\tnull\tnull\tnull\tnull\tnull\n", 6);
            assertBatchData("select round(array[[1d,2d]], null::varchar) from texts",
                    "[[null,null]]\n[[null,null]]\n[[null,null]]\n", 1);
            assertBatch("select current_schemas((select max(x)>0 from t)) s", "s\n{public}\n", null);
            assertBatch("select ('{a,b}'::text[])[i] a, current_schemas(false)[i] b from t where i<2 limit 3",
                    "a\tb\nb\tpublic\na\tpublic\nb\tpublic\n", null);
        });
    }

    @Test
    public void testBackwardScanMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute(allTypesTable(5_000, "HOUR"));
            // Snapshot the 5,000 native rows in forward order before Parquet conversion and schema evolution
            final int totalRows = 8_000;
            final String[] fullRows = new String[totalRows];
            final int[] aInts = new int[totalRows];
            final String[] aVarchars = new String[totalRows];
            final int[] extras = new int[totalRows];
            final long[] timestamps = new long[totalRows];
            final String[] fullHeader = new String[1];
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT * FROM all_types");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final RecordMetadata meta = factory.getMetadata();
                    final StringSink hdr = new StringSink();
                    CursorPrinter.println(meta, hdr);
                    fullHeader[0] = hdr.toString().substring(0, hdr.length() - 1) + "\textra\n";
                    final int intCol = meta.getColumnIndex("a_int");
                    final int vcCol = meta.getColumnIndex("a_varchar");
                    final int tsCol = meta.getColumnIndex("ts");
                    final StringSink line = new StringSink();
                    final Record record = cursor.getRecord();
                    int idx = 0;
                    while (cursor.hasNext()) {
                        line.clear();
                        CursorPrinter.println(record, meta, line);
                        fullRows[idx] = line.toString().substring(0, line.length() - 1) + "\tnull\n";
                        aInts[idx] = record.getInt(intCol);
                        final var vc = record.getVarcharA(vcCol);
                        aVarchars[idx] = vc != null ? vc.toString() : "";
                        extras[idx] = Numbers.INT_NULL;
                        timestamps[idx] = record.getTimestamp(tsCol);
                        idx++;
                    }
                    Assert.assertEquals(5_000, idx);
                }
            });
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T05:00'");
            execute("ALTER TABLE all_types ADD COLUMN extra INT");
            execute("INSERT INTO all_types (a_int, extra, ts) SELECT x::int, x::int, timestamp_sequence('2024-01-02', 1_000_000) FROM long_sequence(3_000)");
            final long baseTs2 = MicrosTimestampDriver.floor("2024-01-02");
            final StringSink tsSink = new StringSink();
            for (int x = 1; x <= 3_000; x++) {
                final int idx = 5_000 + x - 1;
                final long ts = baseTs2 + (x - 1) * 1_000_000L;
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, ts);
                fullRows[idx] = "false\t0\t0\t\t" + x + "\t\tnull\tnull\t\tnull\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\tnull\t" + tsSink + "\t" + x + "\n";
                aInts[idx] = x;
                aVarchars[idx] = "";
                extras[idx] = x;
                timestamps[idx] = ts;
            }
            execute("CREATE TABLE empty (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            // 1. SELECT * FROM all_types ORDER BY ts DESC
            final StringSink sb = new StringSink();
            sb.put(fullHeader[0]);
            for (int i = totalRows - 1; i >= 0; i--) {
                sb.put(fullRows[i]);
            }
            assertBatch("SELECT * FROM all_types ORDER BY ts DESC", sb.toString(), "ts", true);
            // 2. SELECT a_int, a_varchar, extra, ts FROM all_types WHERE a_int % 3 = 0 ORDER BY ts DESC
            sb.clear();
            sb.put("a_int\ta_varchar\textra\tts\n");
            for (int i = totalRows - 1; i >= 0; i--) {
                if (aInts[i] != Numbers.INT_NULL && aInts[i] % 3 == 0) {
                    sb.put(aInts[i]).put('\t').put(aVarchars[i]).put('\t').put(extras[i]).put('\t');
                    MicrosTimestampDriver.INSTANCE.append(sb, timestamps[i]);
                    sb.put('\n');
                }
            }
            assertBatch("SELECT a_int, a_varchar, extra, ts FROM all_types WHERE a_int % 3 = 0 ORDER BY ts DESC", sb.toString(), "ts", true);
            // 3. SELECT a_int * 2 b, ts FROM all_types ORDER BY ts DESC
            sb.clear();
            sb.put("b\tts\n");
            for (int i = totalRows - 1; i >= 0; i--) {
                sb.put(aInts[i] == Numbers.INT_NULL ? Numbers.INT_NULL : aInts[i] * 2).put('\t');
                MicrosTimestampDriver.INSTANCE.append(sb, timestamps[i]);
                sb.put('\n');
            }
            assertBatch("SELECT a_int * 2 b, ts FROM all_types ORDER BY ts DESC", sb.toString(), "ts", true);
            // 4. SELECT a_int FROM all_types ORDER BY ts DESC
            sb.clear();
            sb.put("a_int\n");
            for (int i = totalRows - 1; i >= 0; i--) {
                sb.put(aInts[i]).put('\n');
            }
            assertBatch("SELECT a_int FROM all_types ORDER BY ts DESC", sb.toString(), null);
            // 5. SELECT a_int, ts FROM all_types ORDER BY ts DESC LIMIT 7
            sb.clear();
            sb.put("a_int\tts\n");
            for (int i = totalRows - 1; i >= totalRows - 7; i--) {
                sb.put(aInts[i]).put('\t');
                MicrosTimestampDriver.INSTANCE.append(sb, timestamps[i]);
                sb.put('\n');
            }
            assertBatch("SELECT a_int, ts FROM all_types ORDER BY ts DESC LIMIT 7", sb.toString(), "ts", true);
            // 6. SELECT a_int, ts FROM all_types ORDER BY ts DESC LIMIT -7
            sb.clear();
            sb.put("a_int\tts\n");
            for (int i = 6; i >= 0; i--) {
                sb.put(aInts[i]).put('\t');
                MicrosTimestampDriver.INSTANCE.append(sb, timestamps[i]);
                sb.put('\n');
            }
            assertBatch("SELECT a_int, ts FROM all_types ORDER BY ts DESC LIMIT -7", sb.toString(), "ts", true);
            // 7. SELECT a_int, ts FROM all_types ORDER BY ts DESC LIMIT 3, 9
            sb.clear();
            sb.put("a_int\tts\n");
            for (int rank = 3; rank < 9; rank++) {
                final int i = totalRows - 1 - rank;
                sb.put(aInts[i]).put('\t');
                MicrosTimestampDriver.INSTANCE.append(sb, timestamps[i]);
                sb.put('\n');
            }
            assertBatch("SELECT a_int, ts FROM all_types ORDER BY ts DESC LIMIT 3, 9", sb.toString(), "ts", true);
            // 8. SELECT a_int, ts FROM all_types WHERE a_int > 4_990 ORDER BY ts DESC LIMIT 4
            assertBatch("SELECT a_int, ts FROM all_types WHERE a_int > 4_990 ORDER BY ts DESC LIMIT 4", "a_int\tts\n", "ts", true);
            // 9. SELECT a_int, ts FROM all_types WHERE ts >= '2024-01-01T05:00' AND ts < '2024-01-01T09:00' ORDER BY ts DESC
            final long tsLo = MicrosTimestampDriver.floor("2024-01-01T05:00");
            final long tsHi = MicrosTimestampDriver.floor("2024-01-01T09:00");
            sb.clear();
            sb.put("a_int\tts\n");
            for (int i = totalRows - 1; i >= 0; i--) {
                if (timestamps[i] >= tsLo && timestamps[i] < tsHi) {
                    sb.put(aInts[i]).put('\t');
                    MicrosTimestampDriver.INSTANCE.append(sb, timestamps[i]);
                    sb.put('\n');
                }
            }
            assertBatch("SELECT a_int, ts FROM all_types WHERE ts >= '2024-01-01T05:00' AND ts < '2024-01-01T09:00' ORDER BY ts DESC", sb.toString(), "ts", true);
            // 10. SELECT count() c, sum(a_int) s FROM (SELECT a_int FROM all_types ORDER BY ts DESC LIMIT 100)
            long sum100 = 0;
            for (int i = totalRows - 1; i >= totalRows - 100; i--) {
                if (aInts[i] != Numbers.INT_NULL) {
                    sum100 += aInts[i];
                }
            }
            assertBatch("SELECT count() c, sum(a_int) s FROM (SELECT a_int FROM all_types ORDER BY ts DESC LIMIT 100)",
                    "c\ts\n100\t" + sum100 + "\n", null);
            // 11. SELECT * FROM empty ORDER BY ts DESC
            assertBatch("SELECT * FROM empty ORDER BY ts DESC", "a\tts\n", "ts", true);
            // 12. Bind variable filter
            final long tsBound = MicrosTimestampDriver.floor("2024-01-01T11:30");
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, tsBound);
            sb.clear();
            sb.put("a_int\tts\n");
            for (int i = totalRows - 1; i >= 0; i--) {
                if (timestamps[i] > tsBound) {
                    sb.put(aInts[i]).put('\t');
                    MicrosTimestampDriver.INSTANCE.append(sb, timestamps[i]);
                    sb.put('\n');
                }
            }
            assertBatch("SELECT a_int, ts FROM all_types WHERE ts > $1 ORDER BY ts DESC", sb.toString(), "ts", true);
            assertExplain("SELECT * FROM all_types ORDER BY ts DESC", """
                    -----------------------------------------
                    | Id | Operation  | Table     | Workers |
                    -----------------------------------------
                    |  0 | Table Scan | all_types |       1 |
                    -----------------------------------------
                    
                      0 - order: ts desc
                    
                    Note
                      - output ordered by ts desc
                    """);
            assertExplain("SELECT * FROM all_types WHERE ts >= '2024-01-01T05:00' AND a_int > 0 ORDER BY ts DESC", """
                    --------------------------------------------
                    | Id | Operation     | Table     | Workers |
                    --------------------------------------------
                    |* 0 | Interval Scan | all_types |       1 |
                    --------------------------------------------
                    
                      0 - intervals: ts in [2024-01-01T05:00:00Z, +inf)
                          filter: a_int > 0
                          order: ts desc
                          dictionary filter: a_int > 0
                          read after filter: a_boolean, a_byte, a_short, a_char, a_ipv4, a_float, a_long, a_date, a_double, a_geobyte, a_geoshort, a_geoint, a_geolong, a_decimal8, a_decimal16, a_decimal32, a_decimal64, a_decimal128, a_decimal256, a_uuid, a_long128, a_long256, a_string, a_varchar, a_binary, a_symbol, a_array, ts, extra
                    
                    Note
                      - output ordered by ts desc
                    """);
            execute("CREATE TABLE nt (id INT, ts TIMESTAMP, other TIMESTAMP_NS)");
            execute("INSERT INTO nt VALUES (1, '2020-01-01', '2020-01-03'), (2, '2020-01-02', '2020-01-02')");
            // the table has no designated timestamp: the query designates one
            assertBatch("SELECT id, ts FROM nt TIMESTAMP(ts) ORDER BY ts DESC",
                    "id\tts\n2\t2020-01-02T00:00:00.000000Z\n1\t2020-01-01T00:00:00.000000Z\n", "ts", true);
            assertBatch("SELECT id FROM nt TIMESTAMP(ts) ORDER BY ts DESC", "id\n2\n1\n", null);
            execute("CREATE TABLE nts AS (SELECT rnd_symbol('a', 'b', 'c') s, x::int v FROM long_sequence(20)), INDEX(s)");
            final ObjList<String> ntsA = new ObjList<>();
            final ObjList<String> ntsC = new ObjList<>();
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT s, v FROM nts");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    while (cursor.hasNext()) {
                        final String sym = Chars.toString(rec.getSymA(0));
                        final int v = rec.getInt(1);
                        if ("a".equals(sym)) {
                            ntsA.add("a\t" + v + "\n");
                        } else if ("c".equals(sym)) {
                            ntsC.add("c\t" + v + "\n");
                        }
                    }
                }
            });
            final StringSink ascNts = new StringSink();
            ascNts.put("s\tv\n");
            for (int i = 0; i < ntsA.size(); i++) {
                ascNts.put(ntsA.getQuick(i));
            }
            for (int i = 0; i < ntsC.size(); i++) {
                ascNts.put(ntsC.getQuick(i));
            }
            assertBatch("SELECT * FROM nts WHERE s IN ('a', 'c') ORDER BY s", ascNts.toString(), null);
            final StringSink descNts = new StringSink();
            descNts.put("s\tv\n");
            for (int i = 0; i < ntsC.size(); i++) {
                descNts.put(ntsC.getQuick(i));
            }
            for (int i = 0; i < ntsA.size(); i++) {
                descNts.put(ntsA.getQuick(i));
            }
            final String actualDescNts = printBatch("SELECT * FROM nts WHERE s IN ('a', 'c') ORDER BY s DESC");
            TestUtils.assertEquals(sortedRuns(descNts, 0), sortedRuns(actualDescNts, 0));
            assertExplain("SELECT id, ts FROM nt TIMESTAMP(ts) ORDER BY ts DESC", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Sort         |       |       1 |
                    |  1 | └─Table Scan | nt    |       1 |
                    ---------------------------------------
                    
                      0 - keys: [ts desc]
                      1 - order: ts desc
                    
                    Note
                      - output ordered by ts desc
                    """, 1);
        });
    }

    @Test
    public void testBetweenColumnAndScalarCursorBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE range_rows (t TIMESTAMP, l TIMESTAMP_NS, h TIMESTAMP)");
            execute("INSERT INTO range_rows VALUES (-1,-1001,1), (0,999,1), (1,-1001,1), (null,0,1), (0,null,1)");
            execute("CREATE TABLE range_bounds (l TIMESTAMP_NS, h TIMESTAMP, s STRING)");
            execute("INSERT INTO range_bounds VALUES (-1001,1,'1970-01-01T00:00:00.000000999Z')");
            assertBatchData(
                    "SELECT t IN interval(1::timestamp,2::timestamp),l IN interval(0,1),t::date IN interval(0,1) FROM range_rows",
                    """
                            false\tfalse\ttrue
                            false\ttrue\ttrue
                            true\tfalse\ttrue
                            false\ttrue\tfalse
                            false\tfalse\ttrue
                            """,
                    3
            );
            final String lo = "(SELECT l FROM range_bounds)";
            final String hi = "(SELECT h FROM range_bounds)";
            final String[] froms = {"l", lo, "(SELECT s FROM range_bounds)"};
            final String[] expectedByFrom = {
                    """
                            true\tfalse
                            false\ttrue
                            true\tfalse
                            false\ttrue
                            false\ttrue
                            """,
                    """
                            true\tfalse
                            true\tfalse
                            true\tfalse
                            false\ttrue
                            true\tfalse
                            """,
                    """
                            false\ttrue
                            false\ttrue
                            true\tfalse
                            false\ttrue
                            false\ttrue
                            """
            };
            for (int f = 0; f < froms.length; f++) {
                for (String to : new String[]{"h", hi}) {
                    assertBatchData(
                            "SELECT t BETWEEN " + froms[f] + " AND " + to + ", t NOT BETWEEN " + to + " AND " + froms[f] + " FROM range_rows",
                            expectedByFrom[f],
                            2
                    );
                }
            }
            execute("TRUNCATE TABLE range_bounds");
            assertBatchData("SELECT t BETWEEN " + lo + " AND " + hi + " FROM range_rows", "false\nfalse\nfalse\nfalse\nfalse\n", 1);
            execute("INSERT INTO range_bounds VALUES (0,1,'bad'),(2,3,'x')");
            assertBatchFails("SELECT t BETWEEN l AND " + hi + " FROM range_rows", "scalar sub-query returned more than one row");
        });
    }

    @Test
    public void testBooleanColumnSelectionUsesLogicalRows() throws Exception {
        // a filter that is a BOOLEAN column selects the rows of its input, which a join, a filter below it, a projection
        // of a constant and a column added after the rows map to other places of the column, or to none
        assertMemoryLeak(() -> {
            execute("CREATE TABLE bs AS (SELECT x, x % 3 = 0 b, x % 7 k FROM long_sequence(5_000))");
            execute("ALTER TABLE bs ADD COLUMN added BOOLEAN");
            execute("INSERT INTO bs SELECT x, x % 2 = 0, x % 7, x % 5 = 0 FROM long_sequence(3_000)");
            execute("CREATE TABLE bk AS (SELECT x k, x % 2 = 0 b FROM long_sequence(5))");
            // Reference model of bs (8,000 rows: 5,000 initial + 3,000 appended)
            final long[] bsX = new long[8_000];
            final boolean[] bsB = new boolean[8_000];
            final long[] bsK = new long[8_000];
            final boolean[] bsAdded = new boolean[8_000];
            for (int i = 0; i < 5_000; i++) {
                final long x = i + 1;
                bsX[i] = x;
                bsB[i] = x % 3 == 0;
                bsK[i] = x % 7;
                bsAdded[i] = false;
            }
            for (int i = 0; i < 3_000; i++) {
                final long x = i + 1;
                final int idx = 5_000 + i;
                bsX[idx] = x;
                bsB[idx] = x % 2 == 0;
                bsK[idx] = x % 7;
                bsAdded[idx] = x % 5 == 0;
            }
            final StringSink q1 = new StringSink();
            q1.put("x\tk\n");
            final StringSink q2 = new StringSink();
            q2.put("x\tk\n");
            final StringSink q3 = new StringSink();
            q3.put("x\n");
            final LongList joinXs = new LongList();
            final StringSink q5 = new StringSink();
            q5.put("x\n");
            int subCount = 0;
            for (int i = 0; i < 8_000; i++) {
                if (bsB[i]) {
                    q1.put(bsX[i]).put('\t').put(bsK[i]).put('\n');
                }
                if (bsAdded[i]) {
                    q2.put(bsX[i]).put('\t').put(bsK[i]).put('\n');
                }
                if (bsX[i] % 5 != 1 && subCount < 6_000) {
                    subCount++;
                    if (bsB[i]) {
                        q3.put(bsX[i]).put('\n');
                    }
                }
                if (bsK[i] == 2 || bsK[i] == 4) {
                    joinXs.add(bsX[i]);
                }
                q5.put(bsX[i]).put('\n');
            }
            joinXs.sort();
            final StringSink q4 = new StringSink();
            q4.put("x\tk\n");
            for (int i = 0, n = joinXs.size(); i < n; i++) {
                final long x = joinXs.getQuick(i);
                q4.put(x).put('\t').put(x % 7).put('\n');
            }
            bindVariableService.clear();
            bindVariableService.setBoolean(0, true);
            assertBatch("SELECT x, k FROM bs WHERE b", q1.toString(), null);
            assertBatch("SELECT x, k FROM bs WHERE added", q2.toString(), null);
            assertBatch("SELECT x FROM (SELECT * FROM bs WHERE x % 5 <> 1 LIMIT 6_000) WHERE b", q3.toString(), null);
            assertBatch("SELECT x, bs.k FROM bs JOIN bk ON bs.k = bk.k WHERE bk.b ORDER BY x, bs.k", q4.toString(), null);
            assertBatch("SELECT x FROM (SELECT x, $1::BOOLEAN c FROM bs) WHERE c", q5.toString(), null);
        });
    }

    @Test
    public void testCatalogueColumnOperations() throws Exception {
        assertMemoryLeak(() -> {
            final String user = Chars.toString(sqlExecutionContext.getSecurityContext().getPrincipal());
            final String userRow = user + "\t" + user + "\t" + user.toUpperCase() + "\n";
            assertBatchData("select current_user(), session_user(), upper(current_user()) from long_sequence(3)",
                    userRow + userRow + userRow, 3);
            execute("create table hydrate_target (n int)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select dump_thread_stacks() stacks, dump_memory_usage() mem, "
                    + "flush_query_cache() flush, reload_config() reload, cancel_query(x + 1000000000) cancelled, "
                    + "hydrate_table_metadata('hydrate_target') hydrate from long_sequence(1)")) {
                assertFactory("stacks\tmem\tflush\treload\tcancelled\thydrate\ntrue\ttrue\ttrue\tfalse\tfalse\ttrue\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select txid_current(), pg_catalog.txid_current() from long_sequence(3)")) {
                for (int open = 0; open < 2; open++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long previous = -1;
                        final Record record = cursor.getRecord();
                        for (int i = 0; i < 3; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            final long a = record.getLong(0);
                            final long b = record.getLong(1);
                            Assert.assertTrue(a > previous && b > a);
                            previous = b;
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testCatalogueConstantsInColumnExpressions() throws Exception {
        assertMemoryLeak(() -> {
            final StringSink dataIdSink = new StringSink();
            final Uuid dataId = new Uuid(engine.getDataID().getLo(), engine.getDataID().getHi());
            if (!Uuid.isNull(dataId.getLo(), dataId.getHi())) {
                dataId.toSink(dataIdSink);
            }
            final BuildInformation bi = configuration.getBuildInformation();
            final String buildInfo = "Build Information: " + bi.getSwName() + " " + bi.getSwVersion()
                    + ", JDK " + bi.getJdkVersion() + ", Commit Hash " + bi.getCommitHash();
            final CharSequence pgVersion = Constants.PG_CATALOG_VERSION_CONSTANT.getStrA(null);
            final String catRowSuffix = "\tqdb\tqdb\tpublic\tqdb\tpublic\t" + dataIdSink + "\t"
                    + pgVersion + "\t" + pgVersion + "\t"
                    + buildInfo + "\t" + Math.PI + "\tnull\n";
            assertBatchData("select x, current_catalog(), current_database(), current_schema(), "
                            + "pg_catalog.current_database(), pg_catalog.current_schema(), current_data_id(), "
                            + "version(), pg_catalog.version(), build(), pi(), -null from long_sequence(2)",
                    "1" + catRowSuffix + "2" + catRowSuffix, 12);
            final String pgRow = "123000\t0\ttrue\tpublic\t\tfalse\tfalse\t\t\t\t\t\t\tDECIMAL(34,2)\tVARCHAR\n";
            assertBatchData("select current_setting('server_version_num'), pg_catalog.age(x), "
                            + "pg_catalog.pg_table_is_visible(x::int), pg_catalog.pg_get_userbyid(x::int), "
                            + "format_type(x::int,2), pg_is_in_recovery(), pg_catalog.pg_is_in_recovery(), "
                            + "pg_get_partkeydef(x::int), pg_catalog.pg_get_partkeydef(x::int), "
                            + "pg_get_expr('x',x::int), pg_catalog.pg_get_expr('x',x::int), "
                            + "pg_get_expr('x',x::int,true), pg_catalog.pg_get_expr('x',x::int,false), "
                            + "typeof(x::decimal(34,2)), typeof(x::varchar) from long_sequence(3)",
                    pgRow + pgRow + pgRow, 15);
            assertBatchData("select cast(null as double[]), current_schemas(x=2), pg_catalog.current_schemas(x=1) from long_sequence(2)",
                    "null\t{public}\t{public}\nnull\t{public}\t{public}\n", 3);
            final Rnd refRnd = new Rnd(42, 7);
            final StringSink rndExp = new StringSink();
            for (int r = 0; r < 7; r++) {
                rndExp.put("LONG\t\t").put(refRnd.nextLong()).put('\n');
            }
            assertBatchRandom("select typeof(rnd_long()), pg_get_partkeydef(rnd_int()), rnd_long() from long_sequence(7)",
                    42, 7, rndExp.toString(), 3, refRnd.getSeed0(), refRnd.getSeed1());
        });
    }

    @Test
    public void testCatalogueFunctionsCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            execute("CREATE TABLE many AS (SELECT timestamp_sequence('2024-01-01', 3_600_000_000) ts, x FROM long_sequence(2_100)) TIMESTAMP(ts) PARTITION BY HOUR");
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            try {
                for (String sql : catalogueFunctionQueries()) {
                    final String expected = printBatch(sql);
                    Assert.assertTrue(sql, expected.lines().count() > 1);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            breaker.cancel();
                            while (cursor.hasNext()) {
                                cursor.getRecord();
                            }
                            Assert.fail("expected cancellation: " + sql);
                        } catch (CairoException e) {
                            Assert.assertTrue(sql, e.isInterruption());
                        }
                        breaker.reset();
                        assertFactory(expected, factory);
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
                // the source observes the cancellation while it reads the rows of its next batch
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                try (RecordCursorFactory factory = select("SELECT name FROM table_partitions('many')")) {
                    long rowCount = 0;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        breaker.cancel();
                        while (cursor.hasNext()) {
                            rowCount++;
                        }
                        Assert.fail("expected cancellation");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        Assert.assertEquals(BATCH_ROW_COUNT - 1, rowCount);
                    }
                    breaker.reset();
                    Assert.assertEquals(2_100, count(factory, sqlExecutionContext));
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testColumnAddedAfterData() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-02T00:00:00.000000Z', 2)");
            execute("ALTER TABLE t ADD COLUMN v VARCHAR");
            execute("ALTER TABLE t ADD COLUMN s STRING");
            execute("ALTER TABLE t ADD COLUMN d DOUBLE");
            execute("ALTER TABLE t ADD COLUMN arr DOUBLE[]");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-02T01:00:00.000000Z', 3, 'v3', 's3', 3.5, ARRAY[1.0, 2.0]),
                    ('2024-01-03T00:00:00.000000Z', 4, 'v4', 's4', 4.5, ARRAY[3.0])
                    """);
            assertBatch(
                    "SELECT * FROM t",
                    """
                            ts\ta\tv\ts\td\tarr
                            2024-01-01T00:00:00.000000Z\t1\t\t\tnull\tnull
                            2024-01-02T00:00:00.000000Z\t2\t\t\tnull\tnull
                            2024-01-02T01:00:00.000000Z\t3\tv3\ts3\t3.5\t[1.0,2.0]
                            2024-01-03T00:00:00.000000Z\t4\tv4\ts4\t4.5\t[3.0]
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT a, d + 1 AS e, length(v) AS n, s FROM t WHERE d IS NULL OR d > 4",
                    """
                            a\te\tn\ts
                            1\tnull\t-1\t
                            2\tnull\t-1\t
                            4\t5.5\t2\ts4
                            """,
                    null
            );
        });
    }

    @Test
    public void testColumnBase64Decoding() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base64_input (s string, v varchar)");
            execute("insert into base64_input values ('/+A=','/+A='), ('',''), (null,null), ('YWI=','YWI=')");
            final String md5FfE0 = hexDigest("MD5", new byte[]{(byte) 0xff, (byte) 0xe0});
            final String md5Empty = hexDigest("MD5", new byte[0]);
            final String md5Ab = hexDigest("MD5", new byte[]{'a', 'b'});
            assertBatchData("select from_base64(s), from_base64(v), length(from_base64(s)), "
                            + "base64(from_base64(v),10), md5(from_base64(v)) from base64_input",
                    "00000000 ff e0\t00000000 ff e0\t2\t/+A=\t" + md5FfE0 + "\n"
                            + "\t\t0\t\t" + md5Empty + "\n"
                            + "\t\t-1\t\t\n"
                            + "00000000 61 62\t00000000 61 62\t2\tYWI=\t" + md5Ab + "\n",
                    5);
            execute("insert into base64_input values ('A','A')");
            assertBatchRowsBeforeError("select length(from_base64(s)) from base64_input", "2\n0\n-1\n2\n",
                    "invalid base64 encoding [string=A]");
        });
    }

    @Test
    public void testColumnConcatenation() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x, (x-1)::timestamp_ns ts, (x+0.5)::decimal(20,2) d, "
                    + "rnd_uuid4() u, rnd_long256() h, 'β😀'::varchar v, 'x'::symbol k, from_base64('AQI=') b from long_sequence(9))");
            assertBatch("select concat(v,'/',d,'/',k,b,'/',x+1) s from t limit 1", "s\nβ😀/1.50/x[]/2\n", null);
            final String[] uuids = new String[9];
            final String[] hashes = new String[9];
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("select u, h from t");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    final StringSink tmp = new StringSink();
                    int idx = 0;
                    while (cursor.hasNext()) {
                        tmp.clear();
                        new Uuid(rec.getLong128Lo(0), rec.getLong128Hi(0)).toSink(tmp);
                        uuids[idx] = tmp.toString();
                        tmp.clear();
                        rec.getLong256(1, tmp);
                        hashes[idx] = tmp.toString();
                        idx++;
                    }
                    Assert.assertEquals(9, idx);
                }
            });
            final StringSink concatExp = new StringSink();
            final StringSink tsSink = new StringSink();
            final StringSink fltSink = new StringSink();
            for (int r = 0; r < 9; r++) {
                final long x = r + 1;
                tsSink.clear();
                NanosTimestampDriver.INSTANCE.append(tsSink, x - 1);
                fltSink.clear();
                fltSink.put((float) x);
                final String decStr = x + ".50";
                concatExp.put("true").put((byte) x).put((short) x).put((int) x).put(x)
                        .put(fltSink).put((double) x).put(x).put(tsSink)
                        .put('x').put("β😀").put(uuids[r]).put(hashes[r]).put(decStr)
                        .put("[]").put("1.2.3.4").put('β')
                        .put('\t')
                        .put(x).put(decStr).put('/').put(uuids[r]).put('x')
                        .put('\n');
            }
            assertBatchData("select concat(x::boolean,x::byte,x::short,x::int,x,x::float4,x::double,x::date,ts,k,v,u,h,d,b,"
                    + "'1.2.3.4'::ipv4,null,'β'), concat(concat(x,d),'/',concat(u,k)) from t", concatExp.toString(), 2);
            final Rnd refRnd = new Rnd(42, 7);
            final StringSink rndExp = new StringSink();
            for (int r = 0; r < 9; r++) {
                final int ri = refRnd.nextInt();
                if (ri != Numbers.INT_NULL) {
                    rndExp.put(ri);
                }
                final String rs = nextRndStr(refRnd, 2, 4, 1);
                if (rs != null) {
                    rndExp.put(rs);
                }
                final long uLo = (refRnd.nextLong() & 0x3FFF_FFFF_FFFF_FFFFL) | 0x8000_0000_0000_0000L;
                final long uHi = (refRnd.nextLong() & 0xFFFF_FFFF_FFFF_0FFFL) | 0x4000L;
                new Uuid(uLo, uHi).toSink(rndExp);
                final long rl1 = refRnd.nextLong();
                if (rl1 != Numbers.LONG_NULL) {
                    rndExp.put(rl1);
                }
                rndExp.put('\t').put(refRnd.nextLong()).put('\n');
            }
            assertBatchRandom("select concat(rnd_int(),rnd_str(2,4,1),rnd_uuid4(),rnd_long()), rnd_long() from t",
                    42, 7, rndExp.toString(), 2, refRnd.getSeed0(), refRnd.getSeed1());
            bindVariableService.setStr(0, "first");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select concat($1,x) c from t limit 1")) {
                assertFactory("c\nfirst1\n", factory);
                bindVariableService.setStr(0, "second");
                assertFactory("c\nsecond1\n", factory);
            }
        });
    }

    @Test
    public void testColumnJsonExtraction() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table documents (j varchar)");
            execute("insert into documents values ('{\"a\":17,\"b\":\"μ😀\"}'), "
                    + "('{\"a\":-3.5,\"b\":\"2024-02-29\"}'), ('{\"a\":true,\"b\":\"10.0.0.1\"}'), ('{'), (null)");
            assertBatchData("select json_extract(j,'$.a'), json_extract(j,'$.b'), length(json_extract(j,'$.b')), "
                            + "json_extract(j,'$.a')::short, json_extract(j,'$.a')::int, json_extract(j,'$.a')::long, "
                            + "json_extract(j,'$.a')::float, json_extract(j,'$.a')::double, json_extract(j,'$.a')::boolean, "
                            + "json_extract(j,'$.b')::date, json_extract(j,'$.b')::timestamp_ns, json_extract(j,'$.b')::ipv4 from documents",
                    """
                            17\tμ😀\t2\t17\t17\t17\t17.0\t17.0\tfalse\t\t\t
                            -3.5\t2024-02-29\t10\t-3\t-3\t-3\t-3.5\t-3.5\tfalse\t2024-02-29T00:00:00.000Z\t2024-02-29T00:00:00.000000000Z\t
                            true\t10.0.0.1\t8\t1\t1\t1\t1.0\t1.0\ttrue\t\t\t10.0.0.1
                            \t\t-1\t0\tnull\tnull\tnull\tnull\tfalse\t\t\t
                            \t\t-1\t0\tnull\tnull\tnull\tnull\tfalse\t\t\t
                            """,
                    12);
            bindVariableService.setVarchar(0, new Utf8String("$.b"));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select json_extract(j,$1) v from documents limit 1")) {
                assertFactory("v\nμ😀\n", factory);
                bindVariableService.setVarchar(0, new Utf8String("$.a"));
                assertFactory("v\n17\n", factory);
                bindVariableService.setVarchar(0, null);
                assertFactory("v\n\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testColumnLikePatterns() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table like_input (s string, v varchar, k symbol index)");
            execute("insert into like_input values ('βx','βx','βx'), ('','x',''), (null,null,null), "
                    + "('tβx','tβx','tβx'), ('β_z','β_z','β_z'), ('FOO','FOO','FOO')");
            final String[][] rows = {
                    {"βx", "βx", "βx"},
                    {"", "x", ""},
                    {null, null, null},
                    {"tβx", "tβx", "tβx"},
                    {"β_z", "β_z", "β_z"},
                    {"FOO", "FOO", "FOO"}
            };
            final String[] patterns = {"%", "%%", "β%", "%x", "%β%", "_β%", "%foo%", "Β%", "β\\_%", "", "foo"};
            for (String op : new String[]{" like ", " ilike "}) {
                final boolean isIlike = op.contains("ilike");
                for (String pattern : patterns) {
                    final String comparison = op + "'" + pattern + "'";
                    final StringSink exp = new StringSink();
                    for (String[] row : rows) {
                        exp.put(likeMatch(row[0], pattern, isIlike)).put('\t')
                                .put(likeMatch(row[1], pattern, isIlike)).put('\t')
                                .put(likeMatch(row[2], pattern, isIlike)).put('\n');
                    }
                    assertBatchData("select s" + comparison + ", v" + comparison + ", k" + comparison + " from like_input", exp.toString(), 3);
                }
                final StringSink oExp = new StringSink();
                for (String[] row : rows) {
                    oExp.put(likeMatch(row[2], "%o%", isIlike)).put('\t')
                            .put(likeMatch(row[1], "%o%", isIlike)).put('\n');
                }
                assertBatchData("select k" + op + "'%o%'::varchar, v" + op + "'%o%'::varchar from like_input", oExp.toString(), 2);
                bindVariableService.setStr(0, "Β%");
                final StringSink bindExp = new StringSink();
                for (String[] row : rows) {
                    bindExp.put(likeMatch(row[0], "Β%", isIlike)).put('\t')
                            .put(likeMatch(row[1], "Β%", isIlike)).put('\t')
                            .put(likeMatch(row[2], "Β%", isIlike)).put('\n');
                }
                assertBatchData("select s" + op + "$1, v" + op + "$1, k" + op + "$1 from like_input", bindExp.toString(), 3);
                assertBatch("select k from like_input where k" + op + "'%x' order by k", "k\ntβx\nβx\n", null);
            }
        });
    }

    @Test
    public void testColumnRegexAndGlob() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table regex_input (s string, v varchar, k symbol index)");
            execute("insert into regex_input values ('βx','βx','βx'), ('','x',''), (null,null,null), ('foo','FOO','foo')");
            assertBatchData("select s ~ '^β', v ~ 'x$', k ~ 'o+', s !~ 'o+', v !~ '^β', "
                            + "glob(s,'*x'), glob(v,'?oo'), glob(upper(s),'F*') from regex_input",
                    """
                            true\ttrue\tfalse\ttrue\tfalse\ttrue\tfalse\tfalse
                            false\ttrue\tfalse\ttrue\ttrue\tfalse\tfalse\tfalse
                            false\tfalse\tfalse\ttrue\ttrue\tfalse\tfalse\tfalse
                            false\tfalse\ttrue\tfalse\ttrue\tfalse\tfalse\ttrue
                            """,
                    8);
            bindVariableService.setStr(0, "x$");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select s~$1 is_match from regex_input")) {
                assertFactory("is_match\ntrue\nfalse\nfalse\nfalse\n", factory);
                bindVariableService.setStr(0, "(");
                Assert.assertThrows(SqlException.class, () -> factory.getCursor(sqlExecutionContext));
                bindVariableService.setStr(0, null);
                assertFactory("is_match\nfalse\nfalse\nfalse\nfalse\n", factory);
                bindVariableService.setStr(0, "^foo$");
                assertFactory("is_match\nfalse\nfalse\nfalse\ntrue\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatch("select k from regex_input where k~'^β' order by k", "k\nβx\n", null);
        });
    }

    @Test
    public void testColumnRegexReplacement() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table replacements (s string, v varchar)");
            execute("insert into replacements values ('abc','abc'), ('x-β😀','x-β😀'), ('x','x'), ('',''), (null,null)");
            assertBatchData("select regexp_replace(s,'[ab]','0'), regexp_replace(v,'[ab]','0'), "
                            + "regexp_replace(v,'^x-(.*)$','$1'), regexp_replace(v,'^x-(β.*)$','$1'), "
                            + "regexp_replace(v,'^(a)?x$','$1') from replacements",
                    """
                            00c\t00c\tabc\tabc\tabc
                            x-β😀\tx-β😀\tβ😀\tβ😀\tx-β😀
                            x\tx\tx\tx\t
                            \t\t\t\t
                            \t\t\t\t
                            """,
                    5);
            bindVariableService.setStr(0, "a");
            bindVariableService.setStr(1, "A");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select regexp_replace(v,$1,$2) r from replacements limit 1")) {
                assertFactory("r\nAbc\n", factory);
                bindVariableService.setStr(0, "[");
                Assert.assertThrows(SqlException.class, () -> factory.getCursor(sqlExecutionContext));
                bindVariableService.setStr(0, "b");
                bindVariableService.setStr(1, "");
                assertFactory("r\nac\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchRowsBeforeError("select regexp_replace(s,'x','$2') from replacements", "abc\n",
                    "regexp_replace failed [position=7, ex=No group 2]");
        });
    }

    @Test
    public void testColumnSplitPart() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t(s string, sep string, c char, v varchar, vp varchar, i int)");
            execute("insert into t values ('ab:β:😀',':',':','ab:β:😀',':',-1), ('a::b','::',':','a::b','::',2), "
                    + "(null,null,null,null,null,0), ('','','X','','',1)");
            assertBatch("select split_part(s,c,-1) a, split_part(s,sep,2) b, split_part(v,vp,2) c from t limit 1",
                    "a\tb\tc\n😀\tβ\tβ\n", null);
            assertBatchData("select split_part(s,sep,1), split_part(s,c,-2), split_part(v,vp,-1), split_part(s,':'::char,-3) from t",
                    """
                            ab\tβ\t😀\tab
                            a\t\tb\ta
                            \t\t\t
                            \t\t\t
                            """,
                    4);
            bindVariableService.setInt(0, 2);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select split_part(s,sep,$1) s, split_part(v,vp,$1) v from t limit 1")) {
                assertFactory("s\tv\nβ\tβ\n", factory);
                bindVariableService.setInt(0, 0);
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail();
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "field position must not be zero");
                }
                bindVariableService.setInt(0, -1);
                assertFactory("s\tv\n😀\t😀\n", factory);
            }
        });
    }

    @Test
    public void testColumnTextArrayMembership() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table names (s string, v varchar, k symbol index)");
            execute("insert into names values ('a','a','a'), ('β','β','β'), ('public','public','public'), (null,null,null)");
            assertBatchData("select s <> all('{a,β}'::text[]), v <> all('{a,β}'::text[]), "
                            + "s <> all(current_schemas(true)), v <> all('{}'::text[]) from names",
                    """
                            false\tfalse\ttrue\ttrue
                            false\tfalse\ttrue\ttrue
                            true\ttrue\tfalse\ttrue
                            false\tfalse\tfalse\ttrue
                            """,
                    4);
            final VarcharArrayParser array = new VarcharArrayParser();
            array.of("{β,NULL}");
            bindVariableService.setArray(0, array);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select s in ($1) a, v in ($1) b, k in ($1) c from names")) {
                assertFactory("a\tb\tc\nfalse\tfalse\tfalse\ntrue\ttrue\ttrue\nfalse\tfalse\tfalse\ntrue\ttrue\ttrue\n", factory);
                array.of("{public}");
                bindVariableService.setArray(0, array);
                assertFactory("a\tb\tc\nfalse\tfalse\tfalse\nfalse\tfalse\tfalse\ntrue\ttrue\ttrue\nfalse\tfalse\tfalse\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testColumnTextCasts() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table text_casts (bo boolean, b byte, h short, c char, i int, l long, f float, d double, "
                    + "dt date, us timestamp, ns timestamp_ns, ip ipv4, s string, v varchar, k symbol)");
            execute("insert into text_casts values (true,-128,32767,'β',-2147483647,9223372036854775807L,1.125,-99.75, "
                    + "0,1234567,1234567890,'192.168.0.1','β😀','öß','β'), "
                    + "(false,0,0,null,null,null,null,null,null,null,null,null,null,null,null)");
            final String[] columns = {"bo", "b", "h", "c", "i", "l", "f", "d", "dt", "us", "ns", "ip", "s", "v", "k"};
            final StringSink castExp = new StringSink();
            castExp.put("true\t-128\t32767\tβ\t-2147483647\t9223372036854775807\t")
                    .put(1.125f).put('\t').put(-99.75d)
                    .put("\t1970-01-01T00:00:00.000Z\t1970-01-01T00:00:01.234567Z\t1970-01-01T00:00:01.234567890Z\t192.168.0.1\tβ😀\töß\tβ\t11\n")
                    .put("false\t0\t0\t\t\t\t\t\t\t\t\t\t\t\t\t-1\n");
            for (String target : new String[]{"string", "varchar"}) {
                final StringBuilder sql = new StringBuilder("select ");
                for (String column : columns) {
                    sql.append(column).append("::").append(target).append(',');
                }
                sql.append("length(i::").append(target).append(") from text_casts");
                assertBatchData(sql.toString(), castExp.toString(), 16);
            }
            assertBatch("select us::string u, ns::varchar n, ip::string p, bo::varchar v from text_casts limit 1",
                    "u\tn\tp\tv\n1970-01-01T00:00:01.234567Z\t1970-01-01T00:00:01.234567890Z\t192.168.0.1\ttrue\n", null);
            final Rnd refRnd = new Rnd(42, 7);
            final StringSink rndExp = new StringSink();
            for (int r = 0; r < 2; r++) {
                final int ri = refRnd.nextInt();
                if (ri != Numbers.INT_NULL) {
                    rndExp.put(ri);
                }
                rndExp.put('\t');
                final double rd = refRnd.nextDouble();
                if (Numbers.isFinite(rd)) {
                    rndExp.put(rd);
                }
                rndExp.put('\t');
                final char rc = refRnd.nextChar();
                if (rc != 0) {
                    rndExp.put(rc);
                }
                rndExp.put('\t').put(refRnd.nextLong()).put('\n');
            }
            assertBatchRandom("select rnd_int()::string, rnd_double()::varchar, rnd_char()::varchar, rnd_long() from text_casts",
                    42, 7, rndExp.toString(), 4, refRnd.getSeed0(), refRnd.getSeed1());
        });
    }

    @Test
    public void testColumnTextDigestsAndQuotedIdentifiers() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t(s string, v varchar, b binary)");
            execute("insert into t values ('abc','abc',from_base64('YWJj')), ('β😀','β😀',null), "
                    + "('a\"b','a\"b',from_base64('AQAB')), ('','',from_base64('')), (null,null,null)");
            assertBatch("select md5(s) m, sha1(v) s1, sha256(b) s2 from t limit 1",
                    "m\ts1\ts2\n900150983cd24fb0d6963f7d28e17f72\ta9993e364706816aba3e25717850c26c9cd0d89d"
                            + "\tba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\n", null);
            assertBatch("select quote_ident(s) a, quote_ident(v) b from t", "a\tb\nabc\tabc\n\"β😀\"\t\"β😀\"\n"
                    + "\"a\"\"b\"\t\"a\"\"b\"\n\t\n\t\n", null);
            final String[] strs = {"abc", "β😀", "a\"b", "", null};
            final byte[][] bins = {
                    Base64.getDecoder().decode("YWJj"),
                    null,
                    Base64.getDecoder().decode("AQAB"),
                    new byte[0],
                    null
            };
            final String[] quoted = {"abc", "\"β😀\"", "\"a\"\"b\"", "", null};
            final StringSink exp = new StringSink();
            for (int r = 0; r < strs.length; r++) {
                final byte[] utf8 = strs[r] != null ? strs[r].getBytes(StandardCharsets.UTF_8) : null;
                final String sMd5 = utf8 != null ? hexDigest("MD5", utf8) : "";
                final String bMd5 = bins[r] != null ? hexDigest("MD5", bins[r]) : "";
                final String sSha1 = utf8 != null ? hexDigest("SHA-1", utf8) : "";
                final String bSha1 = bins[r] != null ? hexDigest("SHA-1", bins[r]) : "";
                final String sSha256 = utf8 != null ? hexDigest("SHA-256", utf8) : "";
                final String bSha256 = bins[r] != null ? hexDigest("SHA-256", bins[r]) : "";
                final int qCharLen = quoted[r] != null ? quoted[r].length() : -1;
                final int qByteLen = quoted[r] != null ? quoted[r].getBytes(StandardCharsets.UTF_8).length : -1;
                final String md5OfSha1B = bins[r] != null ? hexDigest("MD5", bSha1.getBytes(StandardCharsets.UTF_8)) : "";
                exp.put(sMd5).put('\t').put(sMd5).put('\t').put(bMd5).put('\t')
                        .put(sSha1).put('\t').put(sSha1).put('\t').put(bSha1).put('\t')
                        .put(sSha256).put('\t').put(sSha256).put('\t').put(bSha256).put('\t')
                        .put(qCharLen).put('\t').put(qByteLen).put('\t').put(md5OfSha1B).put('\n');
            }
            assertBatchData("select md5(s), md5(v), md5(b), sha1(s), sha1(v), sha1(b), sha256(s), "
                            + "sha256(v), sha256(b), length(quote_ident(s)), length_bytes(quote_ident(v)), md5(sha1(b)) from t",
                    exp.toString(), 12);
        });
    }

    @Test
    public void testColumnTextFormatting() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (b binary, n long, x double)");
            execute("insert into t values (from_base64('AQIDBA=='),1024,1.0), (from_base64(''),0,0.0), (null,null,null)");
            assertBatch("select base64(b,2) b, size_pretty(n) size, bar(x,0.0,2.0,4) bar from t limit 1",
                    "b\tsize\tbar\nAQI=\t1.0 KiB\t██\n", null);
            assertBatchData("select to_char(b), length(to_char(b)), base64(b,20), length(base64(b,20)), "
                            + "size_pretty(n), bar(x,0.0,2.0,4), length_bytes(bar(x,0.0,2.0,4)) from t",
                    "00000000 01 02 03 04\t20\tAQIDBA==\t8\t1.0 KiB\t██\t6\n"
                            + "\t-1\t\t0\t0.0 B\t\t0\n"
                            + "\t-1\t\t-1\t\t\t-1\n",
                    7);
            final Rnd refRnd = new Rnd(42, 7);
            final StringSink rndExp = new StringSink();
            for (int r = 0; r < 3; r++) {
                final double v = (refRnd.nextInt() % 3) == 1 ? Double.NaN : refRnd.nextDouble();
                if (!Double.isNaN(v)) {
                    final double min = refRnd.nextDouble();
                    final double max = refRnd.nextDouble();
                    final String bar = renderBar(v, min, max, 4);
                    if (bar != null) {
                        rndExp.put(bar);
                    }
                }
                rndExp.put('\t').put(refRnd.nextLong()).put('\n');
            }
            assertBatchRandom("select bar(rnd_double(2),rnd_double(),rnd_double(),4), rnd_long() from t",
                    42, 7, rndExp.toString(), 2, refRnd.getSeed0(), refRnd.getSeed1());
        });
    }

    @Test
    public void testColumnTextOrdering() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table text_order (s string, t string, v varchar, w varchar, k symbol, c char)");
            execute("insert into text_order values ('','a','','a','','a'), "
                    + "('😀','中','😀','中','😀','中'), ('β','β','β','β','β','β'), "
                    + "(null,null,null,null,null,null), ('t',null,'t',null,'t',null)");
            final String[][] rows = {
                    {"", "a", "", "a", "", "a"},
                    {"😀", "中", "😀", "中", "😀", "中"},
                    {"β", "β", "β", "β", "β", "β"},
                    {null, null, null, null, null, null},
                    {"t", null, "t", null, "t", null}
            };
            bindVariableService.setStr(0, "😀");
            for (String op : new String[]{"<", ">", "<=", ">="}) {
                final StringSink exp = new StringSink();
                for (String[] r : rows) {
                    final String s = r[0], t = r[1], v = r[2], w = r[3], k = r[4], c = r[5];
                    final String upperS = s != null ? toUpperUnit(s) : null;
                    final String trimW = w != null ? w.trim() : null;
                    exp.put(compareText(s, t, op)).put('\t')
                            .put(compareText(v, w, op)).put('\t')
                            .put(compareText(s, w, op)).put('\t')
                            .put(compareText(v, t, op)).put('\t')
                            .put(compareText("β", v, op)).put('\t')
                            .put(compareText(v, "中", op)).put('\t')
                            .put(compareText(s, null, op)).put('\t')
                            .put(compareText(null, w, op)).put('\t')
                            .put(compareText(w, "😀", op)).put('\t')
                            .put(compareChar(k, c, op)).put('\t')
                            .put(compareText(upperS, trimW, op)).put('\n');
                }
                assertBatchData("select s" + op + "t, v" + op + "w, s" + op + "w, v" + op + "t, "
                        + "'β'" + op + "v, v" + op + "'中', s" + op + "null, null" + op + "w, "
                        + "w" + op + "$1, k" + op + "c, upper(s)" + op + "trim(w) from text_order", exp.toString(), 11);
                final boolean isInclusive = op.equals("<=") || op.equals(">=");
                final Rnd refRnd = new Rnd(42, 7);
                final StringSink rndExp = new StringSink();
                for (int r = 0; r < 5; r++) {
                    final boolean b1 = isInclusive && nextRndStr(refRnd, 1, 3, 2) == null;
                    final boolean b2 = isInclusive && nextRndVarchar(refRnd, 1, 3, 2) == null;
                    rndExp.put(b1).put('\t').put(b2).put('\t').put(refRnd.nextLong()).put('\n');
                }
                assertBatchRandom("select rnd_str(1,3,2)" + op + "cast(null as string), "
                                + "cast(null as varchar)" + op + "rnd_varchar(1,3,2), rnd_long() from text_order",
                        42, 7, rndExp.toString(), 3, refRnd.getSeed0(), refRnd.getSeed1());
            }
        });
    }

    @Test
    public void testColumnTextPadding() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (s string, v varchar, f string, g varchar, n int)");
            execute("insert into t values ('β😀','β😀','öß','öß',5), ('abcd','abcd','x','x',2), "
                    + "('a','a','','',3), ('','',null,null,0), (null,null,'z','z',2), ('z','z','a','a',-1)");
            assertBatch("select lpad(v,n,g) l, rpad(v,n,g) r, length(lpad(s,n,f)) n from t limit 2",
                    "l\tr\tn\nößöβ😀\tβ😀ößö\t5\nab\tcd\t2\n", null);
            assertBatchData("select lpad(s,n), rpad(s,n), lpad(s,n,f), rpad(s,n,f), lpad(v,n), rpad(v,n), "
                            + "lpad(v,n,g), rpad(v,n,g), length(rpad(s,n,f)), length_bytes(lpad(v,n,g)) from t",
                    """
                              β😀\tβ😀  \tößβ😀\tβ😀öß\t   β😀\tβ😀   \tößöβ😀\tβ😀ößö\t5\t12
                            ab\tcd\tab\tcd\tab\tcd\tab\tcd\t2\t2
                              a\ta  \t\t\t  a\ta  \t\t\t-1\t-1
                            \t\t\t\t\t\t\t\t-1\t-1
                            \t\t\t\t\t\t\t\t-1\t-1
                            \t\t\t\t\t\t\t\t-1\t-1
                            """,
                    10);
            final Rnd refRnd = new Rnd(42, 7);
            final StringSink rndExp = new StringSink();
            for (int r = 0; r < 6; r++) {
                // lpad('abc'::varchar, rnd_int(2,8,0), rnd_varchar(1,3,1)): constant VARCHAR reads fill before len
                final String fill1 = nextRndVarchar(refRnd, 1, 3, 1);
                final int len1 = nextRndInt(refRnd, 2, 8, 0);
                final String lp = padCodePoints("abc", len1, fill1, true);
                if (lp != null) {
                    rndExp.put(lp);
                }
                rndExp.put('\t');
                // rpad(rnd_str(2,6,1), rnd_int(2,8,0), rnd_str(1,3,1)): left to right;
                // both rnd_str() calls share Rnd's internal StringSink, so fill2 overwrites s2 in-place
                final String s2 = nextRndStr(refRnd, 2, 6, 1);
                final int len2 = nextRndInt(refRnd, 2, 8, 0);
                final String fill2 = nextRndStr(refRnd, 1, 3, 1);
                final String rp = (s2 == null || fill2 == null) ? null : padUtf16(fill2, len2, fill2, false);
                if (rp != null) {
                    rndExp.put(rp);
                }
                rndExp.put('\t').put(refRnd.nextLong()).put('\n');
            }
            assertBatchRandom("select lpad('abc'::varchar,rnd_int(2,8,0),rnd_varchar(1,3,1)), "
                            + "rpad(rnd_str(2,6,1),rnd_int(2,8,0),rnd_str(1,3,1)), rnd_long() from t",
                    42, 7, rndExp.toString(), 3, refRnd.getSeed0(), refRnd.getSeed1());
        });
    }

    @Test
    public void testColumnTextParsingCasts() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table text_input(s string, v varchar, k symbol)");
            final String[] values = {"123", "-1", "65537", "1.125", "true", "FALSE", "β", "🚢", "",
                    "2020", "2020-04-20T10:15:23.123456789Z", "192.168.1.2", null};
            for (int i = 0; i < values.length - 1; i++) {
                final String value = values[i];
                execute("insert into text_input values ('" + value + "','" + value + "','" + value + "')");
            }
            execute("insert into text_input values (null,null,null)");
            for (String column : new String[]{"s", "v", "k"}) {
                final StringBuilder q = new StringBuilder("select ");
                for (String target : new String[]{"byte", "short", "char", "int", "long", "float4", "double", "date", "timestamp", "timestamp_ns"}) {
                    q.append(column).append("::").append(target).append(',');
                }
                q.append("length(").append(column).append(") from text_input");
                final StringSink exp = new StringSink();
                for (String val : values) {
                    // byte, short, char, int, long, float4, double, date, timestamp, timestamp_ns, length(col)
                    final int parsedInt = Numbers.parseIntQuiet(val);
                    final byte b = (byte) parsedInt;
                    short h = 0;
                    if (val != null) {
                        try {
                            h = (short) Numbers.parseInt(val);
                        } catch (NumericException ignored) {
                        }
                    }
                    final char c = (val == null || val.isEmpty()) ? 0 : val.charAt(0);
                    final long l = Numbers.parseLongQuiet(val);
                    final float f = Numbers.parseFloatQuiet(val);
                    double d = Double.NaN;
                    if (val != null) {
                        try {
                            d = Numbers.parseDouble(val);
                        } catch (NumericException ignored) {
                        }
                    }
                    long dt = Numbers.LONG_NULL;
                    long ts = Numbers.LONG_NULL;
                    long ns = Numbers.LONG_NULL;
                    if (val != null) {
                        try {
                            dt = column.equals("k") ? DateFormatUtils.parseUTCDate(val) : MillisTimestampDriver.floor(val);
                        } catch (NumericException ignored) {
                        }
                        try {
                            ts = MicrosTimestampDriver.INSTANCE.parseFloorLiteral(val);
                        } catch (NumericException ignored) {
                        }
                        try {
                            ns = NanosTimestampDriver.INSTANCE.parseFloorLiteral(val);
                        } catch (NumericException ignored) {
                        }
                    }
                    final int len;
                    if (val == null) {
                        len = -1;
                    } else if (column.equals("v")) {
                        len = val.codePointCount(0, val.length());
                    } else {
                        len = val.length();
                    }
                    exp.put(b).put('\t').put(h).put('\t');
                    if (c > 0) {
                        exp.put(c);
                    }
                    exp.put('\t').put(parsedInt).put('\t').put(l).put('\t');
                    if (Numbers.isFinite(f)) {
                        exp.put(f);
                    } else {
                        exp.put("null");
                    }
                    exp.put('\t');
                    if (Numbers.isFinite(d)) {
                        exp.put(d);
                    } else {
                        exp.put("null");
                    }
                    exp.put('\t');
                    if (dt != Numbers.LONG_NULL) {
                        exp.putISODateMillis(dt);
                    }
                    exp.put('\t');
                    if (ts != Numbers.LONG_NULL) {
                        MicrosTimestampDriver.INSTANCE.append(exp, ts);
                    }
                    exp.put('\t');
                    if (ns != Numbers.LONG_NULL) {
                        NanosTimestampDriver.INSTANCE.append(exp, ns);
                    }
                    exp.put('\t').put(len).put('\n');
                }
                assertBatchData(q.toString(), exp.toString(), 11);
            }
            final StringSink extraExp = new StringSink();
            for (String val : values) {
                final int ip = val != null ? Numbers.parseIPv4Quiet(val) : Numbers.IPv4_NULL;
                final boolean boolVal = "true".equalsIgnoreCase(val);
                final int iv = Numbers.parseIntQuiet(val);
                if (ip != Numbers.IPv4_NULL) {
                    Numbers.intToIPv4Sink(extraExp, ip);
                }
                extraExp.put('\t');
                if (ip != Numbers.IPv4_NULL) {
                    Numbers.intToIPv4Sink(extraExp, ip);
                }
                extraExp.put('\t').put(boolVal).put('\t').put(boolVal).put('\t');
                if (iv != Numbers.INT_NULL) {
                    extraExp.put(iv);
                }
                extraExp.put('\n');
            }
            assertBatchData("select s::ipv4, v::ipv4, s::boolean, v::boolean, (s::int)::varchar from text_input", extraExp.toString(), 5);
            assertBatch("select (s::char)::ipv4 ip from text_input limit 1", "ip\n\n", null);
            assertBatchData("select (s::char)::ipv4 from text_input", "\n".repeat(values.length), 1);
            assertBatch("select s::byte b, v::short h, k::int i from text_input limit 3",
                    "b\th\ti\n123\t123\t123\n-1\t-1\t-1\n1\t1\t65537\n", null);
        });
    }

    @Test
    public void testColumnTextReplacement() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t(s string, p string, r string, v varchar, vp varchar, vr varchar)");
            execute("insert into t values ('βxβ','β','😀','βxβ','β','😀'), ('ab','','x','ab','','x'), "
                    + "('x',null,'x','x',null,'x'), ('',null,null,'',null,null), (null,'p','q',null,'p','q')");
            assertBatch("select replace(s,p,r) a, replace(v,vp,vr) b from t",
                    "a\tb\n😀x😀\t😀x😀\nab\tab\n\t\n\t\n\t\n", null);
            assertBatchData("select length(replace(s,p,r)), length_bytes(replace(v,vp,vr)), replace(v,'','z') from t",
                    """
                            5\t9\tβxβ
                            2\t2\tab
                            -1\t-1\tx
                            0\t0\t
                            -1\t-1\t
                            """,
                    3);
            final Rnd refRnd = new Rnd(42, 7);
            final StringSink rndExp = new StringSink();
            for (int r = 0; r < 5; r++) {
                // replace(rnd_str(1,3,2), '', rnd_str(1,2,0)): empty term forwards arg0 without evaluating arg2
                final String s1 = nextRndStr(refRnd, 1, 3, 2);
                if (s1 != null) {
                    rndExp.put(s1);
                }
                rndExp.put('\t');
                // replace(rnd_varchar(1,3,2), 'x'::varchar, rnd_varchar(1,3,0)): arg2 evaluated only if arg0 != null
                final String v1 = nextRndVarchar(refRnd, 1, 3, 2);
                if (v1 != null) {
                    final String repl = nextRndVarchar(refRnd, 1, 3, 0);
                    if (repl != null) {
                        rndExp.put(v1.replace("x", repl));
                    }
                }
                rndExp.put('\t').put(refRnd.nextLong()).put('\n');
            }
            assertBatchRandom("select replace(rnd_str(1,3,2),'',rnd_str(1,2,0)), replace(rnd_varchar(1,3,2),"
                            + "'x'::varchar,rnd_varchar(1,3,0)), rnd_long() from t",
                    42, 7, rndExp.toString(), 3, refRnd.getSeed0(), refRnd.getSeed1());
        });
    }

    @Test
    public void testColumnTextSlices() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t(s string, v varchar, n int)");
            execute("insert into t values ('β😀z','β😀z',-1), ('ab','ab',1), ('','',0), "
                    + "(null,'xyz',100), ('abc',null,-100), ('x','x',null)");
            assertBatch("select left(s,n) l, right(v,n) r, length(right(s,n)) n, length(left(v,n)) m from t",
                    "l\tr\tn\tm\nβ😀\t😀z\t3\t2\na\tb\t1\t1\n\t\t0\t0\n\txyz\t-1\t3\n\t\t0\t-1\n\t\t-1\t-1\n", null);
            assertBatchData("select left(s,n), left(v,n), right(s,n), right(v,n), "
                            + "left(right(v,-1),n), length(left(s,n)), length_bytes(right(v,n)) from t",
                    """
                            β😀\tβ😀\t😀z\t😀z\t😀\t3\t5
                            a\ta\tb\tb\tb\t1\t1
                            \t\t\t\t\t0\t0
                            \txyz\t\txyz\tyz\t-1\t3
                            \t\t\t\t\t0\t-1
                            \t\t\t\t\t-1\t-1
                            """,
                    7);
            assertBatchData("select substring(s,n,2), substring(v,1,n+100), length(substring(s,1,n)), "
                            + "length(substring(v,-10,2)), substring(left(v,n),1,2) from t",
                    "\tβ😀z\t0\t0\tβ\uD83D\n"
                            + "ab\tab\t1\t0\ta\n"
                            + "\t\t0\t0\t\n"
                            + "\txyz\t-1\t0\txy\n"
                            + "\t\t0\t-1\t\n"
                            + "\t\t-1\t0\t\n",
                    5);
            assertBatchRowsBeforeError("select substring(v,1,case when n=1 then -1 else 1 end) from t",
                    "β\n", "negative substring length is not allowed");
            final Rnd refRnd = new Rnd(42, 7);
            final StringSink rndExp = new StringSink();
            for (int r = 0; r < 6; r++) {
                // Lazy projection evaluates LeftStrFunctionFactory.Func.getStrLen: count before str
                final int n1 = nextRndInt(refRnd, -2, 3, 2);
                final String s1 = nextRndStr(refRnd, 1, 4, 2);
                final int leftLen = (s1 != null && n1 != Numbers.INT_NULL) ? Chars.sliceLength(s1.length(), n1) : -1;
                final String v1 = nextRndVarchar(refRnd, 1, 4, 2);
                final int n2 = nextRndInt(refRnd, -2, 3, 2);
                final String rv = rightCodePoints(v1, n2);
                rndExp.put(leftLen).put('\t');
                if (rv != null) {
                    rndExp.put(rv);
                }
                rndExp.put('\t').put(refRnd.nextLong()).put('\n');
            }
            assertBatchRandom("select length(left(rnd_str(1,4,2),rnd_int(-2,3,2))), "
                            + "right(rnd_varchar(1,4,2),rnd_int(-2,3,2)), rnd_long() from t",
                    42, 7, rndExp.toString(), 3, refRnd.getSeed0(), refRnd.getSeed1());
        });
    }

    @Test
    public void testColumnTextSubstringFrom() throws Exception {
        // substring(s FROM n) reads from the character n, counted from 1, to the end, as PostgreSQL does: all of the
        // text from a character before the first one, the empty text from one past the last, and NULL for a NULL text or
        // start. A character of four UTF-8 bytes counts as the two chars it has in a STRING, for a VARCHAR too. The
        // start is a column, a constant and a bind variable; length() tells NULL, -1, from the empty text
        assertMemoryLeak(() -> {
            final String[] texts = {null, "", "a", "abcdef", "раз два", "β中😀z", "😀"};
            final Integer[] starts = {null, Integer.MIN_VALUE + 1, -3, 0, 1, 2, 3, 6, 7, 8, Integer.MAX_VALUE};
            execute("CREATE TABLE t (id INT, s STRING, v VARCHAR, n INT)");
            final StringBuilder rows = new StringBuilder("INSERT INTO t VALUES ");
            for (int i = 0; i < texts.length * starts.length; i++) {
                final String text = texts[i / starts.length] == null ? "NULL" : "'" + texts[i / starts.length] + "'";
                rows.append(i == 0 ? "" : ", ").append('(').append(i).append(", ").append(text).append(", ").append(text).append(", ")
                        .append(starts[i % starts.length]).append(')');
            }
            execute(rows.toString());
            final String projection = "SELECT id, substring(s FROM %1$s) a, substring(v FROM %1$s) b, length(substring(s FROM %1$s)) c, length(substring(v FROM %1$s)) d FROM t";
            final StringBuilder expected = new StringBuilder("id\ta\tb\tc\td\n");
            int matches = 0;
            for (int i = 0; i < texts.length * starts.length; i++) {
                final String part = substringFrom(texts[i / starts.length], starts[i % starts.length]);
                appendSubstrings(expected, i, part);
                matches += "z".equals(part) || "a".equals(part) ? 1 : 0;
            }
            assertBatch(String.format(projection, "n"), expected.toString(), null);
            for (Integer start : starts) {
                expected.setLength(0);
                expected.append("id\ta\tb\tc\td\n");
                for (int i = 0; i < texts.length; i++) {
                    appendSubstrings(expected, i * starts.length, substringFrom(texts[i], start));
                }
                final String firsts = projection + " WHERE id % " + starts.length + " = 0";
                assertBatch(firsts.replace("%1$s", start == null ? "NULL::INT" : start.toString()), expected.toString(), null);
                bindVariableService.clear();
                bindVariableService.setInt("n", start == null ? Numbers.INT_NULL : start);
                assertBatch(firsts.replace("%1$s", ":n"), expected.toString(), null);
            }
            bindVariableService.clear();
            // a filter and a group key read the result
            Assert.assertTrue(matches > 0);
            for (String column : new String[]{"s", "v"}) {
                assertBatch("SELECT count() c FROM t WHERE substring(" + column + " FROM n) IN ('a', 'z')", "c\n" + matches + "\n", null);
                assertBatch("SELECT substring(" + column + " FROM 3) k, count() c FROM t WHERE " + column + " IN ('abcdef', 'a') GROUP BY k ORDER BY k",
                        "k\tc\n\t" + starts.length + "\ncdef\t" + starts.length + "\n", null);
            }
        });
    }

    @Test
    public void testColumnTextTransformResults() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x, case x%5 when 0 then null when 1 then ' Äβ😀 ' when 2 then '' "
                    + "when 3 then '    ' else '中' end::string s from long_sequence(4103))");
            execute("alter table t add column v varchar");
            execute("update t set v=s::varchar");
            assertBatch("select upper(trim(s)) a, lower(trim(v)) b, length(trim(v)) n, length_bytes(trim(v)) bytes from t limit 1",
                    "a\tb\tn\tbytes\nÄΒ😀\täβ😀\t3\t8\n", null);
            final String[] baseRows = {
                    "\t\t\t\t\t\t\t\t\t\t\t\t\t\n",
                    "Äβ😀 \t Äβ😀\tÄβ😀\tÄβ😀 \t Äβ😀\tÄβ😀\t äβ😀 \t äβ😀 \t ÄΒ😀 \t ÄΒ😀 \t äβ😀 \t äβ😀 \t ÄΒ😀 \t ÄΒ😀 \n",
                    "\t\t\t\t\t\t\t\t\t\t\t\t\t\n",
                    "\t\t\t\t\t\t    \t    \t    \t    \t    \t    \t    \t    \n",
                    "中\t中\t中\t中\t中\t中\t中\t中\t中\t中\t中\t中\t中\t中\n"
            };
            final StringSink q1 = new StringSink();
            for (int x = 4103; x >= 1; x--) {
                if (x % 3 != 1) {
                    q1.put(baseRows[x % 5]);
                }
            }
            assertBatchData("select ltrim(s),rtrim(s),trim(s),ltrim(v),rtrim(v),trim(v),lower(s),lower(v),"
                    + "upper(s),upper(v),to_lowercase(s),to_lowercase(v),to_uppercase(s),to_uppercase(v) "
                    + "from t where x%3 != 1 order by x desc", q1.toString(), 14);
            final String[] q2Rows = {
                    "\t\tfalse\t-1\tnull\n",
                    " äβ😀 \t ÄΒ😀 \tfalse\t9\t1\n",
                    "\t\ttrue\t0\t1\n",
                    "    \t    \tfalse\t0\t1\n",
                    "中\t中\ttrue\t3\t1\n"
            };
            final StringSink q2 = new StringSink();
            for (int x = 1; x <= 11; x++) {
                q2.put(q2Rows[x % 5]);
            }
            assertBatchData("select lower(s) lo, upper(lo), starts_with(trim(v),lower(lo)), "
                    + "length_bytes(ltrim(v)), position(upper(s),upper(s)) from t limit 11", q2.toString(), 5);
            // Counts of x in 1..4103 by x%5:
            // x%5==0: 820 (null, length=-1 -> sum=-820)
            // x%5==1: 821 ('ÄΒ😀', length(trim(' Äβ😀 '))=4 UTF-16 chars -> sum=3284)
            // x%5==2: 821 ('', length=0) and x%5==3: 821 ('', length=0) -> grouped under '', sum=0
            // x%5==4: 820 ('中', length=1 -> sum=820)
            // ORDER BY k: null (''), '' (empty), 'ÄΒ😀', '中'
            assertBatchData("select upper(trim(s)) k, sum(length(trim(s))) from t group by k order by k",
                    "\t-820\n\t0\nÄΒ😀\t3284\n中\t820\n", 2);
            final Rnd refRnd = new Rnd(42, 7);
            final StringSink rndExp = new StringSink();
            for (int r = 0; r < 40; r++) {
                final String s1 = nextRndStr(refRnd, 2, 9, 2);
                if (s1 != null) {
                    rndExp.put(s1.trim());
                }
                rndExp.put('\t');
                final String v1 = nextRndVarchar(refRnd, 2, 9, 2);
                if (v1 != null) {
                    rndExp.put(toLowerUnit(v1));
                }
                rndExp.put('\t');
                final String s2 = nextRndStr(refRnd, 2, 9, 2);
                rndExp.put(s2 != null ? s2.length() : -1).put('\n');
            }
            assertBatchRandom("select trim(rnd_str(2,9,2)), lower(rnd_varchar(2,9,2)), length(lower(rnd_str(2,9,2))) from t limit 40",
                    42, 7, rndExp.toString(), 3, refRnd.getSeed0(), refRnd.getSeed1());
        });
    }

    @Test
    public void testColumnTopsOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            execute("CREATE TABLE tops (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO tops SELECT ts FROM all_types WHERE ts < '2024-01-01T04:30'");
            final StringSink columns = new StringSink();
            final String[][] baseRows = new String[3_000][];
            final long[] baseTs = new long[3_000];
            final int[] baseTypes;
            final String[] baseNames;
            final int tsIdx;
            final int boolIdx;
            final int symIdx;
            final int[] metaOut = new int[4];
            final List<String> namesList = new ArrayList<>();
            final IntList typesList = new IntList();
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT * FROM all_types");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final RecordMetadata metadata = factory.getMetadata();
                    final int colCount = metadata.getColumnCount();
                    metaOut[0] = colCount;
                    metaOut[1] = metadata.getTimestampIndex();
                    metaOut[2] = metadata.getColumnIndex("a_boolean");
                    metaOut[3] = metadata.getColumnIndex("a_symbol");
                    for (int i = 0; i < colCount; i++) {
                        namesList.add(metadata.getColumnName(i));
                        typesList.add(metadata.getColumnType(i));
                        if (i != metaOut[1]) {
                            execute("ALTER TABLE tops ADD COLUMN " + metadata.getColumnName(i) + " " + ColumnType.nameOf(metadata.getColumnType(i)));
                            columns.put(metadata.getColumnName(i)).put(", ");
                        }
                    }
                    final Record record = cursor.getRecord();
                    final StringSink cell = new StringSink();
                    int row = 0;
                    while (cursor.hasNext()) {
                        final String[] cells = new String[colCount];
                        baseTs[row] = record.getTimestamp(metaOut[1]);
                        for (int c = 0; c < colCount; c++) {
                            cell.clear();
                            CursorPrinter.printColumn(record, metadata, c, cell, false, false, "");
                            cells[c] = cell.toString();
                        }
                        baseRows[row++] = cells;
                    }
                    Assert.assertEquals(3_000, row);
                }
            });
            final int colCount = metaOut[0];
            tsIdx = metaOut[1];
            boolIdx = metaOut[2];
            symIdx = metaOut[3];
            baseNames = namesList.toArray(new String[0]);
            baseTypes = new int[colCount];
            for (int i = 0; i < colCount; i++) {
                baseTypes[i] = typesList.getQuick(i);
            }
            columns.put("ts");
            execute("INSERT INTO tops (" + columns + ") SELECT " + columns + " FROM all_types WHERE ts >= '2024-01-01T04:30'");
            execute("ALTER TABLE tops CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02' OR ts IN '2024-01-01T04' OR ts IN '2024-01-01T06'");
            assertBatchParquetPartitions("tops", 4);
            final long cutoff = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01T04:30");
            final StringBuilder expectedStar = new StringBuilder();
            expectedStar.append(baseNames[tsIdx]);
            for (int i = 0; i < colCount; i++) {
                if (i != tsIdx) {
                    expectedStar.append('\t').append(baseNames[i]);
                }
            }
            expectedStar.append('\n');
            final StringBuilder expectedCase = new StringBuilder();
            for (int row = 0; row < 3_000; row++) {
                final boolean isTop = baseTs[row] < cutoff;
                expectedStar.append(baseRows[row][tsIdx]);
                for (int i = 0; i < colCount; i++) {
                    if (i != tsIdx) {
                        expectedStar.append('\t').append(isTop ? nullCellForType(baseTypes[i]) : baseRows[row][i]);
                    }
                }
                expectedStar.append('\n');
                final boolean cond = !isTop && "true".equals(baseRows[row][boolIdx]);
                for (int i = 0; i < colCount; i++) {
                    if (i != symIdx) {
                        expectedCase.append(cond ? baseRows[row][i] : nullCellForType(baseTypes[i])).append('\t');
                    }
                }
                expectedCase.append(isTop ? "" : baseRows[row][symIdx]).append('\n');
            }
            assertBatch("SELECT * FROM tops", expectedStar.toString(), "ts");
            assertBatchData("SELECT " + caseProjection() + " FROM tops", expectedCase.toString(), colCount);
        });
    }

    @Test
    public void testCompileRequestKeepsRowIdsOfNamedTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x::int x from long_sequence(5))");
            execute("create table u as (select x::int y from long_sequence(5))");
            execute("create table w as (select x::int x, x::timestamp ts from long_sequence(5)) timestamp(ts)");
            final TableToken table = engine.verifyTableName("t");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext());
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                context.setQueryEngine(QueryEngine.BATCH);
                // a filter and a projection over the scan keep the row ids of its rows, for the cursor of each execution
                try (RecordCursorFactory factory = compiler.compile("select x + 1 v from t where x % 2 = 0", context, table).getRecordCursorFactory()) {
                    Assert.assertTrue(factory.supportsUpdateRowId(table));
                    for (int pass = 0; pass < 2; pass++) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            for (int row = 1; row < 5; row += 2) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(row, cursor.getRecord().getUpdateRowId());
                                Assert.assertEquals(row + 2, cursor.getRecord().getInt(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
                // the request names the table: a scan of another table keeps no row ids, nor does a plain compile
                try (RecordCursorFactory factory = compiler.compile("select y from u", context, table).getRecordCursorFactory()) {
                    Assert.assertFalse(factory.supportsUpdateRowId(engine.verifyTableName("u")));
                }
                try (RecordCursorFactory factory = compiler.compile("select x from t", context).getRecordCursorFactory()) {
                    Assert.assertFalse(factory.supportsUpdateRowId(table));
                }
                // the rows of any other result are not the rows of the scan: the factory keeps no row ids
                assertBatchRowIdsDropped(compiler, context, "select x, count() c from t order by x", table,
                        "x\tc\n1\t1\n2\t1\n3\t1\n4\t1\n5\t1\n");
                assertBatchRowIdsDropped(compiler, context, "select x, y from t join u on x = y", table,
                        "x\ty\n1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n");
                assertBatchRowIdsDropped(compiler, context, "select x from t order by x desc", table,
                        "x\n5\n4\n3\n2\n1\n");
                assertBatchRowIdsDropped(compiler, context, "select x from t order by x desc limit 2", table,
                        "x\n5\n4\n");
                // decorrelation copies the inner scan of t, which keeps the request
                assertBatchRowIdsDropped(compiler, context,
                        "SELECT a.x, l.n FROM t a CROSS JOIN LATERAL (SELECT count() n FROM t b WHERE b.x < a.x) l",
                        table, "x\tn\n1\t0\n2\t1\n3\t2\n4\t3\n5\t4\n");
                // a backward scan delivers the rows of the table in reverse
                assertBatchRowIdsDropped(compiler, context, "select x from w order by ts desc",
                        engine.verifyTableName("w"), "x\n5\n4\n3\n2\n1\n");
            }
        });
    }

    @Test
    public void testComputedColumnsOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            final StringBuilder expected = new StringBuilder();
            final int[] colCountOut = new int[1];
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT * FROM all_types");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final RecordMetadata metadata = factory.getMetadata();
                    final int colCount = metadata.getColumnCount();
                    colCountOut[0] = colCount;
                    final int boolIdx = metadata.getColumnIndex("a_boolean");
                    final int symIdx = metadata.getColumnIndex("a_symbol");
                    final int intIdx = metadata.getColumnIndex("a_int");
                    final int longIdx = metadata.getColumnIndex("a_long");
                    final int vcIdx = metadata.getColumnIndex("a_varchar");
                    final Record record = cursor.getRecord();
                    final StringSink cell = new StringSink();
                    while (cursor.hasNext()) {
                        final boolean cond = record.getBool(boolIdx);
                        for (int i = 0; i < colCount; i++) {
                            if (i != symIdx) {
                                if (cond) {
                                    cell.clear();
                                    CursorPrinter.printColumn(record, metadata, i, cell, false, false, "");
                                    expected.append(cell);
                                } else {
                                    expected.append(nullCellForType(metadata.getColumnType(i)));
                                }
                                expected.append('\t');
                            }
                        }
                        final CharSequence sym = record.getSymA(symIdx);
                        expected.append(sym != null ? sym : "").append('\t');
                        final int ai = record.getInt(intIdx);
                        final long al = record.getLong(longIdx);
                        expected.append(ai == Numbers.INT_NULL || al == Numbers.LONG_NULL ? "null" : Long.toString(ai + al)).append('\t');
                        final var vc = record.getVarcharA(vcIdx);
                        if (vc != null) {
                            expected.append(vc);
                        }
                        expected.append("x\n");
                    }
                }
            });
            assertBatchData(
                    "SELECT " + caseProjection() + ", a_int + a_long AS c_sum, a_varchar || 'x' AS c_concat FROM all_types",
                    expected.toString(),
                    colCountOut[0] + 2
            );
        });
    }

    @Test
    public void testComputedSymbolCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolSources();
            final String[] ws = new String[5_000];
            final int[] as = new int[5_000];
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT w, a FROM t");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    int idx = 0;
                    while (cursor.hasNext()) {
                        final CharSequence w = record.getStrA(0);
                        ws[idx] = w != null ? w.toString() : null;
                        as[idx] = record.getInt(1);
                        idx++;
                    }
                    Assert.assertEquals(5_000, idx);
                }
            });
            final StringSink expectedProj = new StringSink();
            expectedProj.put("k\ta\n");
            final Map<String, Long> counts = new HashMap<>();
            for (int i = 0; i < 5_000; i++) {
                expectedProj.put(ws[i] != null ? ws[i] : "").put('\t').put(fmtInt(as[i])).put('\n');
                counts.merge(ws[i], 1L, Long::sum);
            }
            final StringSink expectedAgg = new StringSink();
            expectedAgg.put("k\tc\n");
            for (Map.Entry<String, Long> entry : counts.entrySet()) {
                expectedAgg.put(entry.getKey() != null ? entry.getKey() : "").put('\t').put(entry.getValue()).put('\n');
            }
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            try {
                final String[] sqls = {"SELECT w::symbol k, a FROM t", "SELECT w::symbol k, count() c FROM t"};
                final StringSink[] expecteds = {expectedProj, expectedAgg};
                for (int q = 0; q < sqls.length; q++) {
                    final String sql = sqls[q];
                    final StringSink expected = expecteds[q];
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        long rowCount = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            breaker.cancel();
                            while (cursor.hasNext()) {
                                rowCount++;
                            }
                            Assert.fail("expected cancellation");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        // the rows of the first batch are out
                        Assert.assertEquals(sql, 2_047, rowCount);
                        breaker.reset();
                        if (sql.contains("count()")) {
                            // the groups by the key of a symbol have no order
                            TestUtils.assertEquals(sortedRows(expected), printSorted(factory, false));
                        } else {
                            assertFactory(expected, factory);
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testComputedSymbolKeysInternOnOutput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, ('s' || (x % 5))::symbol s, rnd_str('a', 'b', NULL) v FROM long_sequence(10_000))");
            final Map<String, long[]> q1 = new HashMap<>();
            final Map<String, Long> q2 = new HashMap<>();
            final Map<String, Long> q3 = new HashMap<>();
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT x, s, v FROM t");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        final long x = record.getLong(0);
                        final CharSequence sCs = record.getSymA(1);
                        final String s = sCs != null ? sCs.toString() : null;
                        final CharSequence vCs = record.getStrA(2);
                        final String v = vCs != null ? vCs.toString() : null;
                        final String k1 = (s != null ? s : "") + "-" + (v != null ? v : "");
                        final long[] acc1 = q1.computeIfAbsent(k1, ignored -> new long[2]);
                        acc1[0]++;
                        acc1[1] += x;
                        final String k2 = (x % 3) + "\t" + (v != null ? v : "") + (s != null ? s : "");
                        q2.merge(k2, x, Math::max);
                        final String k3 = x > 5_000 ? s : null;
                        q3.merge(k3, 1L, Long::sum);
                    }
                }
            });
            final StringBuilder e1 = new StringBuilder("k\tc\tsx\n");
            for (Map.Entry<String, long[]> e : q1.entrySet()) {
                e1.append(e.getKey()).append('\t').append(e.getValue()[0]).append('\t').append(e.getValue()[1]).append('\n');
            }
            assertBatchUnordered("SELECT (s || '-' || v)::symbol k, count() c, sum(x) sx FROM t GROUP BY k", e1.toString());
            final StringBuilder e2 = new StringBuilder("m\tk\tmx\n");
            for (Map.Entry<String, Long> e : q2.entrySet()) {
                e2.append(e.getKey()).append('\t').append(e.getValue()).append('\n');
            }
            assertBatchUnordered("SELECT x % 3 m, (v || s)::symbol k, max(x) mx FROM t GROUP BY m, k", e2.toString());
            final StringBuilder e3 = new StringBuilder("k\tc\n");
            for (Map.Entry<String, Long> e : q3.entrySet()) {
                e3.append(e.getKey() != null ? e.getKey() : "").append('\t').append(e.getValue()).append('\n');
            }
            assertBatchUnordered("SELECT CASE WHEN x > 5_000 THEN s END::symbol k, count() c FROM t GROUP BY k", e3.toString());
        });
    }

    @Test
    public void testComputedSymbolPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT a, v::symbol k FROM t WHERE a > 0", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Projection   |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - columns: [a, v::SYMBOL AS k]
                      1 - filter: a > 0
                          read after filter: v
                    """);
            assertExplain("SELECT v::symbol k, count() FROM t", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [v::SYMBOL AS k]
                          values: [count()]
                    """);
        });
    }

    @Test
    public void testComputedSymbolsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolSources();
            final int n = 5_000;
            final long[] ts = new long[n];
            final String[] tsStr = new String[n];
            final int[] a = new int[n];
            final String[] s = new String[n];
            final String[] v = new String[n];
            final String[] str = new String[n];
            final String[] w = new String[n];
            final int ni = 100;
            final String[] tiTsStr = new String[ni];
            final String[] tiS = new String[ni];
            final long[] tiA = new long[ni];
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT ts, a, s, v, str, w FROM t");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    final StringSink sink = new StringSink();
                    int i = 0;
                    while (cursor.hasNext()) {
                        ts[i] = rec.getTimestamp(0);
                        sink.clear();
                        MicrosTimestampDriver.INSTANCE.append(sink, ts[i]);
                        tsStr[i] = sink.toString();
                        a[i] = rec.getInt(1);
                        final CharSequence sc = rec.getSymA(2);
                        s[i] = sc != null ? sc.toString() : null;
                        final var vc = rec.getVarcharA(3);
                        v[i] = vc != null ? vc.toString() : null;
                        final CharSequence stc = rec.getStrA(4);
                        str[i] = stc != null ? stc.toString() : null;
                        final CharSequence wc = rec.getStrA(5);
                        w[i] = wc != null ? wc.toString() : null;
                        i++;
                    }
                    Assert.assertEquals(n, i);
                }
                try (RecordCursorFactory factory = select("SELECT ts, s, a FROM ti");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    final StringSink sink = new StringSink();
                    int i = 0;
                    while (cursor.hasNext()) {
                        sink.clear();
                        MicrosTimestampDriver.INSTANCE.append(sink, rec.getTimestamp(0));
                        tiTsStr[i] = sink.toString();
                        final CharSequence sc = rec.getSymA(1);
                        tiS[i] = sc != null ? sc.toString() : null;
                        tiA[i] = rec.getLong(2);
                        i++;
                    }
                    Assert.assertEquals(ni, i);
                }
            });

            // filter, sort and limit
            final StringBuilder sb = new StringBuilder();
            for (int i = 0; i < n; i++) {
                if (!"k7".equals(w[i])) {
                    sb.append(w[i]).append('\t').append(fmtInt(a[i])).append('\n');
                }
            }
            assertBatchDataUnordered("SELECT w::symbol k, a FROM t WHERE w::symbol <> 'k7'", sb.toString(), 2);

            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                if ("x".equals(v[i])) {
                    sb.append("x\t").append(fmtInt(a[i])).append('\n');
                }
            }
            assertBatchDataUnordered("SELECT * FROM (SELECT v::symbol k, a FROM t) WHERE k = 'x'", sb.toString(), 2);

            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                if (v[i] == null || "x".equals(v[i]) || v[i].isEmpty()) {
                    sb.append(tsStr[i]).append('\t').append(v[i] != null ? v[i] : "").append('\t').append(fmtInt(a[i])).append('\n');
                }
            }
            assertBatchDataUnordered("SELECT * FROM (SELECT ts, v::symbol k, a FROM t) WHERE k IN ('x', '') OR k IS NULL", sb.toString(), 3);

            final Integer[] ord = new Integer[n];
            for (int i = 0; i < n; i++) {
                ord[i] = i;
            }
            Arrays.sort(ord, (i1, i2) -> {
                final int cmp = compareSymbolAsc(w[i2], w[i1]);
                return cmp != 0 ? cmp : Integer.compare(a[i1], a[i2]);
            });
            sb.setLength(0);
            for (int i : ord) {
                sb.append(w[i]).append('\t').append(fmtInt(a[i])).append('\n');
            }
            assertBatchData("SELECT w::symbol k, a FROM t ORDER BY k DESC, a", sb.toString(), 2);

            Arrays.sort(ord, (i1, i2) -> {
                final int cmp = compareSymbolAsc(v[i1], v[i2]);
                return cmp != 0 ? cmp : Long.compare(ts[i1], ts[i2]);
            });
            sb.setLength(0);
            for (int j = 0; j < 7; j++) {
                final int i = ord[j];
                sb.append(v[i] != null ? v[i] : "").append('\t').append(tsStr[i]).append('\n');
            }
            assertBatchData("SELECT v::symbol k, ts FROM t ORDER BY k, ts LIMIT 7", sb.toString(), 2);

            sb.setLength(0);
            for (int i = n - 3; i < n; i++) {
                sb.append(w[i]).append('\n');
            }
            assertBatchData("SELECT w::symbol k FROM t LIMIT -3", sb.toString(), 1);

            sb.setLength(0);
            for (int i = 2_040; i < 2_060; i++) {
                sb.append(w[i]).append('\n');
            }
            assertBatchData("SELECT w::symbol k FROM t LIMIT 2_040, 2_060", sb.toString(), 1);

            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                sb.append(w[i]).append('\t').append(w[i]).append('\n');
            }
            assertBatchData("SELECT k, k k2 FROM (SELECT w::symbol k FROM t)", sb.toString(), 2);

            // aggregates by a computed key and by a column of a projection
            final TreeMap<String, long[]> byV = new TreeMap<>(BatchEngineScanAndParquetTest::compareSymbolAsc);
            final Map<String, Integer> firstAByV = new HashMap<>();
            long totalSumA = 0;
            boolean hasAnyA = false;
            for (int i = 0; i < n; i++) {
                final long[] acc = byV.computeIfAbsent(v[i], ignored -> new long[3]); // [count, sum, nonNullCount]
                acc[0]++;
                if (a[i] != Numbers.INT_NULL) {
                    acc[1] += a[i];
                    acc[2]++;
                    totalSumA += a[i];
                    hasAnyA = true;
                }
                firstAByV.putIfAbsent(v[i], a[i]);
            }
            sb.setLength(0);
            for (Map.Entry<String, long[]> e : byV.entrySet()) {
                sb.append(e.getKey() != null ? e.getKey() : "").append('\t')
                        .append(e.getValue()[0]).append('\t')
                        .append(e.getValue()[2] > 0 ? Long.toString(e.getValue()[1]) : "null").append('\n');
            }
            assertBatchData("SELECT v::symbol k, count() c, sum(a) sa FROM t ORDER BY k", sb.toString(), 3);

            final Map<String, Long> countByW = new HashMap<>();
            for (int i = 0; i < n; i++) {
                countByW.merge(w[i], 1L, Long::sum);
            }
            final List<Map.Entry<String, Long>> sortedW = new ArrayList<>(countByW.entrySet());
            sortedW.sort((e1, e2) -> {
                final int cmp = Long.compare(e2.getValue(), e1.getValue());
                return cmp != 0 ? cmp : compareSymbolAsc(e1.getKey(), e2.getKey());
            });
            sb.setLength(0);
            for (int j = 0; j < 5; j++) {
                sb.append(sortedW.get(j).getKey()).append('\t').append(sortedW.get(j).getValue()).append('\n');
            }
            assertBatchData("SELECT w::symbol k, count() c FROM t ORDER BY c DESC, k LIMIT 5", sb.toString(), 2);

            sb.setLength(0);
            for (Map.Entry<String, long[]> e : byV.entrySet()) {
                sb.append(e.getKey() != null ? e.getKey() : "").append('\t')
                        .append(e.getValue()[0]).append('\t')
                        .append(fmtInt(firstAByV.get(e.getKey()))).append('\n');
            }
            assertBatchData("SELECT k, count() c, first(a) f FROM (SELECT v::symbol k, a FROM t) ORDER BY k", sb.toString(), 3);

            sb.setLength(0);
            for (String key : byV.keySet()) {
                sb.append(key != null ? key : "").append('\n');
            }
            assertBatchData("SELECT DISTINCT v::symbol k FROM t ORDER BY k", sb.toString(), 1);

            final Map<String, Integer> strCounts = new HashMap<>();
            for (int i = 0; i < n; i++) {
                if (str[i] != null) {
                    strCounts.merge(str[i], 1, Integer::sum);
                }
            }
            String modeStr = null;
            int modeCount = -1;
            for (Map.Entry<String, Integer> e : strCounts.entrySet()) {
                if (e.getValue() > modeCount) {
                    modeCount = e.getValue();
                    modeStr = e.getKey();
                }
            }
            assertBatchData(
                    "SELECT count_distinct(w::symbol) c, first(v::symbol) f, last(v::symbol) l, mode(str::symbol) m FROM t",
                    countByW.size() + "\t" + (v[0] != null ? v[0] : "") + "\t" + (v[n - 1] != null ? v[n - 1] : "")
                            + "\t" + (modeStr != null ? modeStr : "") + "\n",
                    4
            );

            sb.setLength(0);
            for (Map.Entry<String, long[]> e : byV.entrySet()) {
                sb.append(e.getKey() != null ? e.getKey() : "").append('\t')
                        .append(e.getValue()[2] > 0 ? Long.toString(e.getValue()[1]) : "null").append('\n');
            }
            sb.append('\t').append(hasAnyA ? Long.toString(totalSumA) : "null").append('\n');
            assertBatchDataUnordered("SELECT k, sum(a) s FROM (SELECT v::symbol k, a FROM t) GROUP BY ROLLUP(k) ORDER BY k", sb.toString(), 2);

            // joins compare the keys of two dictionaries by value
            sb.setLength(0);
            for (int i = 0; i < 20; i++) {
                for (int j = 0; j < 30; j++) {
                    if (Objects.equals(v[i], str[j])) {
                        sb.append(v[i] != null ? v[i] : "").append('\t').append(fmtInt(a[i])).append('\t').append(fmtInt(a[j])).append('\n');
                    }
                }
            }
            assertBatchDataUnordered(
                    "SELECT x.k, x.a, y.a FROM (SELECT v::symbol k, a FROM t LIMIT 20) x JOIN (SELECT str::symbol k, a FROM t LIMIT 30) y ON x.k = y.k",
                    sb.toString(), 3
            );

            sb.setLength(0);
            for (int i = 0; i < 20; i++) {
                for (int j = 30; j < 60; j++) {
                    if (Objects.equals(v[i], v[j])) {
                        final String kv = v[i] != null ? v[i] : "";
                        sb.append(kv).append('\t').append(kv).append('\n');
                    }
                }
            }
            assertBatchDataUnordered(
                    "SELECT x.k, y.k FROM (SELECT v::symbol k FROM t LIMIT 20) x JOIN (SELECT v::symbol k FROM t LIMIT 30, 60) y ON x.k = y.k",
                    sb.toString(), 2
            );

            final Map<String, IntList> yGt3 = new HashMap<>();
            for (int j = 0; j < n; j++) {
                if (a[j] != Numbers.INT_NULL && a[j] > 3) {
                    yGt3.computeIfAbsent(w[j], ignored -> new IntList()).add(a[j]);
                }
            }
            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                final IntList matches = yGt3.get(w[i]);
                if (matches != null) {
                    for (int m = 0; m < matches.size(); m++) {
                        sb.append(w[i]).append('\t').append(fmtInt(a[i])).append('\t').append(fmtInt(matches.getQuick(m))).append('\n');
                    }
                }
            }
            assertBatchDataUnordered(
                    "SELECT x.k, x.a, y.a FROM (SELECT w::symbol k, a FROM t) x JOIN (SELECT w::symbol k, a FROM t WHERE a > 3) y ON x.k = y.k",
                    sb.toString(), 3
            );

            sb.setLength(0);
            for (int i = 0; i < 20; i++) {
                boolean matched = false;
                for (int j = 0; j < 30; j++) {
                    if (Objects.equals(v[i], s[j])) {
                        matched = true;
                        sb.append(v[i] != null ? v[i] : "").append('\t')
                                .append(s[j] != null ? s[j] : "").append('\t')
                                .append(fmtInt(a[j])).append('\n');
                    }
                }
                if (!matched) {
                    sb.append(v[i] != null ? v[i] : "").append("\t\tnull\n");
                }
            }
            assertBatchDataUnordered(
                    "SELECT x.k, y.s, y.a FROM (SELECT v::symbol k FROM t LIMIT 20) x LEFT JOIN (SELECT s, a FROM t LIMIT 30) y ON x.k = y.s",
                    sb.toString(), 3
            );

            final Map<String, Integer> lastStr = new HashMap<>();
            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                lastStr.put(str[i], i);
                final Integer m = lastStr.get(v[i]);
                sb.append(tsStr[i]).append('\t').append(v[i] != null ? v[i] : "").append('\t').append(fmtInt(a[i])).append('\t');
                if (m != null) {
                    sb.append(tsStr[m]).append('\t').append(str[m] != null ? str[m] : "").append('\t').append(fmtInt(a[m])).append('\n');
                } else {
                    sb.append("\t\tnull\n");
                }
            }
            assertBatchDataUnordered(
                    "SELECT * FROM (SELECT ts, v::symbol k, a FROM t) x ASOF JOIN (SELECT ts, str::symbol k, a FROM t) y ON k",
                    sb.toString(), 6
            );

            final Map<String, Integer> lastV = new HashMap<>();
            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                final Integer m = lastV.get(v[i]);
                sb.append(tsStr[i]).append('\t').append(v[i] != null ? v[i] : "").append('\t').append(fmtInt(a[i])).append('\t');
                if (m != null) {
                    sb.append(tsStr[m]).append('\t').append(v[m] != null ? v[m] : "").append('\t').append(fmtInt(a[m])).append('\n');
                } else {
                    sb.append("\t\tnull\n");
                }
                lastV.put(v[i], i);
            }
            assertBatchDataUnordered(
                    "SELECT * FROM (SELECT ts, v::symbol k, a FROM t) x LT JOIN (SELECT ts, v::symbol k, a FROM t) y ON k",
                    sb.toString(), 6
            );

            // one key on both sides
            int lastPosX = -1;
            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                if ("x".equals(v[i])) {
                    if (a[i] != Numbers.INT_NULL && a[i] > 0) {
                        lastPosX = i;
                    }
                    sb.append(tsStr[i]).append("\tx\t").append(fmtInt(a[i])).append('\t');
                    if (lastPosX >= 0) {
                        sb.append(tsStr[lastPosX]).append("\tx\t").append(fmtInt(a[lastPosX])).append('\n');
                    } else {
                        sb.append("\t\tnull\n");
                    }
                }
            }
            assertBatchDataUnordered(
                    "SELECT * FROM (SELECT ts, v::symbol k, a FROM t WHERE v = 'x') x SPLICE JOIN (SELECT ts, concat(v, '')::symbol k, a FROM t WHERE v = 'x' AND a > 0) y ON k",
                    sb.toString(), 6
            );

            // set operations carry the values as strings and restore one dictionary
            final Set<String> unionVS = new HashSet<>();
            for (int i = 0; i < n; i++) {
                unionVS.add(v[i]);
                unionVS.add(s[i]);
            }
            sb.setLength(0);
            for (String key : unionVS) {
                sb.append(key != null ? key : "").append('\n');
            }
            assertBatchDataUnordered("SELECT v::symbol k FROM t UNION SELECT s FROM t", sb.toString(), 1);

            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                sb.append(v[i] != null ? v[i] : "").append('\n');
            }
            for (int i = 0; i < n; i++) {
                sb.append(str[i] != null ? str[i] : "").append('\n');
            }
            assertBatchDataUnordered("SELECT v::symbol k FROM t UNION ALL SELECT str::symbol FROM t", sb.toString(), 1);

            final Set<String> saSet = new HashSet<>();
            for (int i = 0; i < n; i++) {
                saSet.add((s[i] != null ? s[i] : "\0") + "\t" + a[i]);
            }
            final Set<String> exceptOut = new HashSet<>();
            sb.setLength(0);
            for (int i = 0; i < 100; i++) {
                final String key = (v[i] != null ? v[i] : "\0") + "\t" + a[i];
                if (!saSet.contains(key) && exceptOut.add(key)) {
                    sb.append(v[i] != null ? v[i] : "").append('\t').append(fmtInt(a[i])).append('\n');
                }
            }
            assertBatchDataUnordered("SELECT * FROM (SELECT v::symbol k, a FROM t LIMIT 100) EXCEPT SELECT s, a FROM t", sb.toString(), 2);

            final Set<String> strSet = new HashSet<>(Arrays.asList(str));
            final Set<String> interOut = new HashSet<>();
            sb.setLength(0);
            for (int i = 0; i < 100; i++) {
                if (strSet.contains(v[i]) && interOut.add(v[i])) {
                    sb.append(v[i] != null ? v[i] : "").append('\n');
                }
            }
            assertBatchDataUnordered("SELECT * FROM (SELECT v::symbol k FROM t LIMIT 100) INTERSECT SELECT str::symbol FROM t", sb.toString(), 1);

            // LATEST ON, SAMPLE BY and windows key by a computed column
            final Map<String, Integer> latestW = new HashMap<>();
            for (int i = 0; i < n; i++) {
                latestW.put(w[i], i);
            }
            final List<Integer> latestWIdx = new ArrayList<>(latestW.values());
            latestWIdx.sort(Integer::compare);
            sb.setLength(0);
            for (int i : latestWIdx) {
                sb.append(tsStr[i]).append('\t').append(w[i]).append('\t').append(fmtInt(a[i])).append('\n');
            }
            assertBatchDataUnordered("SELECT * FROM (SELECT ts, w::symbol k, a FROM t) LATEST ON ts PARTITION BY k", sb.toString(), 3);

            int lastX = -1;
            int lastZZ = -1;
            for (int i = 0; i < n; i++) {
                if ("x".equals(v[i])) {
                    lastX = i;
                } else if ("zz".equals(v[i])) {
                    lastZZ = i;
                }
            }
            sb.setLength(0);
            final int[] latestVIdx = lastX < lastZZ ? new int[]{lastX, lastZZ} : new int[]{lastZZ, lastX};
            for (int i : latestVIdx) {
                if (i >= 0) {
                    sb.append(tsStr[i]).append('\t').append(v[i]).append('\t').append(fmtInt(a[i])).append('\n');
                }
            }
            assertBatchDataUnordered("SELECT * FROM (SELECT ts, v::symbol k, a FROM t) WHERE k IN ('x', 'zz') LATEST ON ts PARTITION BY k", sb.toString(), 3);

            final long hourMicros = 3_600_000_000L;
            final long b0 = (ts[0] / hourMicros) * hourMicros;
            final long b1 = (ts[n - 1] / hourMicros) * hourMicros;
            final Map<String, Long> sampleCounts = new HashMap<>();
            final StringSink bSink = new StringSink();
            for (int i = 0; i < n; i++) {
                final long b = (ts[i] / hourMicros) * hourMicros;
                bSink.clear();
                MicrosTimestampDriver.INSTANCE.append(bSink, b);
                sampleCounts.merge(bSink + "\t" + (v[i] != null ? v[i] : "\0"), 1L, Long::sum);
            }
            sb.setLength(0);
            for (Map.Entry<String, Long> e : sampleCounts.entrySet()) {
                sb.append(e.getKey().replace("\0", "")).append('\t').append(e.getValue()).append('\n');
            }
            final String sampleExpected = sb.toString();
            assertBatchDataUnordered("SELECT ts, k, count() c FROM (SELECT ts, v::symbol k FROM t) SAMPLE BY 1h", sampleExpected, 3);
            sb.setLength(0);
            for (long b : new long[]{b0, b1}) {
                bSink.clear();
                MicrosTimestampDriver.INSTANCE.append(bSink, b);
                for (String key : byV.keySet()) {
                    final String bk = bSink + "\t" + (key != null ? key : "\0");
                    sb.append(bSink).append('\t').append(key != null ? key : "").append('\t').append(sampleCounts.getOrDefault(bk, 0L)).append('\n');
                }
            }
            assertBatchDataUnordered("SELECT ts, k, count() c FROM (SELECT ts, v::symbol k FROM t) SAMPLE BY 1h FILL(0)", sb.toString(), 3);
            assertBatchDataUnordered("SELECT ts, v::symbol k, count() c FROM t SAMPLE BY 1h", sampleExpected, 3);

            final Map<String, Long> rnMap = new HashMap<>();
            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                final long rn = rnMap.merge(v[i], 1L, Long::sum);
                sb.append(v[i] != null ? v[i] : "").append('\t').append(tsStr[i]).append('\t').append(rn).append('\n');
            }
            assertBatchDataUnordered("SELECT k, ts, row_number() OVER (PARTITION BY k ORDER BY ts) rn FROM (SELECT ts, v::symbol k FROM t)", sb.toString(), 3);

            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                sb.append(w[i]).append('\t')
                        .append(i > 0 ? w[i - 1] : "").append('\t')
                        .append(i + 2 < n ? w[i + 2] : "").append('\n');
            }
            assertBatchDataUnordered("SELECT k, lag(k) OVER () p, lead(k, 2) OVER (ORDER BY ts) n FROM (SELECT ts, w::symbol k FROM t)", sb.toString(), 3);

            // CTEs and sub-queries
            sb.setLength(0);
            for (int i = 0; i < 40; i++) {
                for (int j = 0; j < 40; j++) {
                    if (Objects.equals(v[i], v[j])) {
                        final String kv = v[i] != null ? v[i] : "";
                        sb.append(kv).append('\t').append(fmtInt(a[i])).append('\t').append(kv).append('\t').append(fmtInt(a[j])).append('\n');
                    }
                }
            }
            assertBatchDataUnordered("WITH c AS (SELECT v::symbol k, a FROM t LIMIT 40) SELECT * FROM c x JOIN c y ON x.k = y.k", sb.toString(), 4);

            final Set<String> vSet = byV.keySet();
            sb.setLength(0);
            for (int i = 0; i < ni; i++) {
                if (vSet.contains(tiS[i])) {
                    sb.append(tiTsStr[i]).append('\t').append(tiS[i] != null ? tiS[i] : "").append('\t').append(tiA[i]).append('\n');
                }
            }
            assertBatchDataUnordered("SELECT * FROM ti WHERE s IN (SELECT v::symbol FROM t)", sb.toString(), 3);

            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                if (strSet.contains(s[i])) {
                    sb.append(tsStr[i]).append('\t').append(fmtInt(a[i])).append('\t')
                            .append(s[i] != null ? s[i] : "").append('\t')
                            .append(v[i] != null ? v[i] : "").append('\t')
                            .append(str[i] != null ? str[i] : "").append('\t')
                            .append(w[i]).append('\n');
                }
            }
            assertBatchDataUnordered("SELECT * FROM t WHERE s IN (SELECT str::symbol FROM t)", sb.toString(), 6);

            sb.setLength(0);
            for (int i = 0; i < n; i++) {
                sb.append("p".equals(s[i])).append('\t').append(s[i] != null ? s[i] : "").append('\n');
            }
            assertBatchDataUnordered("SELECT s IN (SELECT 'p'::symbol FROM long_sequence(3)) b, s FROM t", sb.toString(), 2);

            // order-sensitive projections compute a value when it is read
            final String[] abNull = {"a", "b", null};
            Rnd rnd = new Rnd(1, 2);
            sb.setLength(0);
            for (int x = 1; x <= 5_000; x++) {
                final String k = abNull[Math.abs(rnd.nextPositiveInt() % 3)];
                if ("a".equals(k)) {
                    sb.append("a\t").append(x).append('\n');
                }
            }
            assertBatchDataUnordered("SELECT * FROM (SELECT rnd_symbol('a', 'b', NULL) k, x FROM long_sequence(5_000, 1, 2)) WHERE k = 'a'", sb.toString(), 2);

            rnd = new Rnd(1, 2);
            sb.setLength(0);
            for (int x = 1; x <= 30; x++) {
                if ((Math.abs(rnd.nextPositiveInt() % 2)) == 1) {
                    sb.append("b\t").append(x).append('\n');
                }
            }
            assertBatchDataUnordered("SELECT k, x FROM (SELECT rnd_symbol('a', 'b') k, x FROM long_sequence(100, 1, 2) LIMIT 30) WHERE k = 'b'", sb.toString(), 2);

            rnd = new Rnd(1, 2);
            long bCount = 0;
            long nullCount = 0;
            for (int x = 1; x <= 50; x++) {
                final String k = abNull[Math.abs(rnd.nextPositiveInt() % 3)];
                if ("b".equals(k)) {
                    bCount++;
                } else if (k == null) {
                    nullCount++;
                }
            }
            sb.setLength(0);
            if (bCount > 0) {
                sb.append("b\t").append(bCount).append('\n');
            }
            if (nullCount > 0) {
                sb.append("\t").append(nullCount).append('\n');
            }
            assertBatchDataUnordered("SELECT k, count() c FROM (SELECT rnd_symbol('a', 'b', NULL) k FROM long_sequence(5_000, 1, 2) LIMIT 50) WHERE k <> 'a' GROUP BY k", sb.toString(), 2);

            rnd = new Rnd(1, 2);
            sb.setLength(0);
            for (int x = 1; x <= 50; x++) {
                final String k = abNull[Math.abs(rnd.nextPositiveInt() % 3)];
                final String ks = k != null ? k : "";
                sb.append(ks).append('\t').append(ks).append('\n');
            }
            assertBatchDataUnordered("SELECT k, k2 FROM (SELECT k, k::string::symbol k2 FROM (SELECT rnd_symbol('a', 'b', NULL) k FROM long_sequence(100, 1, 2) LIMIT 50))", sb.toString(), 2);

            rnd = new Rnd(3, 4);
            long waCount = 0;
            long wbCount = 0;
            final double pA = 2.0 / 3.0;
            for (int x = 1; x <= 4_000; x++) {
                if (rnd.nextDouble() <= pA) {
                    waCount++;
                } else {
                    wbCount++;
                }
            }
            assertBatchData(
                    "SELECT k, count() c FROM (SELECT rnd_symbol_weighted('a', 2, 'b', 1) k FROM long_sequence(5_000, 3, 4) LIMIT 4_000) ORDER BY k",
                    "a\t" + waCount + "\nb\t" + wbCount + "\n",
                    2
            );

            // list() gives a second reader no symbol table, so the rows match on repeated executions
            final String expectedList = "k\tx\na\t1\n\t2\n\t3\na\t4\n\t5\n\t6\na\t7\n";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                TestUtils.assertEquals(expectedList, printBatch(compiler, sqlExecutionContext, "SELECT list('a', NULL, '') k, x FROM long_sequence(7)"));
                TestUtils.assertEquals(expectedList, printBatch(compiler, sqlExecutionContext, "SELECT list('a', NULL, '') k, x FROM long_sequence(7)"));
            }
            // the PG and HTTP readers read a SYMBOL value as a symbol and as a string, two at a time
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select("SELECT v::symbol k, w::symbol w FROM t");
                 RecordCursor batchCursor = batch.getCursor(sqlExecutionContext)) {
                final Record batchRecord = batchCursor.getRecord();
                for (int row = 0; row < n; row++) {
                    Assert.assertTrue(batchCursor.hasNext());
                    final String[] expectedRow = {v[row], w[row]};
                    for (int col = 0; col < 2; col++) {
                        final String expected = expectedRow[col];
                        final CharSequence symA = batchRecord.getSymA(col);
                        final CharSequence symB = batchRecord.getSymB(col);
                        TestUtils.assertEquals(expected, symA);
                        TestUtils.assertEquals(expected, symB);
                        final CharSequence strA = batchRecord.getStrA(col);
                        final CharSequence strB = batchRecord.getStrB(col);
                        TestUtils.assertEquals(expected, strA);
                        TestUtils.assertEquals(expected, strB);
                        Assert.assertEquals(expected == null ? TableUtils.NULL_LEN : expected.length(), batchRecord.getStrLen(col));
                    }
                }
                Assert.assertFalse(batchCursor.hasNext());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testComputedSymbolsOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "HOUR");
            final StringBuilder expected = new StringBuilder();
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("""
                        SELECT a_boolean, a_byte, a_short, a_char, a_int, a_long, a_float, a_double, a_date,
                        ts, a_string, a_varchar, a_long256, a_symbol, a_ipv4, a_uuid FROM all_types
                        """);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    final StringSink sink = new StringSink();
                    while (cursor.hasNext()) {
                        expected.append(rec.getBool(0)).append('\t');
                        expected.append(rec.getByte(1)).append('\t');
                        expected.append(rec.getShort(2)).append('\t');
                        final char ch = rec.getChar(3);
                        if (ch != 0) {
                            expected.append(ch);
                        }
                        expected.append('\t');
                        final int ai = rec.getInt(4);
                        if (ai != Numbers.INT_NULL) {
                            expected.append(ai);
                        }
                        expected.append('\t');
                        final long al = rec.getLong(5);
                        if (al != Numbers.LONG_NULL) {
                            expected.append(al);
                        }
                        expected.append('\t');
                        final float af = rec.getFloat(6);
                        if (!Numbers.isNull(af)) {
                            sink.clear();
                            sink.put(af);
                            expected.append(sink);
                        }
                        expected.append('\t');
                        final double ad = rec.getDouble(7);
                        if (!Numbers.isNull(ad)) {
                            sink.clear();
                            sink.put(ad);
                            expected.append(sink);
                        }
                        expected.append('\t');
                        final long dt = rec.getDate(8);
                        if (dt != Numbers.LONG_NULL) {
                            expected.append(dt);
                        }
                        expected.append('\t');
                        final long tsVal = rec.getTimestamp(9);
                        if (tsVal != Numbers.LONG_NULL) {
                            expected.append(tsVal);
                        }
                        expected.append('\t');
                        final CharSequence as = rec.getStrA(10);
                        final String aStr = as != null ? as.toString() : null;
                        if (aStr != null) {
                            expected.append(aStr);
                        }
                        expected.append('\t');
                        final var av = rec.getVarcharA(11);
                        if (av != null) {
                            expected.append(av);
                        }
                        expected.append('\t');
                        final long l256Lo = rec.getLong256A(12).getLong0();
                        if (l256Lo != Numbers.LONG_NULL) {
                            expected.append(l256Lo);
                        }
                        expected.append('\t');
                        final CharSequence sym = rec.getSymA(13);
                        if (sym != null) {
                            expected.append(sym);
                        }
                        expected.append('\t');
                        final int ip = rec.getIPv4(14);
                        if (ip != Numbers.IPv4_NULL) {
                            sink.clear();
                            Numbers.intToIPv4Sink(sink, ip);
                            expected.append(sink);
                        }
                        expected.append('\t');
                        final long uLo = rec.getLong128Lo(15);
                        final long uHi = rec.getLong128Hi(15);
                        if (!Uuid.isNull(uLo, uHi)) {
                            sink.clear();
                            new Uuid(uLo, uHi).toSink(sink);
                            expected.append(sink);
                        }
                        expected.append('\t');
                        if (!(ai != Numbers.INT_NULL && ai > 0) && aStr != null) {
                            expected.append(aStr);
                        }
                        expected.append("\tü𝄞\tabc\t\t");
                        sink.clear();
                        MicrosTimestampDriver.INSTANCE.append(sink, tsVal);
                        expected.append(sink).append('\n');
                    }
                }
            });
            // a value per row grows the dictionaries in every batch
            assertBatchData("""
                    SELECT a_boolean::symbol c_boolean, a_byte::symbol c_byte, a_short::symbol c_short, a_char::symbol c_char,
                    a_int::symbol c_int, a_long::symbol c_long, a_float::symbol c_float, a_double::symbol c_double, a_date::symbol c_date,
                    ts::symbol c_ts, a_string::symbol c_string, a_varchar::symbol c_varchar, a_long256::symbol c_long256,
                    a_symbol::string::symbol c_symbol, a_ipv4::string::symbol c_ipv4, a_uuid::string::symbol c_uuid,
                    (CASE WHEN a_int > 0 THEN '' ELSE a_string END)::symbol c_empty, 'ü𝄞'::symbol c_utf8, 'abc'::symbol c_constant,
                    NULL::symbol c_null, ts
                    FROM all_types
                    """, expected.toString(), 21, "ts", false);
        });
    }

    @Test
    public void testComputedSymbolsParallel() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01', 100_000) ts, (x % 7)::int a, rnd_varchar('x', 'y', '', NULL) v, 'k' || (x % 5_000) w
                        FROM long_sequence(300_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            final int total = 300_000;
            final String[] vs = new String[total];
            withQueryEngine(QueryEngine.BATCH, context, () -> {
                try (RecordCursorFactory factory = compiler.compile("SELECT v FROM t", context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    final Record rec = cursor.getRecord();
                    int idx = 0;
                    while (cursor.hasNext()) {
                        final var vc = rec.getVarcharA(0);
                        vs[idx++] = vc != null ? vc.toString() : null;
                    }
                    Assert.assertEquals(total, idx);
                }
            });
            final StringBuilder q1 = new StringBuilder("a\tk\n");
            final StringBuilder q2 = new StringBuilder("a\tk\tn\n");
            for (int x = 1; x <= total; x++) {
                final int a = x % 7;
                if (a > 0) {
                    q1.append(a).append('\t').append(vs[x - 1] != null ? vs[x - 1] : "").append('\n');
                    q2.append(a).append("\tc\t\n");
                }
            }
            for (int pass = 0; pass < 2; pass++) {
                TestUtils.assertEquals(q1.toString(), printBatch(compiler, context, "SELECT a, v::symbol k FROM t WHERE a > 0"));
                // a constant has one dictionary in every driver
                TestUtils.assertEquals(q2.toString(), printBatch(compiler, context, "SELECT a, 'c'::symbol k, NULL::symbol n FROM t WHERE a > 0"));
            }
            // All 5_000 keys k0..k4999 appear exactly 60 times (300_000 / 5_000 = 60); ORDER BY c DESC, k ASC LIMIT 10
            final String[] allKeys = new String[5_000];
            for (int k = 0; k < 5_000; k++) {
                allKeys[k] = "k" + k;
            }
            Arrays.sort(allKeys, BatchEngineScanAndParquetTest::compareSymbolAsc);
            final StringBuilder q3 = new StringBuilder("k\tc\n");
            for (int j = 0; j < 10; j++) {
                q3.append(allKeys[j]).append("\t60\n");
            }
            final long[] countGt2 = new long[5_000];
            final long[] sumGt2 = new long[5_000];
            final int[] latestLt3X = new int[5_000];
            for (int x = 1; x <= total; x++) {
                final int a = x % 7;
                final int k = x % 5_000;
                if (a > 2) {
                    countGt2[k]++;
                    sumGt2[k] += a;
                }
                if (a < 3) {
                    latestLt3X[k] = x;
                }
            }
            final StringBuilder q4 = new StringBuilder("k\tc\ts\n");
            for (String key : allKeys) {
                final int k = Integer.parseInt(key.substring(1));
                q4.append(key).append('\t').append(countGt2[k]).append('\t').append(sumGt2[k]).append('\n');
            }
            final Integer[] latestOrder = new Integer[5_000];
            for (int k = 0; k < 5_000; k++) {
                latestOrder[k] = k;
            }
            Arrays.sort(latestOrder, Comparator.comparingInt(k -> latestLt3X[k]));
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final StringSink tsSink = new StringSink();
            final StringBuilder q5 = new StringBuilder("ts\tk\ta\n");
            for (int k : latestOrder) {
                final int x = latestLt3X[k];
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, baseTs + (x - 1L) * 100_000L);
                q5.append(tsSink).append("\tk").append(k).append('\t').append(x % 7).append('\n');
            }
            for (int pass = 0; pass < 2; pass++) {
                TestUtils.assertEquals(q3.toString(), printBatch(compiler, context, "SELECT w::symbol k, count() c FROM t ORDER BY c DESC, k LIMIT 10"));
                TestUtils.assertEquals(q4.toString(), printBatch(compiler, context, "SELECT k, count() c, sum(a) s FROM (SELECT w::symbol k, a FROM t WHERE a > 2) ORDER BY k"));
                TestUtils.assertEquals(sortedRows(q5.toString()), sortedRows(printBatch(compiler, context, "SELECT * FROM (SELECT ts, w::symbol k, a FROM t WHERE a < 3) LATEST ON ts PARTITION BY k")));
            }
            // the drivers compute the projection, whose dictionary they share
            final String plan = printBatch(compiler, context, "EXPLAIN SELECT a, v::symbol k FROM t WHERE a > 0");
            TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                    -----------------------------------------------
                    | Id | Seg | Operation      | Table | Workers |
                    -----------------------------------------------
                    |  0 | S0  | Ordered Gather |       |       1 |
                    -----------------------------------------------
                    |  1 | S1  | └─Projection   |       |       4 |
                    |* 2 | S1  |   └─Table Scan | t     |       4 |
                    -----------------------------------------------
                    
                      1 - columns: [a, v::SYMBOL AS k]
                      2 - filter: a > 0
                          read after filter: v
                    
                    Note
                      - operation 0 restores scan order for the result
                    """), plan);
        });
    }

    @Test
    public void testCoveringIndexReadsIncludedValuesFromPostings() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (price), price LONG, qty INT)"
                    + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01', 'A', 7, 1), ('2024-01-02', 'B', 8, 2)");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final java.nio.file.Path table = java.nio.file.Path.of(configuration.getDbRoot().toString(), engine.verifyTableName("t").getDirName());
            for (String day : new String[]{"2024-01-01", "2024-01-02"}) {
                try (RandomAccessFile data = new RandomAccessFile(table.resolve(day).resolve("price.d").toFile(), "rw")) {
                    data.writeLong(Long.reverseBytes(99));
                }
            }
            assertBatch("SELECT price, qty FROM t WHERE sym = 'A'", "price\tqty\n99\t1\n", null);
            assertBatch("SELECT price FROM t WHERE sym = 'A'", "price\n7\n", null);
            assertBatch("SELECT price FROM t WHERE sym = 'A' LATEST ON ts PARTITION BY sym", "price\n7\n", null);
            assertBatch("SELECT price FROM t WHERE sym IN ('A', 'B') AND price < 9 LATEST ON ts PARTITION BY sym", "price\n7\n8\n", null);
            bindVariableService.setStr(0, "B");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT price FROM t WHERE sym = $1")) {
                TestUtils.assertEquals("price\n8\n", outcome(factory));
                bindVariableService.setStr(0, "A");
                TestUtils.assertEquals("price\n7\n", outcome(factory));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCoveringIndexSparseKeysOnSeveralDrivers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING INCLUDE(v, s), v LONG, s VARCHAR)"
                    + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO t SELECT x::TIMESTAMP, ('k' || x)::SYMBOL, x, x::VARCHAR FROM long_sequence(120)", context);
            engine.execute("INSERT INTO t SELECT (86_400_000_000L + x)::TIMESTAMP, "
                    + "CASE x % 3 WHEN 0 THEN 'k1' WHEN 1 THEN 'k60' ELSE 'k104' END, x, ('v' || x)::VARCHAR FROM long_sequence(12_000)", context);
            context.changePageFrameSizes(400, 400);
            final String from = " FROM t WHERE ts IN '1970-01-02' AND k IN ('k60','k104')";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT v, s" + from, context).getRecordCursorFactory()) {
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record record = cursor.getRecord();
                        for (int row = 1; row <= 12_000; row++) {
                            if (row % 3 != 0) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(row, record.getLong(0));
                                Assert.assertEquals("v" + row, record.getVarcharA(1).toString());
                            }
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
                final String latestSql = "SELECT k, v, s" + from + " AND v < 10_001 LATEST ON ts PARTITION BY k";
                final String expectedLatest = "k\tv\ts\nk60\t10000\tv10000\nk104\t9998\tv9998\n";
                TestUtils.assertEquals(expectedLatest, printBatch(compiler, context, latestSql));
                TestUtils.assertEquals(expectedLatest, printBatch(compiler, context, latestSql));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCurrentRowsOrdinalsKeepOnlyTheirPartitionRecord() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w AS (SELECT x, x%16384 k, CASE WHEN x%4<>0 THEN x END v, x::TIMESTAMP ts"
                    + " FROM long_sequence(32768)) TIMESTAMP(ts)");
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String sql = "SELECT x,first_value(v) OVER w,first_value(v) IGNORE NULLS OVER w,"
                    + " nth_value(v,1) OVER w,nth_value(v,2) OVER w FROM w WINDOW w AS (PARTITION BY k ORDER BY ts ROWS CURRENT ROW)";
            try (RecordCursorFactory factory = select(sql)) {
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                for (int open = 0; open < 2; open++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record row = cursor.getRecord();
                        int n = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(++n, row.getLong(0));
                            final long expected = n % 4 == 0 ? Numbers.LONG_NULL : n;
                            for (int column = 1; column <= 3; column++) {
                                Assert.assertEquals(expected, row.getLong(column));
                            }
                            Assert.assertEquals(Numbers.LONG_NULL, row.getLong(4));
                        }
                        Assert.assertEquals(32768, n);
                        final long held = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before;
                        final long partitionRecords = 16384L * Long.BYTES;
                        Assert.assertTrue(held + " bytes", held <= partitionRecords + configuration.getGroupByAllocatorDefaultChunkSize() + 65536L);
                    }
                    Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testCursorFunctionAsRecordColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (x INT)");
            assertBatch("SELECT (pg_catalog.pg_class()).relnamespace ns FROM long_sequence(1) ORDER BY ns", "ns\n11\n2200\n", null);
            assertBatch("SELECT ns FROM (SELECT (pg_catalog.pg_class()).relnamespace ns FROM long_sequence(4_100)) ORDER BY ns DESC LIMIT 2", "ns\n2200\n2200\n", null);
            assertBatch("SELECT count() FROM (SELECT pg_class FROM long_sequence(0))", "count\n0\n", null);
            assertBatchDataUnordered("SELECT (pg_catalog.pg_class()).relnamespace FROM long_sequence(2)", "11\n11\n2200\n2200\n", 1);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT pg_class r FROM long_sequence(2) ORDER BY x DESC");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final int nameIndex = factory.getMetadata().getMetadata(0).getColumnIndex("relname");
                // the two records of each x, whose order no key defines
                for (int x = 2; x > 0; x--) {
                    final TreeSet<String> names = new TreeSet<>();
                    for (int i = 0; i < 2; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        names.add(cursor.getRecord().getRecord(0).getStrA(nameIndex).toString());
                    }
                    Assert.assertEquals(new TreeSet<>(List.of("p", "pg_class")), names);
                }
                Assert.assertFalse(cursor.hasNext());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            execute("INSERT INTO p VALUES (3), (7)");
            writeParquet(engine, "p", "p.parquet", 1);
            assertBatch("SELECT (read_parquet('p.parquet')).x i FROM long_sequence(2) ORDER BY i", "i\n3\n3\n7\n7\n", null);
        });
    }

    @Test
    public void testCursorRewindExecutesAgain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (
                        RecordCursorFactory factory = select("SELECT x FROM t WHERE x % 3 = 0")
                ) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int i = 1; i <= 5; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(3L * i, cursor.getRecord().getLong(0));
                        }
                        cursor.toTop();
                        Assert.assertEquals(3_333, assertMultiplesOfThree(cursor));
                        execute("INSERT INTO t SELECT x + 10_000, timestamp_sequence('2024-01-08', 60_000_000) FROM long_sequence(9)");
                        // toTop() rewinds within the cursor's pinned transaction snapshot.
                        cursor.toTop();
                        Assert.assertEquals(3_333, assertMultiplesOfThree(cursor));
                    }
                    // A fresh cursor observes the commit that happened after the previous snapshot was pinned.
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(3_336, assertMultiplesOfThree(cursor));
                    }
                }
                try (
                        RecordCursorFactory factory = select("SELECT rnd_int() r FROM long_sequence(2_100, 7, 11)");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final StringSink first = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), first, true, false);
                    cursor.toTop();
                    final StringSink second = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), second, true, false);
                    TestUtils.assertEquals(first, second);
                }
                bindVariableService.clear();
                bindVariableService.setLong(0, 7);
                try (
                        RecordCursorFactory factory = select("SELECT x FROM t WHERE x < $1");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    Assert.assertTrue(cursor.hasNext());
                    bindVariableService.clear();
                    try {
                        cursor.toTop();
                        Assert.fail("expected the bind variable to be missing");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "undefined bind variable");
                    }
                }
                try (
                        RecordCursorFactory factory = select("SELECT x FROM t")
                ) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        execute("ALTER TABLE t ADD COLUMN y INT");
                        // Pinned snapshot stays readable across toTop() even after a schema change.
                        cursor.toTop();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1L, cursor.getRecord().getLong(0));
                    }
                    // Opening a fresh cursor on the cached factory rejects the stale schema.
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected the schema change to fail a fresh cursor");
                    } catch (TableReferenceOutOfDateException ignored) {
                    }
                }
                assertBatch("SELECT count() FROM t", "count\n10009\n", null);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDecimalArithmeticAndRoundingColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            final BigDecimal[] dA = {new BigDecimal("-2.5"), new BigDecimal("3.5"), new BigDecimal("0.0"), null, new BigDecimal("7.4")};
            final BigDecimal[] dB = {new BigDecimal("1.5"), new BigDecimal("-1.5"), null, new BigDecimal("0.0"), new BigDecimal("2.0")};
            final Integer[] dK = {0, -1, null, 1, 2};
            final StringBuilder expArith = new StringBuilder();
            final StringBuilder expRound = new StringBuilder();
            final StringBuilder expSign = new StringBuilder();
            for (int i = 0; i < dA.length; i++) {
                final BigDecimal a = dA[i];
                final BigDecimal b = dB[i];
                final Integer k = dK[i];
                if (k != null) {
                    final BigDecimal add = a != null && b != null ? a.add(b).setScale(1) : null;
                    final BigDecimal sub = a != null && b != null ? a.subtract(b).setScale(1) : null;
                    final BigDecimal mul = a != null && b != null ? a.multiply(b).setScale(2) : null;
                    final BigDecimal div = a != null && b != null ? a.divide(b, 2, RoundingMode.HALF_EVEN) : null;
                    final BigDecimal rem = a != null && b != null ? a.remainder(b).setScale(1) : null;
                    final BigDecimal add1 = a != null ? a.add(BigDecimal.ONE).setScale(1) : null;
                    final BigDecimal sub1 = b != null ? b.subtract(BigDecimal.ONE).setScale(1) : null;
                    final BigDecimal absAddMul = add != null ? add.abs().multiply(b).setScale(2) : null;
                    final BigDecimal negA = a != null ? a.negate() : null;
                    final BigDecimal caseVal = k < 1 ? negA : b;
                    expArith.append(decFmt(a != null ? a.abs() : null)).append('\t')
                            .append(a != null ? Integer.toString(a.signum()) : "").append('\t')
                            .append(decFmt(negA)).append('\t')
                            .append(decFmt(add)).append('\t')
                            .append(decFmt(sub)).append('\t')
                            .append(decFmt(mul)).append('\t')
                            .append(decFmt(div)).append('\t')
                            .append(decFmt(rem)).append('\t')
                            .append(decFmt(add1)).append('\t')
                            .append(decFmt(sub1)).append('\t')
                            .append(decFmt(absAddMul)).append('\t')
                            .append(decFmt(caseVal)).append('\n');
                }
                expRound.append(decFmt(decRound(a, 1, 0, true, RoundingMode.HALF_UP))).append('\t')
                        .append(decFmt(decRound(a, 1, 0, true, RoundingMode.CEILING))).append('\t')
                        .append(decFmt(decRound(a, 1, k, false, RoundingMode.CEILING))).append('\t')
                        .append(decFmt(decRound(a, 1, 0, true, RoundingMode.FLOOR))).append('\t')
                        .append(decFmt(decRound(a, 1, k, false, RoundingMode.UP))).append('\t')
                        .append(decFmt(decRound(a, 1, -1, true, RoundingMode.DOWN))).append('\t')
                        .append(decFmt(decRound(a, 1, 0, true, RoundingMode.HALF_EVEN))).append('\t')
                        .append(decFmt(decRound(a, 1, k, false, RoundingMode.HALF_EVEN))).append('\t')
                        .append(decFmt(decRound(a, 1, k, false, RoundingMode.HALF_UP))).append('\t')
                        .append("").append('\t')
                        .append(decFmt(decRound(a, 1, k, false, RoundingMode.CEILING))).append('\t')
                        .append(decFmt(decRound(a, 1, 0, true, RoundingMode.CEILING))).append('\t')
                        .append(decFmt(decRound(a, 1, 0, true, RoundingMode.FLOOR))).append('\t')
                        .append(decFmt(decRound(a, 1, 0, true, RoundingMode.UP))).append('\t')
                        .append(decFmt(decRound(a, 1, 0, true, RoundingMode.DOWN))).append('\n');
                if (a != null && a.signum() == 1) {
                    expSign.append(decFmt(a.abs())).append('\n');
                }
            }
            for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                final String table = "d" + precision;
                final String type = "decimal(" + precision + ",1)";
                execute("create table " + table + " (a " + type + ", b " + type + ", k int)");
                execute("insert into " + table + " values (-2.5m,1.5m,0),(3.5m,-1.5m,-1),(0m,null,null),(null,0m,1),(7.4m,2.0m,2)");
                assertBatchData("select abs(a), sign(a), -a, a+b, a-b, a*b, a/b, a%b, a+1, b-1, "
                        + "abs(a+b)*b, case when k<1 then -a else b end from " + table + " where k is not null", expArith.toString(), 12);
                assertBatchData("select round(a),ceil(a),ceiling(a,k),floor(a,0),round_up(a,k),round_down(a,-1),"
                        + "round_half_even(a),round_half_even(a,k),round(a,k),round(a,null::int),"
                        + "ceil(a,k),ceiling(a),floor(a),round_up(a),round_down(a) from " + table, expRound.toString(), 15);
                assertBatchData("select abs(a) from " + table + " where sign(a)=1", expSign.toString(), 1);
            }
            execute("create table limbs (a decimal(76,2), b decimal(38,3), k int)");
            execute("insert into limbs values (-123456789012345678901234567890123456789012345678.75m,12345678901234567890.125m,-2),"
                    + "(9999999999999999999999999999999999999999999999.25m,-9.25m,1),(null,0m,0)");
            final BigDecimal[] lA = {
                    new BigDecimal("-123456789012345678901234567890123456789012345678.75"),
                    new BigDecimal("9999999999999999999999999999999999999999999999.25"),
                    null
            };
            final BigDecimal[] lB = {
                    new BigDecimal("12345678901234567890.125"),
                    new BigDecimal("-9.250"),
                    new BigDecimal("0.000")
            };
            final Integer[] lK = {-2, 1, 0};
            final StringBuilder expLimbs = new StringBuilder();
            for (int i = 0; i < lA.length; i++) {
                final BigDecimal a = lA[i];
                final BigDecimal b = lB[i];
                final Integer k = lK[i];
                expLimbs.append(decFmt(a != null ? a.abs() : null)).append('\t')
                        .append(a != null ? Integer.toString(a.signum()) : "").append('\t')
                        .append(decFmt(a != null ? a.negate() : null)).append('\t')
                        .append(decFmt(a != null && b != null ? a.add(b).setScale(3) : null)).append('\t')
                        .append(decFmt(a != null && b != null ? a.subtract(b).setScale(3) : null)).append('\t')
                        .append(decFmt(a != null && b != null ? a.multiply(b).setScale(5) : null)).append('\t')
                        .append(decFmt(a != null && b != null ? a.divide(b, 5, RoundingMode.HALF_EVEN) : null)).append('\t')
                        .append(decFmt(a != null && b != null ? a.remainder(b).setScale(3) : null)).append('\t')
                        .append(decFmt(a != null && b != null ? b.remainder(a).setScale(3) : null)).append('\t')
                        .append(decFmt(decRound(a, 2, k, false, RoundingMode.HALF_EVEN))).append('\t')
                        .append(decFmt(decRound(b, 3, k, false, RoundingMode.UP))).append('\n');
            }
            assertBatchData("select abs(a),sign(a),-a,a+b,a-b,a*b,a/b,a%b,b%a,round_half_even(a,k),round_up(b,k) from limbs", expLimbs.toString(), 11);
            bindVariableService.setInt(0, 0);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("select round_half_even(a,$1) r from d9 where a<0")) {
                assertFactory("r\n-2.0\n", f);
                bindVariableService.setInt(0, 1);
                assertFactory("r\n-2.5\n", f);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            bindVariableService.clear();
            bindVariableService.setDecimal(0, 0, 0, 0, 25, ColumnType.getDecimalType(38, 1));
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("select a+$1 r from d9 where a<0")) {
                assertFactory("r\n0.0\n", f);
                bindVariableService.setDecimal(0, 0, 0, 0, 35, ColumnType.getDecimalType(38, 1));
                assertFactory("r\n1.0\n", f);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            assertBatchData("select round(a/(k-k),null::int) from d9", "\n\n\n\n\n", 1);
            execute("create table frames as (select x, (x%27-13)::decimal(38,2) a, (x*60000000L)::timestamp ts "
                    + "from long_sequence(4000)) timestamp(ts) partition by day");
            execute("alter table frames convert partition to parquet where ts < '1970-01-03'");
            execute("alter table frames add column b decimal(38,2)");
            execute("insert into frames values (4074,2.50m,244440000000,3.25m)");
            final StringBuilder expFrames = new StringBuilder();
            for (long x = 97; x <= 4000; x += 97) {
                final BigDecimal a = BigDecimal.valueOf(x % 27 - 13).setScale(2);
                final int k = (int) (x % 4 - 2);
                expFrames.append(x).append('\t')
                        .append(a.signum()).append('\t')
                        .append(a.abs().toPlainString()).append('\t')
                        .append("").append('\t')
                        .append(decFmt(decRound(a, 2, k, false, RoundingMode.HALF_UP))).append('\n');
            }
            expFrames.append("4074\t1\t2.50\t5.75\t3.00\n");
            assertBatchData("select x,sign(a),abs(a),a+b,round(a,(x%4-2)::int) from frames where x%97=0", expFrames.toString(), 5);
            execute("create table boundary (a decimal(76,0), b decimal(76,0))");
            execute("insert into boundary values (1m,2m),(3m,4m),(" + "9".repeat(76) + "m,2m)");
            assertBatchRowsBeforeError("select a+b from boundary", "3\n7\n", "'+' operation failed: Overflow in addition: result exceeds maximum precision");
            assertBatchFails("select a/(b-b) from d9", "zero");
            assertBatchFails("select a%(b-b) from d9", "zero");
        });
    }

    @Test
    public void testDecimalCastColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table dc (b byte, h short, i int, l long, f float, d double, s string, v varchar, k symbol)");
            execute("insert into dc values (-3,3,5,-5,2.27,-2.27,'2.5','-2.5','0.5'),(0,0,null,null,null,null,null,null,null)");
            final String expDc = "-3.0\t3.0\t5.0\t-5.0\t2.2\t-2.2\t2.5\t-2.5\t0.5\n0.0\t0.0\t\t\t\t\t\t\t\n";
            final String expDcCast = "-2\t-2\t-2\t-2\t-2.5\t-2.5\t-2.5\t-2.5\t-2.50\t-2.5\t4\t2.5\n"
                    + "3\t3\t3\t3\t3.0\t3.0\t3.0\t3.0\t3.00\t3.0\t3\t3.0\n"
                    + "0\t0\tnull\tnull\tnull\tnull\t\t\t\t\t-1\t\n";
            for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                final String type = "decimal(" + precision + ",1)";
                final String t = "dc" + precision;
                assertBatchData("select b::" + type + ",h::" + type + ",i::" + type + ",l::" + type + ",f::" + type
                        + ",d::" + type + ",s::" + type + ",v::" + type + ",k::" + type + " from dc", expDc, 9);
                execute("create table " + t + " (a " + type + ")");
                execute("insert into " + t + " values (-2.5m),(3.0m),(null)");
                assertBatchData("select a::byte,a::short,a::int,a::long,a::float4,a::double,a::string,a::varchar,"
                        + "a::decimal(38,2),a::decimal(2,1),length(a::varchar),abs(a)::varchar from " + t, expDcCast, 12);
                assertBatchData("select a from " + t + " where (a::int)+1=4", "3.0\n", 1);
            }
            execute("create table dc_time (d date, t timestamp, n timestamp_ns)");
            execute("insert into dc_time values (-2,3,4),(0,0,0),(null,null,null)");
            final String expDcTime = "-2.0\t3.0\t4.0\n0.0\t0.0\t0.0\n\t\t\n";
            for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                final String type = "decimal(" + precision + ",1)";
                assertBatchData("select d::" + type + ",t::" + type + ",n::" + type + " from dc_time", expDcTime, 3);
            }
            execute("insert into dc_time values (12,12,12)");
            for (String column : new String[]{"d", "t", "n"}) {
                assertBatchFails("select " + column + "::decimal(2,1) from dc_time", "[LONG -> DECIMAL(2,1)]");
            }
            execute("create table dcwide (a decimal(76,2))");
            final String wideVal = "-123456789012345678901234567890123456789012345.25";
            execute("insert into dcwide values (" + wideVal + "m),(null)");
            assertBatchData(
                    "select a::float4,a::double,a::string,a::varchar from dcwide",
                    "null\t" + fmtDouble(Numbers.parseDouble(wideVal)) + "\t" + wideVal + "\t" + wideVal + "\nnull\tnull\t\t\n",
                    4
            );
            execute("create table dec_char (c char, i int)");
            execute("insert into dec_char values ('7',0),('8',1)");
            assertBatchData("select c::decimal(10,2),i::decimal(2,2) from dec_char where i=0", "7.00\t0.00\n", 2);
            assertBatchFails("select i::decimal(2,2) from dec_char", "inconvertible");
            bindVariableService.setStr(0, "2.50");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("select (a+$1::decimal(5,2))::string r from dc9 where a<0")) {
                assertFactory("r\n0.00\n", f);
                bindVariableService.setStr(0, "3.50");
                assertFactory("r\n1.00\n", f);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchFails("select a::long from dcwide", "inconvertible");
            assertBatchFails("select a::decimal(38,2) from dcwide", "inconvertible");
            assertBatchFails("select a::decimal(3,0) from dc4", "inconvertible");
            execute("insert into dc values (0,0,0,0,0,0,'oops','broken','NaN')");
            assertBatchFails("select s::decimal(10,2) from dc", "oops");
            assertBatchFails("select v::decimal(10,2) from dc", "broken");
            assertBatchRowsBeforeError("select s::decimal(4,1) from dc", "2.5\n\n", "inconvertible value: `oops` [STRING -> DECIMAL(4,1)]");
        });
    }

    @Test
    public void testDecimalComparisonColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table decimal_pairs (a decimal(38,2), b decimal(76,3), c decimal(38,2))");
            execute("insert into decimal_pairs values (12.50m,12.500m,12.50m),(-0.25m,-0.249m,-0.26m),"
                    + "(null,null,null),(null,2.75m,2.75m),(1m,null,null),(100000000000000000000.00m,99999999999999999999.999m,2m)");
            final BigDecimal[] colA = {
                    new BigDecimal("12.50"), new BigDecimal("-0.25"), null, null,
                    new BigDecimal("1.00"), new BigDecimal("100000000000000000000.00")
            };
            final BigDecimal[] colB = {
                    new BigDecimal("12.500"), new BigDecimal("-0.249"), null,
                    new BigDecimal("2.750"), null, new BigDecimal("99999999999999999999.999")
            };
            final BigDecimal[] colC = {
                    new BigDecimal("12.50"), new BigDecimal("-0.26"), null,
                    new BigDecimal("2.75"), null, new BigDecimal("2.00")
            };
            final BigDecimal[][] rights = {
                    colB,
                    colC,
                    {new BigDecimal("12.5"), new BigDecimal("12.5"), new BigDecimal("12.5"), new BigDecimal("12.5"), new BigDecimal("12.5"), new BigDecimal("12.5")},
                    {new BigDecimal("12"), new BigDecimal("12"), new BigDecimal("12"), new BigDecimal("12"), new BigDecimal("12"), new BigDecimal("12")}
            };
            final String[] rightNames = {"b", "c", "12.5m", "12"};
            for (int r = 0; r < rightNames.length; r++) {
                final String col = rightNames[r];
                final StringBuilder sb = new StringBuilder();
                for (int i = 0; i < colA.length; i++) {
                    appendDecCmp(sb, colA[i], rights[r][i]);
                }
                assertBatchData("select a=" + col + ",a!=" + col + ",a<>" + col + ",a<" + col + ",a<=" + col + ",a>" + col
                        + ",a>=" + col + ",not(a<" + col + "),not(a>=" + col + ") from decimal_pairs", sb.toString(), 9);
            }
            assertBatchData("select a from decimal_pairs where abs(a)>=b and sign(a)<>0", "12.50\n-0.25\n\n100000000000000000000.00\n", 1);
            assertBatchData("select a is null,a is not null, null<b from decimal_pairs",
                    "false\ttrue\tfalse\nfalse\ttrue\tfalse\ntrue\tfalse\tfalse\ntrue\tfalse\tfalse\nfalse\ttrue\tfalse\nfalse\ttrue\tfalse\n", 3);
        });
    }

    @Test
    public void testDescribedEmptiedInputChecksItsReadsInOneOrder() throws Exception {
        // an input the plan proves empty checks the reads of the tables it holds at each opening: the description
        // builds one of its scans as it extracts the scan's runtime intervals, the instantiation the other; every
        // execution checks them in one order, so a context denied both tables fails each opening on the same table
        assertMemoryLeak(() -> {
            execute("CREATE TABLE da AS (SELECT x::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE db AS (SELECT x::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE ds AS (SELECT ('s' || (x % 4))::SYMBOL s, x::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(20)), INDEX(s) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] queries = {
                    "SELECT * FROM (SELECT da.k, db.ts FROM da JOIN db ON (k) WHERE db.ts < now()) WHERE 1 = 2",
                    "SELECT * FROM (SELECT da.k, db.ts FROM db JOIN da ON (k) WHERE db.ts < now()) WHERE 1 = 2",
                    "SELECT * FROM (SELECT da.k, db.ts FROM da JOIN db ON (k) WHERE db.ts < now() AND da.ts < now()) WHERE 1 = 2",
                    // the description builds the scan whose keys a sub-query lists, and the join over it
                    "SELECT * FROM (SELECT da.k, ds.s FROM da JOIN ds ON (k) WHERE ds.s IN (SELECT s FROM ds WHERE k < 3)) WHERE 1 = 2"
            };
            final boolean[] isDenied = {false};
            final AllowAllSecurityContext securityContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    authorizeSelectOnAnyColumn(tableToken);
                }

                @Override
                public void authorizeSelectOnAnyColumn(TableToken tableToken) {
                    if (isDenied[0]) {
                        throw CairoException.nonCritical().put("permission denied: ").put(tableToken.getTableName());
                    }
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)) {
                context.with(securityContext, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                for (String sql : queries) {
                    final QueryEngine previousEngine = context.getQueryEngine();
                    final String batch;
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = engine.select(sql, context)) {
                        // the plan's own execution, then one the plan instantiates while its own is open
                        batch = describedDenial(factory, context, isDenied);
                        final String table = batch.substring("permission denied: ".length());
                        Assert.assertTrue(batch, batch.startsWith("permission denied: ") && sql.contains(" " + table + " "));
                        try (RecordCursor held = factory.getCursor(context)) {
                            Assert.assertFalse(held.hasNext());
                            TestUtils.assertEquals(sql, batch, describedDenial(factory, context, isDenied));
                        }
                        TestUtils.assertEquals(sql, batch, describedDenial(factory, context, isDenied));
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testDirectArrayReductions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table arrays as (select x, array[x::double, null::double, (x+1)::double] a, "
                    + "array[0.5d, 1.5d, 2.5d] b from long_sequence(4103))");
            execute("insert into arrays values (4104, null, null)");
            final String select = "select x, array_count(a), array_avg(a), array_sum(a), array_min(a), array_max(a), "
                    + "array_stddev(a), array_stddev_pop(a), array_stddev_samp(a), dim_length(a, 1), "
                    + "dot_product(a, b), dot_product(a, x::double) from arrays";
            final StringBuilder expMod7 = new StringBuilder();
            for (long x = 4104; x >= 1; x--) {
                if (x % 7 == 2) {
                    if (x == 4104) {
                        expMod7.append("4104\t0\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\t0.0\tnull\n");
                    } else {
                        appendArrayReductionRow(expMod7, x);
                    }
                }
            }
            assertBatchData(select + " where x%7=2 order by x desc", expMod7.toString(), 12);
            final StringBuilder expTail = new StringBuilder();
            appendArrayReductionRow(expTail, 4103);
            expTail.append("4104\t0\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\t0.0\tnull\n");
            assertBatchData(select + " where x>=4103", expTail.toString(), 12);
            assertBatchData("select array_sum(a[2:3]), array_avg(a[2:3]), array_stddev_pop(a[2:3]) from arrays where x<=4",
                    "null\tnull\tnull\nnull\tnull\tnull\nnull\tnull\tnull\nnull\tnull\tnull\n", 3);
            assertBatchData("select x from arrays where x>4100 and (x=4104 or array_sum(a)>0) order by x",
                    "4101\n4102\n4103\n4104\n", 1);
            execute("alter table arrays add column c double[]");
            assertBatch("select array_count(c) n, array_sum(c) s, dim_length(c, 1) d, dot_product(a,c) p from arrays limit 1",
                    "n\ts\td\tp\n0\tnull\tnull\t0.0\n", null);
            execute("create table matrices as (select x, array[[x::double, 2d], [null::double, 4d]] m from long_sequence(3))");
            final String strided = "select array_count(t) n, array_sum(t) s, array_avg(t) a, array_min(t) lo, array_max(t) hi, "
                    + "array_stddev_pop(t) sd, dot_product(t,t) p, dot_product(t, 2d) d from (select transpose(m) t from matrices)";
            final StringBuilder expStrided = new StringBuilder();
            for (int x = 1; x <= 3; x++) {
                // transpose([[x, 2], [NaN, 4]]) = [[x, NaN], [2, 4]] -> non-null elements in traversal order: x, 2, 4
                final double[] vals = {x, 2.0, 4.0};
                final double sum = x + 6.0;
                final double avg = sum / 3.0;
                final double lo = Math.min(x, 2.0);
                final double hi = 4.0;
                final double sd = welfordStdDev(vals, true);
                final double p = x * x + 4.0 + 16.0;
                final double d = x * 2.0 + 4.0 + 8.0;
                expStrided.append("3\t").append(fmtDouble(sum)).append('\t').append(fmtDouble(avg)).append('\t')
                        .append(fmtDouble(lo)).append('\t').append(fmtDouble(hi)).append('\t')
                        .append(fmtDouble(sd)).append('\t').append(fmtDouble(p)).append('\t').append(fmtDouble(d)).append('\n');
            }
            assertBatchData(strided, expStrided.toString(), 8);
            assertBatch("select array_count(a[1:1]) n, array_sum(a[1:1]) s, dim_length(a[1:1],1) d from arrays limit 1",
                    "n\ts\td\n0\tnull\t0\n", null);
            final int jit = sqlExecutionContext.getJitMode();
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                assertBatchData(select + " where x%7=2 order by x desc", expMod7.toString(), 12);
            } finally {
                sqlExecutionContext.setJitMode(jit);
            }
            assertBatchRowsBeforeError("select dim_length(a, case when x<3 then 1 else 2 end) from arrays",
                    "3\n3\n", "array dimension out of bounds [dim=2, dims=1]");
        });
    }

    @Test
    public void testDirectColumnExpressionKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 9)::INT i, (x % 7)::INT j, x::LONG l, CAST(x / 3.0 AS FLOAT) f, x / 3.0 d FROM long_sequence(4103))");
            final StringBuilder q1 = new StringBuilder();
            final StringBuilder q2 = new StringBuilder();
            for (long x = 1; x <= 4103; x++) {
                final int i = (int) (x % 9);
                final int j = (int) (x % 7);
                final float f = (float) (x / 3.0);
                final double d = x / 3.0;
                if (i >= j && i < j + 3) {
                    q1.append((i + j) * 2).append('\t')
                            .append(true).append('\t')
                            .append((long) (-i)).append('\t')
                            .append(fmtDouble(f)).append('\t')
                            .append(fmtDouble(x)).append('\n');
                }
                if (i != 0) {
                    final int vi = j == 0 ? Numbers.INT_NULL : i / j;
                    final long vl = x == 3 ? Numbers.LONG_NULL : x / (x - 3);
                    q2.append(fmtInt(vi)).append('\t')
                            .append(fmtLong(vl)).append('\t')
                            .append(fmtFloat(f / (f - f))).append('\t')
                            .append(fmtDouble(d / (d - d))).append('\n');
                }
            }
            final int saved = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            try {
                assertBatchData("SELECT (i+j)*2 n, i>=j b, (-i)::long w, f::double df, l::double dl FROM t WHERE i >= j AND i < j+3", q1.toString(), 5);
                assertBatchData("SELECT i/j vi, l/(l-3) vl, f/(f-f) vf, d/(d-d) vd FROM t WHERE i!=0", q2.toString(), 4);
            } finally {
                sqlExecutionContext.setJitMode(saved);
            }
        });
    }

    @Test
    public void testDirectColumnKernelsMatchScalarEdges() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (i INT, j INT, l LONG, m LONG, f FLOAT, g FLOAT, d DOUBLE, e DOUBLE, b BOOLEAN, c BOOLEAN)");
            final int[] ints = {Numbers.INT_NULL, 0, 1, -1, Integer.MIN_VALUE + 1, Integer.MAX_VALUE};
            final long[] longs = {Numbers.LONG_NULL, 0, 1, -1, Long.MIN_VALUE + 1, Long.MAX_VALUE};
            final double[] values = {Double.NaN, 0.0, 1.0, -1.0, -0.0, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY,
                    Double.MAX_VALUE, Numbers.DOUBLE_TOLERANCE, Math.nextUp(Numbers.DOUBLE_TOLERANCE), Math.nextDown(Numbers.DOUBLE_TOLERANCE)};
            try (TableWriter writer = getWriter("t")) {
                for (int a = 0; a < values.length; a++) {
                    for (int b = 0; b < values.length; b++) {
                        final TableWriter.Row row = writer.newRow();
                        row.putInt(0, ints[a % ints.length]);
                        row.putInt(1, ints[b % ints.length]);
                        row.putLong(2, longs[a % longs.length]);
                        row.putLong(3, longs[b % longs.length]);
                        row.putFloat(4, (float) values[a]);
                        row.putFloat(5, (float) values[b]);
                        row.putDouble(6, values[a]);
                        row.putDouble(7, values[b]);
                        row.putBool(8, (a & 1) == 0);
                        row.putBool(9, (b & 1) == 0);
                        row.append();
                    }
                }
                writer.commit();
            }
            final StringBuilder expAll = new StringBuilder();
            final StringBuilder expOr = new StringBuilder();
            final StringBuilder expFilter = new StringBuilder();
            for (int a = 0; a < values.length; a++) {
                for (int bIdx = 0; bIdx < values.length; bIdx++) {
                    final int i = ints[a % ints.length];
                    final int j = ints[bIdx % ints.length];
                    final long l = longs[a % longs.length];
                    final long m = longs[bIdx % longs.length];
                    final float f = (float) values[a];
                    final float g = (float) values[bIdx];
                    final double d = values[a];
                    final double e = values[bIdx];
                    final boolean boolB = (a & 1) == 0;
                    final boolean boolC = (bIdx & 1) == 0;
                    final StringBuilder row = new StringBuilder();
                    row.append(fmtLong(i == Numbers.INT_NULL ? Numbers.LONG_NULL : (long) i)).append('\t')
                            .append(fmtDouble(i == Numbers.INT_NULL ? Double.NaN : (double) i)).append('\t')
                            .append(fmtDouble(l == Numbers.LONG_NULL ? Double.NaN : (double) l)).append('\t')
                            .append(fmtDouble(f)).append('\t')
                            .append(boolB && boolC).append('\t')
                            .append(boolB || boolC).append('\t')
                            .append(!boolC);
                    // ij: -i, +, -, *, /, =, !=, <>, <, <=, >, >=
                    final boolean iNull = i == Numbers.INT_NULL;
                    final boolean jNull = j == Numbers.INT_NULL;
                    row.append('\t').append(fmtInt(iNull ? Numbers.INT_NULL : -i))
                            .append('\t').append(fmtInt(iNull || jNull ? Numbers.INT_NULL : i + j))
                            .append('\t').append(fmtInt(iNull || jNull ? Numbers.INT_NULL : i - j))
                            .append('\t').append(fmtInt(iNull || jNull ? Numbers.INT_NULL : i * j))
                            .append('\t').append(fmtInt(iNull || jNull || j == 0 ? Numbers.INT_NULL : i / j))
                            .append('\t').append(i == j)
                            .append('\t').append(i != j)
                            .append('\t').append(i != j)
                            .append('\t').append(Numbers.lessThan(i, j, false))
                            .append('\t').append(Numbers.lessThan(j, i, true))
                            .append('\t').append(Numbers.lessThan(j, i, false))
                            .append('\t').append(Numbers.lessThan(i, j, true));
                    // lm: -l, +, -, *, /, =, !=, <>, <, <=, >, >=
                    final boolean lNull = l == Numbers.LONG_NULL;
                    final boolean mNull = m == Numbers.LONG_NULL;
                    row.append('\t').append(fmtLong(lNull ? Numbers.LONG_NULL : -l))
                            .append('\t').append(fmtLong(lNull || mNull ? Numbers.LONG_NULL : l + m))
                            .append('\t').append(fmtLong(lNull || mNull ? Numbers.LONG_NULL : l - m))
                            .append('\t').append(fmtLong(lNull || mNull ? Numbers.LONG_NULL : l * m))
                            .append('\t').append(fmtLong(lNull || mNull || m == 0 ? Numbers.LONG_NULL : l / m))
                            .append('\t').append(l == m)
                            .append('\t').append(l != m)
                            .append('\t').append(l != m)
                            .append('\t').append(Numbers.lessThan(l, m, false))
                            .append('\t').append(Numbers.lessThan(m, l, true))
                            .append('\t').append(Numbers.lessThan(m, l, false))
                            .append('\t').append(Numbers.lessThan(l, m, true));
                    // fg: -f, +, -, *, /
                    row.append('\t').append(fmtFloat(-f))
                            .append('\t').append(fmtFloat(f + g))
                            .append('\t').append(fmtFloat(f - g))
                            .append('\t').append(fmtFloat(f * g))
                            .append('\t').append(fmtFloat(f / g));
                    // de: -d, +, -, *, /, =, !=, <>, <, <=, >, >=
                    final boolean deEq = Numbers.equals(d, e);
                    final boolean dLtE = !deEq && d < e;
                    final boolean dLeE = deEq || e > d;
                    final boolean dGtE = !deEq && e < d;
                    final boolean dGeE = deEq || d > e;
                    row.append('\t').append(fmtDouble(-d))
                            .append('\t').append(fmtDouble(d + e))
                            .append('\t').append(fmtDouble(d - e))
                            .append('\t').append(fmtDouble(d * e))
                            .append('\t').append(fmtDouble(d / e))
                            .append('\t').append(deEq)
                            .append('\t').append(!deEq)
                            .append('\t').append(!deEq)
                            .append('\t').append(dLtE)
                            .append('\t').append(dLeE)
                            .append('\t').append(dGtE)
                            .append('\t').append(dGeE)
                            .append('\n');
                    expAll.append(row);
                    if (boolB || boolC) {
                        expOr.append(row);
                    }
                    if ((Numbers.lessThan(i, j, false) || Numbers.lessThan(l, m, true)) && !dLtE) {
                        expFilter.append(fmtInt(i)).append('\t').append(fmtDouble(d)).append('\n');
                    }
                }
            }
            final int saved = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            try {
                final StringBuilder sql = new StringBuilder("SELECT i::long,i::double,l::double,f::double,b AND c,b OR c,NOT c");
                for (String pair : new String[]{"ij", "lm", "fg", "de"}) {
                    final char left = pair.charAt(0);
                    final char right = pair.charAt(1);
                    sql.append(",-").append(left);
                    for (String op : new String[]{"+", "-", "*", "/"}) {
                        sql.append(',').append(left).append(op).append(right);
                    }
                    if (left != 'f') {
                        for (String op : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                            sql.append(',').append(left).append(op).append(right);
                        }
                    }
                }
                sql.append(" FROM t");
                assertBatchData(sql.toString(), expAll.toString(), 48);
                assertBatchData(sql + " WHERE b OR c", expOr.toString(), 48);
                assertBatchData("SELECT i,d FROM t WHERE (i<j OR l>=m) AND NOT (d<e)", expFilter.toString(), 2);
            } finally {
                sqlExecutionContext.setJitMode(saved);
            }
        });
    }

    @Test
    public void testDirectColumnTextKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s STRING, v VARCHAR, w VARCHAR, a SYMBOL, b SYMBOL)");
            execute("INSERT INTO t VALUES ('','',NULL,'XY','βγ'), ('A😀','A😀','A😀','βγ','XY'), (NULL,NULL,NULL,NULL,NULL), ('βγ','βγ','βγ','XY','XY')");
            final String[][] rows = {
                    {"", "", null, "XY", "βγ"},
                    {"A😀", "A😀", "A😀", "βγ", "XY"},
                    {null, null, null, null, null},
                    {"βγ", "βγ", "βγ", "XY", "XY"}
            };
            final int saved = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (String op : new String[]{"=", "!=", "<>"}) {
                    final boolean eqOp = "=".equals(op);
                    final StringBuilder exp = new StringBuilder();
                    for (String[] r : rows) {
                        final String s = r[0], v = r[1], w = r[2], a = r[3], b = r[4];
                        exp.append(eqOp == Objects.equals(v, w)).append('\t')
                                .append(eqOp == Objects.equals(a, b)).append('\t')
                                .append(eqOp == Objects.equals(s, a)).append('\t')
                                .append(eqOp == Objects.equals(a, s)).append('\t')
                                .append(eqOp).append('\t')
                                .append(eqOp == "XY".equals(a)).append('\t')
                                .append(eqOp == (v == null)).append('\t')
                                .append(eqOp == (s == null)).append('\n');
                    }
                    assertBatchData("SELECT v" + op + "w, a" + op + "b, s" + op + "a, a" + op + "s, "
                            + "v" + op + "v, a" + op + "'XY', v" + op + "NULL, s" + op + "NULL FROM t", exp.toString(), 8);
                }
                assertBatch("SELECT length(s) cs, length(v) cv, v=w vv, a=b kk, a=s ks, a='XY' c FROM t", """
                        cs\tcv\tvv\tkk\tks\tc
                        0\t0\tfalse\tfalse\tfalse\ttrue
                        3\t2\ttrue\tfalse\tfalse\tfalse
                        -1\t-1\ttrue\ttrue\ttrue\tfalse
                        2\t2\ttrue\ttrue\tfalse\ttrue
                        """, null);
                assertBatch("SELECT length(s)+length(v) n, a!=b k FROM t WHERE v=w OR (a=s AND a!='XY')", """
                        n\tk
                        5\ttrue
                        -2\tfalse
                        4\tfalse
                        """, null);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                bindVariableService.setStr(0, "XY");
                try (RecordCursorFactory factory = select("SELECT length(s) n FROM t WHERE a=$1")) {
                    assertFactory("n\n0\n2\n", factory);
                    bindVariableService.setStr(0, "βγ");
                    assertFactory("n\n3\n", factory);
                    bindVariableService.setStr(0, null);
                    assertFactory("n\n-1\n", factory);
                }
            } finally {
                sqlExecutionContext.setJitMode(saved);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDirectKernelsWithRetainedRowErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r (j VARCHAR)");
            execute("INSERT INTO r VALUES ('[{\"x\":1,\"s\":\"first\"},{\"x\":2,\"s\":\"" + "x".repeat(5000) + "\"},{\"x\":3,\"s\":\"last\"}]')");
            final String from = " FROM r, UNNEST(r.j COLUMNS(x INT, s VARCHAR)) u";
            final int saved = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                assertBatchData("SELECT length(u.s)+1" + from + " WHERE u.x<>2", "6\n5\n", 1);
                assertBatchData("SELECT sum(length(u.s))" + from + " WHERE u.x<>2", "9\n", 1);
                assertBatchData("SELECT u.x" + from + " WHERE u.x=2 OR length(u.s)>0", "1\n2\n3\n", 1);
                assertBatchData("SELECT u.x" + from + " WHERE u.x<>2 AND length(u.s)>0", "1\n3\n", 1);
                final String overflowError = "JSON UNNEST: value exceeds maximum size of 4096 bytes for column 's' at array index 1";
                final String[][] errCases = {
                        {"SELECT u.x, length(u.s)+1" + from, "1\t6\n"},
                        {"SELECT u.x" + from + " WHERE length(u.s)>0", "1\n"}
                };
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String[] errCase : errCases) {
                    final String sql = errCase[0];
                    final String expected = errCase[1] + "error: " + overflowError + "\n";
                    final StringSink actual = new StringSink();
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int i = 0; i < 2; i++) {
                            printRowsBeforeError(factory, actual);
                            TestUtils.assertEquals(sql, expected, actual);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(saved);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDirectProtocolResultCancellationAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            final String sql = "select x from long_sequence(4100)";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = ResultBatch.of(cursor);
                    Assert.assertNotNull(batch);
                    Assert.assertEquals(ResultBatch.Status.READY, batch.poll());
                    final int firstBatchRows = batch.remaining();
                    Assert.assertTrue(firstBatchRows > 0 && firstBatchRows < 4100);
                    batch.skip(firstBatchRows - 1);
                    Assert.assertEquals(ResultBatch.Status.READY, batch.poll());
                    Assert.assertEquals(1, batch.remaining());
                    Assert.assertEquals(firstBatchRows, batch.nextRow().getLong(0));
                    breaker.cancel();
                    while (batch.poll() == ResultBatch.Status.READY) {
                        batch.skip(batch.remaining());
                    }
                    Assert.assertEquals(ResultBatch.Status.FAILED, batch.poll());
                    Assert.assertTrue(((CairoException) batch.getFailure()).isInterruption());
                    Assert.assertSame(batch.getFailure(), Assert.assertThrows(CairoException.class, batch::ensureRows));
                    cursor.setDeliveryBlocked(true);
                    cursor.setDeliveryBlocked(false);
                }
                breaker.reset();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = ResultBatch.of(cursor);
                    int count = 0;
                    while (batch.ensureRows()) {
                        final int rows = batch.remaining();
                        for (int i = 0; i < rows; i++) {
                            Assert.assertEquals(++count, batch.nextRow().getLong(0));
                        }
                    }
                    Assert.assertEquals(ResultBatch.Status.END, batch.poll());
                    Assert.assertEquals(4100, count);
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDirectTextSearchAndByteLengths() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table text_input (s string, n string, v varchar, w varchar, k symbol, c char, b binary)");
            execute("insert into text_input values ('😀β','β','😀β','β','😀β','β',from_base64('YWJj')), "
                    + "('','','','','','X',null), (null,null,null,null,null,null,null), "
                    + "('a',null,'a',null,null,'b',from_base64('YQ=='))");
            assertBatchData("select length(k), length(b), length_bytes(v), starts_with(s,n), starts_with(v,w), "
                    + "strpos(s,n), strpos(v,w), strpos(s,c), position(s,n), position(v,w) from text_input", """
                    3\t3\t6\tfalse\tfalse\t3\t2\t3\t3\t2
                    0\t-1\t0\ttrue\ttrue\t1\t1\t0\t1\t1
                    -1\t-1\t-1\tfalse\tfalse\tnull\tnull\tnull\tnull\tnull
                    -1\t1\t1\tfalse\tfalse\tnull\tnull\t0\tnull\tnull
                    """, 10);
            assertBatch("select strpos(s,n) sc, strpos(v,w) vc, length_bytes(v) bytes, length(k) chars, length(b) binary_len "
                    + "from text_input limit 1", "sc\tvc\tbytes\tchars\tbinary_len\n3\t2\t6\t3\t3\n", null);
            assertBatchData("select starts_with(s,w), strpos(v,n), strpos(k,v), length_bytes(s) from text_input", """
                    false\t3\t1\t6
                    true\t1\t1\t0
                    false\tnull\tnull\t-1
                    false\tnull\tnull\t1
                    """, 4);
        });
    }

    @Test
    public void testEmptyLimitReadsAndReservesNothingBelowIt() throws Exception {
        final AtomicLong builtRows = new AtomicLong();
        runParallel(4, (engine, compiler, context) -> {
            registerRowObserver(engine, "built_row", v -> {
                builtRows.incrementAndGet();
                return v;
            });
            engine.execute("CREATE TABLE hl AS (SELECT (x * 6_000)::INT id FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE hb AS (SELECT x::INT id, x * 2 a FROM long_sequence(" + MEMORY_FLOOR_NARROW_ROWS + "))", context);
            final String join = "SELECT hl.id, hb.a FROM hl LEFT JOIN (SELECT id, built_row(a) a FROM hb) hb ON hl.id = hb.id";
            final String window = "SELECT id, sum(a) OVER (PARTITION BY id % 10) w FROM (SELECT id, built_row(a) a FROM hb)";
            // holds no build of the rows of hb
            final long noBuildLimit = 1L << 20;
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext(), new BindVariableServiceImpl(configuration))) {
                // a LIMIT that keeps no row reads none of its input: the build reads no row of hb and holds none,
                // and neither does the window; the drivers of the probe read no morsel
                for (String limit : new String[]{" LIMIT 0", " LIMIT 5, 5", " LIMIT -0"}) {
                    for (String sql : new String[]{join + limit, window + limit}) {
                        final String expected = sql.startsWith(join) ? "id\ta\n" : "id\tw\n";
                        builtRows.set(0);
                        final PlanAnalysis evidence = decodeEvidence(compiler, serial, sql, expected);
                        Assert.assertEquals(sql, 0, builtRows.get());
                        Assert.assertEquals(sql, 0, evidence.getMetric(PlanAnalysis.Metric.MORSELS));
                        final QueryEngine previousEngine = serial.getQueryEngine();
                        serial.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, serial).getRecordCursorFactory()) {
                            final StringSink rows = new StringSink();
                            Assert.assertNotNull(sql, memoryFloorRows(factory, serial, noBuildLimit, rows));
                            TestUtils.assertEquals(sql, expected, rows);
                        } finally {
                            serial.setQueryEngine(previousEngine);
                        }
                    }
                }
                final String plan = explainBatch(compiler, serial, join + " LIMIT 0");
                TestUtils.assertContains(plan, "|  0 | Limit                |       |       1 |\n|  1 | └─Projection         |       |       1 |\n|* 2 |   └─Hash Left Join   |");
                // the same factory with a LIMIT that a bind variable gives: an execution of no row builds nothing, one of
                // rows builds and reserves the rows of hb, and one of no row again builds nothing
                final QueryEngine previousEngine3 = serial.getQueryEngine();
                serial.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(join + " LIMIT $1", serial).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    for (long limit : new long[]{0, 3, 0}) {
                        serial.getBindVariableService().setLong(0, limit);
                        builtRows.set(0);
                        final PlanAnalysis evidence = memoryFloorRows(factory, serial, 0, rows);
                        Assert.assertNotNull(evidence);
                        Assert.assertEquals(limit == 0 ? 0 : MEMORY_FLOOR_NARROW_ROWS, builtRows.get());
                        // the limit fails the build that one of rows makes
                        Assert.assertEquals(limit == 0, memoryFloorRows(factory, serial, noBuildLimit, new StringSink()) != null);
                        final String expectedRows = limit == 0
                                ? "id\ta\n"
                                : "id\ta\n6000\t12000\n12000\t24000\n18000\t36000\n";
                        TestUtils.assertEquals(expectedRows, rows);
                    }
                } finally {
                    serial.setQueryEngine(previousEngine3);
                }
            }
            // the drivers of hb's scan, which would feed the lanes of the build, read no morsel either
            final String parallel = "SELECT hl.id, hb.a FROM hl LEFT JOIN hb ON hl.id = hb.id LIMIT 0";
            TestUtils.assertContains(explainBatch(compiler, context, parallel), "Hash Build");
            final PlanAnalysis evidence = decodeEvidence(compiler, context, parallel, "id\ta\n");
            Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.MORSELS));
            // they read those of the build once the LIMIT keeps a row
            final PlanAnalysis oneRow = decodeEvidence(compiler, context, "SELECT hl.id, hb.a FROM hl LEFT JOIN hb ON hl.id = hb.id LIMIT 1", "id\ta\n6000\t12000\n");
            Assert.assertTrue(oneRow.getMetric(PlanAnalysis.Metric.MORSELS) > 0);
        });
    }

    @Test
    public void testEmptyScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, rnd_symbol('x', 'y') s, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(100)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");
            assertBatch("SELECT a, ts FROM t WHERE ts IN '2024-01-01' AND ts IN '2024-01-02'", "a\tts\n", "ts");
            assertBatch("SELECT count() FROM t WHERE ts > '2025' AND ts < '2024'", "count\n0\n", null);
            assertBatch("SELECT a FROM t WHERE s = 'x' AND s = 'y'", "a\n", null);
            assertBatch("SELECT s, sum(a) FROM t WHERE ts IN '2024-01-01' AND ts IN '2024-01-02'", "s\tsum\n", null);
            assertBatch("SELECT a FROM t WHERE ts > '2025' AND ts < '2024' UNION ALL SELECT a FROM t WHERE a = 7", "a\n7\n", null);
            assertExplain("SELECT a, ts FROM t WHERE ts IN '2024-01-01' AND ts IN '2024-01-02'", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |  0 | Empty Scan | t     |       1 |
                    -------------------------------------
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT a FROM t WHERE ts > '2025' AND ts < '2024' UNION ALL SELECT a FROM t WHERE a = 7", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Union All      |       |       1 |
                    |  1 | ├─Projection   |       |       1 |
                    |  2 | │ └─Empty Scan | t     |       1 |
                    |* 3 | └─Table Scan   | t     |       1 |
                    -----------------------------------------
                    
                      1 - columns: [a]
                      3 - filter: a = 7
                    """);
            assertBatch("SELECT a, ts FROM t WHERE ts = NULL OR ts = '2024-01-01T05:00'", "a\tts\n6\t2024-01-01T05:00:00.000000Z\n", "ts");
            assertBatch("SELECT a, ts FROM t WHERE ts IN (NULL, '2024-01-01T05:00')", "a\tts\n6\t2024-01-01T05:00:00.000000Z\n", "ts");
            assertExplain("SELECT a, ts FROM t WHERE ts = NULL OR ts = '2024-01-01T05:00'", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts in null, 2024-01-01T05:00:00Z
                    
                    Note
                      - output ordered by ts
                    """);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = select("SELECT s FROM t WHERE ts IN '2024-01-01' AND ts IN '2024-01-02'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertFalse(cursor.hasNext());
                Assert.assertNull(cursor.getSymbolTable(0).valueOf(0));
                Assert.assertNull(cursor.newSymbolTable(0).valueOf(0));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testEmptyScanAuthorizesTheRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_rows (id INT, active BOOLEAN, label STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lp_rows VALUES (3, true, 'c', '2020-01-01T00:00:00Z'), (1, false, 'a', '2020-01-01T00:00:01Z')");
            final StringSink authorized = new StringSink();
            final boolean[] isDenied = {false};
            final AllowAllSecurityContext securityContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    authorized.put(tableToken.getTableName()).put(columnNames).put('\n');
                    if (isDenied[0]) {
                        throw CairoException.nonCritical().put("permission denied");
                    }
                }

                @Override
                public void authorizeSelectOnAnyColumn(TableToken tableToken) {
                    authorized.put(tableToken.getTableName()).put("[*]\n");
                    if (isDenied[0]) {
                        throw CairoException.nonCritical().put("permission denied");
                    }
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)) {
                context.with(securityContext, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                // a read the plan proves empty still reads the table, as far as the caller's rights go
                final String[][] cases = {
                        {"SELECT label FROM lp_rows WHERE id = 'abc'", "lp_rows[label,id]"},
                        {"SELECT label FROM lp_rows WHERE 1 = 2", "lp_rows[label]"},
                        {"SELECT count() FROM lp_rows WHERE 1 = 2", "lp_rows[*]"},
                        {"SELECT label FROM lp_rows WHERE ts > '2030-01-01' AND ts < '2020-01-01'", "lp_rows[label,ts]"},
                        {"SELECT label FROM lp_rows WHERE id > 0", "lp_rows[label,id]"}
                };
                context.setQueryEngine(QueryEngine.BATCH);
                for (String[] c : cases) {
                    final String sql = c[0];
                    final String expectedAuth = c[1];
                    isDenied[0] = false;
                    authorized.clear();
                    try (RecordCursorFactory factory = engine.select(sql, context)) {
                        factory.getCursor(context).close();
                        TestUtils.assertEquals(sql, expectedAuth, distinctLines(authorized));
                        // every opening checks the read, a reused factory's too
                        isDenied[0] = true;
                        final CairoException denied = Assert.assertThrows(sql, CairoException.class, () -> factory.getCursor(context).close());
                        TestUtils.assertContains(denied.getFlyweightMessage(), "permission denied");
                    }
                }
            }
        });
    }

    @Test
    public void testEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            assertBatch("SELECT ts, a + 1 AS b, v FROM t WHERE a > 0", "ts\tb\tv\n", "ts");
        });
    }

    @Test
    public void testExpressionHygieneSubqueryKeysReadADeferredResult() throws Exception {
        // a result whose projection calls a random function computes its rows as they are read, so the batches of the
        // sub-query of keys a symbol filter reads defer their projection: the reader of the keys reads them through
        // it, as STRING, SYMBOL and VARCHAR, both for an index scan of the keys and for the set a filter matches
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hyg_keys (s SYMBOL INDEX, v SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO hyg_keys VALUES
                        ('a', 'a', 1, '2024-01-01T00:00:00'), ('b', 'b', 2, '2024-01-01T00:01:00'), ('c', 'c', 3, '2024-01-01T00:02:00')""");
            for (String keys : new String[]{"rnd_str('b')", "rnd_symbol('b')", "rnd_str('b')::VARCHAR"}) {
                for (String column : new String[]{"s", "v"}) {
                    final String sql = "SELECT x FROM hyg_keys WHERE " + column + " IN (SELECT " + keys + " FROM long_sequence(2))";
                    assertBatch(sql, "x\n2\n", null);
                }
            }
        });
    }

    @Test
    public void testFilterUnderLimitEvaluatesOnlyTheRowsTheLimitReads() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // the n-th kept row, v % 3 <> 0, is v = 3n/2 - 1 for an even n and 3(n+1)/2 - 2 for an odd one; the
            // predicate counts each row it evaluates and waits at v = wait
            final String[] limits = {"10", "1400", "10", "2, 5", "5, 1_400"};
            final int[] loIdx = {0, 0, 0, 2, 5};
            final int[] hiIdx = {10, 1_400, 10, 5, 1_400};
            final int[] waits = {4_000, 4_000, 5, 7, 2_090};
            final int[] evaluated = {14, 2_099, 14, 7, 2_099};
            final LongList kept = new LongList();
            for (long v = 1; v <= 5_000; v++) {
                if (v % 3 != 0) {
                    kept.add(v);
                }
            }
            for (int i = 0; i < limits.length; i++) {
                final String sql = "SELECT v FROM w WHERE test_latched_counter() AND v % 3 <> 0 AND (v <> " + waits[i]
                        + " OR wait_wal_table('waiting')) LIMIT " + limits[i];
                final StringSink expected = new StringSink();
                expected.put("v\n");
                for (int k = loIdx[i]; k < hiIdx[i]; k++) {
                    expected.put(kept.getQuick(k)).put('\n');
                }
                execute("INSERT INTO waiting VALUES (" + i + ")");
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, waits[i] <= evaluated[i] ? 1 : 0, pollFilterBatches(sql, new IntList(), actual));
                Assert.assertEquals(sql, evaluated[i], TestLatchedCounterFunctionFactory.getCount());
                TestUtils.assertEquals(sql, expected, actual);
            }
        });
    }

    @Test
    public void testFilterUnderLimitSkipsTheWaitOfARowItDoesNotRead() throws Exception {
        // the sink fails on any wait, which an asynchronous read would register
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE suspended (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("suspended")).setSuspended(ErrorTag.NONE, "test");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO waiting VALUES (1)");
            // v = 4 waits for the transaction above; a consumer of rows and one of batches read three rows
            final String sql = "SELECT v FROM w WHERE v <> 4 OR wait_wal_table('waiting') LIMIT ";
            withQueryEngine(QueryEngine.BATCH, () -> {
                TaskWait.Sink previous = TaskWait.enter(wait -> Assert.fail("the wait of v = 4 is past the LIMIT"));
                try {
                    for (String limited : new String[]{sql + 3,
                            "SELECT v FROM (SELECT ts, v FROM w WHERE v <> 4 OR wait_wal_table('waiting') ORDER BY ts) LIMIT 3"}) {
                        for (boolean isCursor : new boolean[]{false, true}) {
                            try (RecordCursorFactory factory = select(limited); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                if (isCursor) {
                                    for (int v = 1; v <= 3; v++) {
                                        Assert.assertTrue(cursor.hasNext());
                                        Assert.assertEquals(v, cursor.getRecord().getLong(0));
                                    }
                                    Assert.assertFalse(cursor.hasNext());
                                } else {
                                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                                    Assert.assertEquals(ResultBatch.Status.READY, result.poll());
                                    Assert.assertEquals(3, result.remaining());
                                    while (result.remaining() > 0) {
                                        result.nextRow();
                                    }
                                    Assert.assertEquals(ResultBatch.Status.END, result.poll());
                                }
                            }
                        }
                    }
                } finally {
                    TaskWait.enter(previous);
                }
                // a cursor that reads a fourth row reads the first three, and waits at the fourth, as legacy does
                final AtomicReference<TaskWait> registered = new AtomicReference<>();
                previous = TaskWait.enter(registered::set);
                try (RecordCursorFactory factory = select(sql + 4); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int v = 1; v <= 3; v++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(v, cursor.getRecord().getLong(0));
                        Assert.assertNull(registered.get());
                    }
                    Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                    Assert.assertNotNull(registered.get());
                } finally {
                    TaskWait.enter(previous);
                }
            });
            // nor does the wait of a row past the LIMIT for a transaction a suspended table never applies fail the query
            final String suspended = "SELECT v FROM w WHERE v <> 4 OR wait_wal_table('suspended', 5) LIMIT 3";
            assertBatch(suspended, "v\n1\n2\n3\n", null);
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                assertBatch(suspended, "v\n1\n2\n3\n", null);
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
        });
    }

    @Test
    public void testFilteredTailReadsNoRowThatFailsBeforeIt() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x a, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            context.changePageFrameSizes(100, 100);
            context.setQueryEngine(QueryEngine.BATCH);
            // the predicate of row 5_000 fails, and that of any other row holds
            final String filtered = "SELECT a FROM t WHERE (CASE WHEN a = 5_000 THEN 100_000 ELSE 1 END)::DECIMAL(4,0) > 0";
            final String computed = "SELECT a, (CASE WHEN a = 5_000 THEN 100_000 ELSE 1 END)::DECIMAL(4,0) d FROM t WHERE a % 2 = 0";
            for (String limit : new String[]{" LIMIT -3", " LIMIT -4_000, -3_997"}) {
                final long last = limit.equals(" LIMIT -3") ? 10_000 : 6_003;
                final StringSink rows = new StringSink();
                TestUtils.printSql(compiler, context, filtered + limit, rows);
                TestUtils.assertEquals("a\n" + (last - 2) + '\n' + (last - 1) + '\n' + last + '\n', rows);
            }
            final StringSink rows = new StringSink();
            TestUtils.printSql(compiler, context, computed + " LIMIT -2", rows);
            TestUtils.assertEquals("a\td\n9998\t1\n10000\t1\n", rows);
            for (String sql : new String[]{filtered + " LIMIT -5_001", filtered + " LIMIT -20_000", computed + " LIMIT -2_501"}) {
                try {
                    TestUtils.printSql(compiler, context, sql, rows);
                    Assert.fail("expected cast failure: " + sql);
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: 100000");
                }
            }
        });
    }

    @Test
    public void testFinanceColumnFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table book (bid double, ask double, sizes double[], prices double[])");
            execute("insert into book values (1,2,array[1.0,2.0],array[2.0,3.0]), "
                    + "(0,-0.5,array[1.0],array[0.0]), (null,1,null,null), (2,null,array[1.0],null)");
            final double[] bids = {1.0, 0.0, Double.NaN, 2.0};
            final double[] asks = {2.0, -0.5, 1.0, Double.NaN};
            final double[][] sizes = {{1.0, 2.0}, {1.0}, null, {1.0}};
            final double[][] prices = {{2.0, 3.0}, {0.0}, null, null};
            final StringBuilder expBook = new StringBuilder();
            for (int i = 0; i < bids.length; i++) {
                final double b = bids[i];
                final double a = asks[i];
                final double l2Arr;
                if (sizes[i] == null || prices[i] == null) {
                    l2Arr = Double.NaN;
                } else {
                    double totalSize = 0, totalPrice = 0, rem = a, res = Double.NaN;
                    for (int j = 0; j < sizes[i].length; j++) {
                        totalSize += sizes[i][j];
                        if (totalSize >= a) {
                            res = j == 0 ? prices[i][j] : (totalPrice + rem * prices[i][j]) / a;
                            break;
                        }
                        totalPrice += sizes[i][j] * prices[i][j];
                        rem -= sizes[i][j];
                    }
                    l2Arr = res;
                }
                final double l2Scalar = a >= b ? 12.5 : Double.NaN;
                expBook.append(fmtDouble(FinanceUtils.mid(b, a))).append('\t')
                        .append(fmtDouble(FinanceUtils.spread(b, a))).append('\t')
                        .append(fmtDouble(FinanceUtils.spreadBps(b, a))).append('\t')
                        .append(fmtDouble(FinanceUtils.weightedMid(a, b, a, b))).append('\t')
                        .append(fmtDouble(l2Arr)).append('\t')
                        .append(fmtDouble(l2Scalar)).append('\n');
            }
            assertBatchData("select mid(bid,ask), spread(bid,ask), spread_bps(bid,ask), "
                    + "wmid(ask,bid,ask,bid), l2price(ask,sizes,prices), l2price(bid,ask,12.5) from book", expBook.toString(), 6);
            assertBatchData("select l2price(x,1,-0.0,1,-0.0),l2price(x,1,-0.0,1,-0.0,1,0,1,0,1,0,1,0) from long_sequence(2)",
                    fmtDouble(-0.0) + "\t" + fmtDouble(-0.0) + "\n" + fmtDouble(-0.0) + "\t" + fmtDouble(0.0) + "\n", 2);
            final double[] p6 = {7.0, 6.0, 5.0, 4.0, 3.0, 2.0};
            final StringBuilder exp6 = new StringBuilder();
            for (int x = 1; x <= 8; x++) {
                double ta = 0, pa = 0, rt = x, res = Double.NaN;
                for (int j = 0; j < p6.length; j++) {
                    ta += 1.0;
                    if (ta >= x) {
                        res = j == 0 ? p6[j] : (pa + rt * p6[j]) / x;
                        break;
                    }
                    pa += p6[j];
                    rt -= 1.0;
                }
                exp6.append(fmtDouble(res)).append('\n');
            }
            assertBatchData("select l2price(x,1,7,1,6,1,5,1,4,1,3,1,2) from long_sequence(8)", exp6.toString(), 1);
            for (long[] seeds : new long[][]{{1, 2}, {42, 99}}) {
                final Rnd rnd = new Rnd(seeds[0], seeds[1]);
                final StringBuilder expRnd = new StringBuilder();
                for (int x = 1; x <= 8; x++) {
                    final double v0 = rnd.nextDouble();
                    final double l2;
                    if (2.0 >= x) {
                        l2 = v0;
                    } else {
                        final double v1 = rnd.nextDouble();
                        if (4.0 >= x) {
                            l2 = (2.0 * v0 + (x - 2.0) * v1) / x;
                        } else {
                            final double v2 = rnd.nextDouble();
                            if (6.0 >= x) {
                                l2 = (2.0 * v0 + 2.0 * v1 + (x - 4.0) * v2) / x;
                            } else {
                                l2 = Double.NaN;
                            }
                        }
                    }
                    final long rl = rnd.nextLong();
                    expRnd.append(fmtDouble(l2)).append('\t').append(fmtLong(rl)).append('\n');
                }
                assertBatchRandom("select l2price(x,2,rnd_double(),2,rnd_double(),2,rnd_double()), rnd_long() from long_sequence(8)",
                        seeds[0], seeds[1], expRnd.toString(), 2, rnd.getSeed0(), rnd.getSeed1());
            }
        });
    }

    @Test
    public void testFirstAndLastOfAllRowsReadOneRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fl AS (SELECT x, CASE WHEN x % 10 IN (0, 1) THEN NULL ELSE x * 1.5 END d, ('s' || x % 4)::SYMBOL s, 'v' || x v,"
                    + " (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE fle (x LONG, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            for (int pass = 0; pass < 2; pass++) {
                // each query with its expected data, column count, and LIMIT (or null when reading all rows)
                final Object[][] queries = {
                        {"SELECT first(x) FROM fl", "1\n", 1, "1"},
                        {"SELECT last(x) FROM fl", "20000\n", 1, "-1"},
                        {"SELECT first(x) a, first(d) b, first(v) c, first(s) e, first(x + d) f FROM fl", "1\tnull\tv1\ts1\tnull\n", 5, "1"},
                        {"SELECT last(x) a, last(d) b, last(v) c, last(s) e, last(x + d) f FROM fl", "20000\tnull\tv20000\ts0\tnull\n", 5, "-1"},
                        {"SELECT first(d) a, first(x) b FROM fl WHERE x % 7 = 3 AND x > 9_000", "13507.5\t9005\n", 2, "1"},
                        {"SELECT last(d) a, last(x) b FROM fl WHERE x % 7 = 3 AND x < 9_000", "13497.0\t8998\n", 2, "-1"},
                        {"SELECT first(x) FROM fl WHERE s IN ('s3', 's2', 's1')", "1\n", 1, "1"},
                        {"SELECT last(x) FROM fl WHERE s IN ('s1', 's2', 's3')", "19999\n", 1, "-1"},
                        {"SELECT first(y) FROM (SELECT x * 2 y FROM fl WHERE d > 100) WHERE y > 500", "504\n", 1, "1"},
                        {"SELECT first(x) FROM (SELECT x FROM fl ORDER BY v DESC)", "9999\n", 1, "1"},
                        {"SELECT last(x) FROM (SELECT x FROM fl ORDER BY v DESC)", "1\n", 1, "-1"},
                        {"SELECT first(x) FROM long_sequence(100) WHERE x > 60", "61\n", 1, "1"},
                        {"SELECT first(x) FROM fl WHERE x < 0", "null\n", 1, "1"},
                        {"SELECT last(x) FROM fl WHERE x < 0", "null\n", 1, "-1"},
                        {"SELECT first(x) a, first(d) b FROM fle", "null\tnull\n", 2, "1"},
                        {"SELECT last(x) a, last(d) b FROM fle", "null\tnull\n", 2, "-1"},
                        // the values come from no row, from two rows, from the rows that pass a filter, or from each group
                        {"SELECT first(x) a, last(x) b FROM fl", "1\t20000\n", 2, null},
                        {"SELECT first(x) a, count() b FROM fl", "1\t20000\n", 2, null},
                        {"SELECT first_not_null(d) FROM fl", "3.0\n", 1, null},
                        {"SELECT last_not_null(d) FROM fl", "29998.5\n", 1, null},
                        {"SELECT last(x) FROM long_sequence(100) WHERE x < 60", "59\n", 1, null},
                        {"SELECT first(x) FILTER (WHERE x > 100) FROM fl", "101\n", 1, null},
                        {"SELECT s, first(x) FROM fl GROUP BY s ORDER BY s", "s0\t4\ns1\t1\ns2\t2\ns3\t3\n", 2, null}
                };
                for (Object[] q : queries) {
                    final String sql = (String) q[0];
                    final String expectedData = (String) q[1];
                    final int cols = (int) q[2];
                    final String expectedLimit = (String) q[3];
                    assertBatchData(sql, expectedData, cols);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        final String plan = getPlanSink(sql).getSink().toString();
                        if (expectedLimit == null) {
                            TestUtils.assertNotContains(sql, plan, "limit: ");
                            TestUtils.assertNotContains(sql, plan, "Limit");
                        } else {
                            TestUtils.assertContains(sql, plan, "limit: " + expectedLimit);
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
                // a value of a row that the aggregate does not report fails no query
                assertBatch("SELECT first(CASE WHEN x = 1 THEN 7 ELSE x + 100_000 END::DECIMAL(4, 0)) f FROM fl", "f\n7\n", null);
                assertBatch("SELECT last(CASE WHEN x = 20_000 THEN 7 ELSE x + 100_000 END::DECIMAL(4, 0)) f FROM fl", "f\n7\n", null);
                execute("ALTER TABLE fl CONVERT PARTITION TO PARQUET WHERE ts > 0");
            }
        });
    }

    @Test
    public void testFrameGatherConvertedColumnsAndRepeatedWinners() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table q(ts timestamp, k int, n int, v varchar) timestamp(ts) partition by day bypass wal");
            execute("insert into q select timestamp_sequence('1970-01-02', 1000000), (100-x)::int, x::int, (x*2)::varchar from long_sequence(50)");
            execute("alter table q add column b byte");
            execute("insert into q values ('1970-01-02T00:01:00',0,61,'122',0), ('1970-01-03T00:00:00',101,62,'124',7)");
            execute("alter table q convert partition to parquet list '1970-01-02'");
            execute("alter table q alter column n type string");
            execute("alter table q alter column v type int");
            execute("alter table q alter column b type varchar");
            assertBatch("select k,n,v,b from q order by k limit 3", "k\tn\tv\tb\n0\t61\t122\t0\n50\t50\t100\t\n51\t49\t98\t\n", null);
            execute("create table m as (select x, timestamp_sequence('1970-01-01T23:59:59',250000) ts from long_sequence(253))"
                    + " timestamp(ts) partition by day bypass wal");
            final StringBuilder expAsof = new StringBuilder("x\tk\tn\tv\tb\n");
            for (int x = 1; x <= 253; x++) {
                expAsof.append(x).append('\t');
                if (x <= 4) {
                    expAsof.append("null\t\tnull\t\n");
                } else if (x <= 244) {
                    final int qx = Math.min((x - 5) / 4, 49) + 1;
                    expAsof.append(100 - qx).append('\t').append(qx).append('\t').append(qx * 2).append("\t\n");
                } else {
                    expAsof.append("0\t61\t122\t0\n");
                }
            }
            assertBatch("select m.x,q.k,q.n,q.v,q.b from m asof join q", expAsof.toString(), null);
        });
    }

    @Test
    public void testFrameKeepCapacityWakesOnlyWhatItAdmits() throws Exception {
        // at 16 and 24 MiB only the head of the ordered gather of an ASOF and a HORIZON JOIN over q's Parquet frames may
        // hold the decode pages of its lookup's frames, and the other drivers wait for them. A release of capacity wakes
        // a waiting driver only when its pages fit beside those of the others, in the order the drivers began to wait,
        // and a driver whose pages do not fit waits on, for its morsel to become the head. So the drivers wait about
        // once a morsel, and a wake that the share then refuses again comes only from a driver whose lookup had not
        // measured its frames, at most one for each driver. Before, every release woke every waiting driver, each of
        // which was refused again and waited again: about 360 futile wakes and 430 waits for 83 morsels
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final String[] expectedLookup = buildSegmentFrameLookupExpected();
            for (int s = 0; s < SEGMENT_FRAME_LOOKUP_SHAPES.length; s++) {
                final String sql = SEGMENT_FRAME_LOOKUP_SHAPES[s][0];
                final String expected = expectedLookup[s];
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    for (long limit : new long[]{16L << 20, 24L << 20}) {
                        final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, rows);
                        Assert.assertNotNull(sql, evidence);
                        TestUtils.assertEquals(sql, expected, rows);
                        final String counts = sql + ": " + evidence.getMetric(PlanAnalysis.Metric.PAGE_WAITS) + " waits, " + evidence.getMetric(PlanAnalysis.Metric.FUTILE_WAKES)
                                + " futile wakes, " + evidence.getMetric(PlanAnalysis.Metric.MORSELS) + " morsels";
                        // the drivers of 4 workers and that of the query's thread
                        Assert.assertTrue(counts, evidence.getMetric(PlanAnalysis.Metric.FUTILE_WAKES) <= 5);
                        Assert.assertTrue(counts, evidence.getMetric(PlanAnalysis.Metric.PAGE_WAITS) <= evidence.getMetric(PlanAnalysis.Metric.MORSELS) + 5);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testFrameKeepDriversLetGoOfTheirFramesAsTheyEnd() throws Exception {
        // at 100 MiB every driver of an ASOF and a HORIZON JOIN over q's Parquet frames holds the frames of its lookup
        // under its reservation, at most what the reservation measured, and keeps them from one morsel to the next. Once
        // the consumer has read the rows and the drivers have ended, none holds a frame or a reservation: a driver lets
        // go of them as its claim finds no morsel left, before the execution ends
        final TestWorkerPool pool = new TestWorkerPool("batch-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final String[] expectedLookup = buildSegmentFrameLookupExpected();
            for (int s = 0; s < SEGMENT_FRAME_LOOKUP_SHAPES.length; s++) {
                final String sql = SEGMENT_FRAME_LOOKUP_SHAPES[s][0];
                final String expected = expectedLookup[s];
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    final AtomicLong heldPages = new AtomicLong(-1);
                    final PlanAnalysis evidence = memoryFloorRowsAround(factory, context, 100L << 20, rows, tracker -> {
                    }, tracker -> {
                        awaitDriversParked(pool);
                        heldPages.set(tracker.getBudget().getDecodePageBytes());
                    });
                    TestUtils.assertEquals(sql, expected, rows);
                    // a driver lets go of its frames with their reservation, which four drivers would hold, 38 MB
                    Assert.assertEquals(sql, 0, heldPages.get());
                    Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.FRAME_BYTES) > 0 && evidence.getMetric(PlanAnalysis.Metric.FRAME_BYTES) < evidence.getMetric(PlanAnalysis.Metric.FRAME_PAGE_BYTES));
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testFrameKeepFailedMorselLetsGoOfItsDecodedStorage() throws Exception {
        // the shape of testMemoryAccountFailedMorselLetsGoOfItsPages: two drivers of the hash build over t's 2 MB Parquet
        // days take turns on the decompressed pages under 3.5 MiB. The first row a driver evaluates fails its morsel once
        // the other driver waits for pages, and the other then decodes its own morsel. A driver that leaves its morsel by
        // failure lets go of what its source decoded, and the query raises the failing row's error, never that of the
        // other driver, whose decode would fail the limit next to storage that the failed driver kept
        runParallel(2, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, rpad(x::VARCHAR, 2_000, 's')::VARCHAR s, timestamp_sequence('2024-01-01', 86_400_000) ts"
                    + " FROM long_sequence(2_001)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            engine.execute("CREATE TABLE x AS (SELECT 1L k FROM long_sequence(1))", context);
            final AtomicBoolean isArmed = new AtomicBoolean();
            // a latch per execution, so the failing row of each waits until the other driver claimed its morsel and
            // parked for pages: a failure before that claim would leave the other morsel unclaimed
            final AtomicReference<CountDownLatch> waited = new AtomicReference<>();
            final AtomicBoolean isWaitSeen = new AtomicBoolean();
            final AtomicLong failedId = new AtomicLong();
            registerRowObserver(engine, "fail_once_waited", id -> {
                if (isArmed.compareAndSet(true, false)) {
                    try {
                        isWaitSeen.set(waited.get().await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                    failedId.set(id);
                    throw CairoException.nonCritical().put("morsel fails at ").put(id);
                }
                return id;
            });
            final String sql = "SELECT x.k, t.id FROM x LEFT JOIN (SELECT id, fail_once_waited((id + length(s) - 2_000)::INT) v FROM t) t ON x.k = t.v";
            assertPlanLine(compiler, context, sql, "Hash Build", 2);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 7L << 19);
                engine.getBatchTestHooks().setPageWaitObserver(() -> waited.get().countDown());
                for (int i = 0; i < 4; i++) {
                    waited.set(new CountDownLatch(1));
                    isWaitSeen.set(false);
                    isArmed.set(true);
                    final CairoException failure = Assert.assertThrows(CairoException.class, () -> {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                Assert.fail("no row survives the failure");
                            }
                        }
                    });
                    TestUtils.assertContains(failure.getFlyweightMessage(), "morsel fails at " + failedId.get());
                    Assert.assertTrue("no driver waited for the pages of the failing morsel", isWaitSeen.get());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
            } finally {
                engine.getBatchTestHooks().setPageWaitObserver(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
                engine.getFunctionFactoryCache().getFactories().remove("fail_once_waited");
            }
        });
    }

    @Test
    public void testGatherKeepsLimitBatchOfFrameCompletedAfterStop() throws Exception {
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts, ('v' || x)::VARCHAR v FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (0, '1970-01-02', 'v0')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            // Both workers stay in a job until the consumer has the batch of the frame: the consumer runs the first driver,
            // which claims the frame, offers its only batch and yields. The workers then run both drivers to their check of
            // the breaker, the first driver past its offer, and hold them there until the limit has stopped the gather.
            final TestWorkerPool pool = new TestWorkerPool("gather-stop", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final CountDownLatch delivered = new CountDownLatch(1);
            pool.assign(context -> {
                awaitLatch(delivered);
                return false;
            });
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            final Thread consumer = Thread.currentThread();
            final CountDownLatch held = new CountDownLatch(2);
            final CountDownLatch stopped = new CountDownLatch(1);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 2)
            ) {
                context.with(new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public int getState(long millis, long fd) {
                        if (Thread.currentThread() != consumer && delivered.getCount() == 0) {
                            held.countDown();
                            awaitLatch(stopped);
                        }
                        return super.getState(millis, fd);
                    }

                    @Override
                    public void statefulThrowExceptionIfTrippedTimeThrottled() {
                        if (Thread.currentThread() == consumer && delivered.getCount() > 0 && StackWalker.getInstance().walk(frames -> frames.skip(1).findFirst()
                                .filter(f -> f.getClassName().equals("io.questdb.griffin.batch.BatchPipeline") && f.getMethodName().equals("driveStages"))
                                .isPresent())) {
                            delivered.countDown();
                            awaitLatch(held);
                        }
                        super.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                });
                final long before = Unsafe.getMemUsedByTag(tag);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (
                        RecordCursorFactory factory = compiler.compile("SELECT x, ts, v FROM t WHERE x % 2 = 1 LIMIT 10", context).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    Assert.assertTrue(cursor.hasNext());
                    stopped.countDown();
                    awaitDriversParked(pool);
                    Assert.assertTrue("the frame of the batch the cursor reads stays decoded",
                            Unsafe.getMemUsedByTag(tag) - before >= 1_000L * Long.BYTES);
                    final Record record = cursor.getRecord();
                    for (long x = 1; x < 20; x += 2) {
                        Assert.assertEquals(x, record.getLong(0));
                        Assert.assertEquals(x, record.getTimestamp(1));
                        TestUtils.assertEquals("v" + x, record.getVarcharA(2));
                        Assert.assertEquals(x < 19, cursor.hasNext());
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
            } finally {
                delivered.countDown();
                stopped.countDown();
                pool.halt();
            }
        });
    }

    @Test
    public void testGatherReleasesFinishedParquetFrames() throws Exception {
        // the drivers the test awaits park as the gather is full, not for a read
        readOnTheDriver();
        final int frameRows = 8192;
        final int rowCount = 16 * frameRows;
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("gather-owner", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO t VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final long limit = configuration.getQueryMemoryLimitBytes();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final long before = Unsafe.getMemUsedByTag(tag);
                // a backward scan decodes descending windows, whose batches keep their packed rows: what a paused batch
                // leaves is the memory of a released window, at most a frame of x, each parked driver keeps for its next
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE x % 8192 = 1 ORDER BY ts DESC", context).getRecordCursorFactory()) {
                    for (boolean earlyClose : new boolean[]{true, false}) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            awaitDriversParked(pool);
                            final long retained = Unsafe.getMemUsedByTag(tag) - before;
                            Assert.assertTrue("decoded bytes with one paused batch: " + retained, retained < 5L * frameRows * Long.BYTES);
                            Assert.assertEquals(rowCount - frameRows + 1, cursor.getRecord().getLong(0));
                            if (!earlyClose) {
                                for (long expected = rowCount - 2L * frameRows + 1; expected > 0; expected -= frameRows) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(expected, cursor.getRecord().getLong(0));
                                }
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                        Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
                    }
                }
                assertCompactedParquetPin(compiler, context, pool, frameRows, rowCount);
                long denseBytes = 0;
                for (boolean computed : new boolean[]{true, false}) {
                    try (RecordCursorFactory factory = compiler.compile("SELECT " + (computed ? "x+1" : "x") + " FROM t", context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        final ResultBatch batch = ResultBatch.of(cursor);
                        Assert.assertNotNull(batch);
                        Assert.assertTrue(batch.ensureRows());
                        awaitDriversParked(pool);
                        final long retained = Unsafe.getMemUsedByTag(tag) - before;
                        if (computed) {
                            // the batches keep no decoded frame: what stays is the memory each of the four drivers
                            // keeps to decode its next window into, a window of at most a frame of x and the
                            // descriptors of its column
                            Assert.assertTrue("decoded bytes with computed batches: " + retained, retained < 4L * 2 * frameRows * Long.BYTES);
                        } else {
                            denseBytes = retained;
                            Assert.assertTrue("dense frames released while queued: " + retained, retained >= (long) frameRows * Long.BYTES);
                        }
                        Assert.assertEquals(computed ? 2 : 1, batch.nextRow().getLong(0));
                    }
                    Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t", context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    awaitDriversParked(pool);
                    final long retained = Unsafe.getMemUsedByTag(tag) - before;
                    Assert.assertTrue("dense bytes [unlimited=" + denseBytes + ", bounded=" + retained + ']',
                            retained + frameRows * Long.BYTES < denseBytes);
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testGenerateSeriesCancellation() throws Exception {
        assertMemoryLeak(() -> {
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String series : new String[]{
                        "generate_series(1, 9_000_000_000_000_000_000)",
                        "generate_series(0.0, 1e300, 1.0)",
                        "generate_series(0::timestamp, 9_000_000_000_000_000_000::timestamp, 1)",
                        "generate_series(0::timestamp, 9_000_000_000_000_000_000::timestamp, '1M')"
                }) {
                    try (RecordCursorFactory factory = select("SELECT * FROM " + series)) {
                        long rowCount = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            breaker.cancel();
                            while (cursor.hasNext()) {
                                rowCount++;
                            }
                            Assert.fail("expected cancellation of " + series);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                            Assert.assertEquals(series, 2_047, rowCount);
                        }
                        breaker.reset();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            for (int i = 0; i < 3 * BATCH_ROW_COUNT; i++) {
                                Assert.assertTrue(cursor.hasNext());
                            }
                        }
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testGeoColumnPredicatesAndDistance() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double, cx double, cy double, r double)");
            execute("insert into points values (0,0,0,0,0), (52,-2,51,-1,100), (0,0,1,2,-1), "
                    + "(null,1,2,3,0), (2,1,null,0,null)");
            final double[][] pts = {
                    {0, 0, 0, 0, 0},
                    {52, -2, 51, -1, 100},
                    {0, 0, 1, 2, -1},
                    {Double.NaN, 1, 2, 3, 0},
                    {2, 1, Double.NaN, 0, Double.NaN}
            };
            final double mLon51 = refGeoMetersPerDegLon(51.0);
            final StringBuilder expPts = new StringBuilder();
            for (double[] p : pts) {
                final double lat = p[0], lon = p[1], cx = p[2], cy = p[3], r = p[4];
                final boolean box = refWithinBox(lat, lon, 0, 0, cx, cy);
                final boolean rad = !(r < 0) && refWithinRadius(lat, lon, cx, cy, r * r);
                final double dist1 = Numbers.isNull(lat) || Numbers.isNull(lon) || Numbers.isNull(cx) || Numbers.isNull(cy)
                        ? Double.NaN
                        : refGeoDistance(lat, lon, cx, cy, refGeoMetersPerDegLon((lat + cx) * 0.5));
                final double dist2 = Numbers.isNull(lat) || Numbers.isNull(lon)
                        ? Double.NaN
                        : refGeoDistance(51.0, -1.0, lat, lon, mLon51);
                final boolean gRad1 = !(Numbers.isNull(r) || r < 0 || Numbers.isNull(cx) || Numbers.isNull(cy) || Numbers.isNull(lat) || Numbers.isNull(lon))
                        && refGeoWithinRadius(lat, lon, cx, cy, refGeoMetersPerDegLon(cx), r * r);
                final boolean gRad2 = !(Numbers.isNull(lat) || Numbers.isNull(lon))
                        && refGeoWithinRadius(lat, lon, 51.0, -1.0, mLon51, 100.0 * 100.0);
                expPts.append(box).append('\t')
                        .append(rad).append('\t')
                        .append(fmtDouble(dist1)).append('\t')
                        .append(fmtDouble(dist2)).append('\t')
                        .append(gRad1).append('\t')
                        .append(gRad2).append('\n');
            }
            assertBatchData("select within_box(lat,lon,0,0,cx,cy), within_radius(lat,lon,cx,cy,r), "
                    + "geo_distance_meters(lat,lon,cx,cy), geo_distance_meters(51,-1,lat,lon), "
                    + "geo_within_radius_latlon(lat,lon,cx,cy,r), geo_within_radius_latlon(lat,lon,51,-1,100) from points", expPts.toString(), 6);
            final double mLon0 = refGeoMetersPerDegLon(0.0);
            for (long[] seeds : new long[][]{{1, 2}, {42, 99}}) {
                final Rnd rnd = new Rnd(seeds[0], seeds[1]);
                final StringBuilder expRnd = new StringBuilder();
                for (double[] p : pts) {
                    final double r = p[4];
                    final boolean wr;
                    if (r < 0) {
                        wr = false;
                    } else {
                        final double x = rnd.nextDouble();
                        final double y = rnd.nextDouble();
                        wr = refWithinRadius(x, y, 0.0, 0.0, r * r);
                    }
                    final boolean gr;
                    if (Numbers.isNull(r) || r < 0) {
                        gr = false;
                    } else {
                        final double lat = rnd.nextDouble();
                        final double lon = rnd.nextDouble();
                        gr = refGeoWithinRadius(lat, lon, 0.0, 0.0, mLon0, r * r);
                    }
                    final long rl = rnd.nextLong();
                    expRnd.append(wr).append('\t').append(gr).append('\t').append(fmtLong(rl)).append('\n');
                }
                assertBatchRandom("select within_radius(rnd_double(),rnd_double(),0,0,r), "
                                + "geo_within_radius_latlon(rnd_double(),rnd_double(),0,0,r), rnd_long() from points",
                        seeds[0], seeds[1], expRnd.toString(), 3, rnd.getSeed0(), rnd.getSeed1());
            }
            execute("create table positions (lat double, lon double)");
            execute("insert into positions values (0,0),(91,0)");
            assertBatchRowsBeforeError("select geo_within_radius_latlon(lat,lon,0,0,1) from positions",
                    "true\n", "latitude must be between -90 and 90 [value=91.0]");
        });
    }

    @Test
    public void testHashSplitOpenFailuresReleaseEveryFrameTable() throws Exception {
        // the time frames of a lookup table, which the frame lookup of each driver holds open, and of a window join's
        // slave, which its shared rows hold open
        runParallel(4, (engine, compiler, context) -> {
            hashSplitTables(engine, context);
            final Map<Integer, LongList> wByLo = new HashMap<>();
            for (int x = 1; x <= 700; x++) {
                final int lo = (x / 2) * 7 - 300;
                wByLo.computeIfAbsent(lo, ignored -> new LongList()).add(x * 100L);
            }
            final int[][] uVals = {{50, 100}, {10, 60}, {20, 70}, {30, 80}, {40, 90}};
            final StringBuilder q1 = new StringBuilder("id\tv\tv1\tc\n");
            for (int tid = 1; tid <= 2_000; tid++) {
                final int tk = tid % 6;
                final LongList wcs = wByLo.get(tid);
                if (tk < 5 && wcs != null) {
                    final int tj = tid % 4;
                    final int maxS = Math.min(300, 1 + (2 * (tid - 1)) / 3);
                    final int sx = maxS - (((maxS - tj) % 4) + 4) % 4;
                    final String sv = sx >= 3 ? Integer.toString(sx) : "null";
                    for (int uv : uVals[tk]) {
                        for (int wi = 0; wi < wcs.size(); wi++) {
                            q1.append(tid).append('\t').append(uv).append('\t').append(sv).append('\t').append(wcs.getQuick(wi)).append('\n');
                        }
                    }
                }
            }
            final StringBuilder q2 = new StringBuilder("id\toffset\tid1\n");
            final StringBuilder q3 = new StringBuilder("id\ts\n");
            for (int mi = 1; mi <= 10_000; mi++) {
                final int mk = mi % 5;
                final int mSec = mi - 1;
                for (int offSec : new int[]{-5, 0, 5}) {
                    final int targetSec = mSec + offSec;
                    final String qid;
                    if (targetSec < 0) {
                        qid = "null";
                    } else {
                        final int maxQ = Math.min(3_000, 1 + targetSec / 3);
                        final int q = maxQ - ((maxQ % 5 - mk + 5) % 5);
                        qid = q >= 1 ? Integer.toString(q) : "null";
                    }
                    q2.append(mi).append('\t').append(offSec * 1_000_000L).append('\t').append(qid).append('\n');
                }
                final int loSec = mSec - 1;
                final int hiSec = mSec + 1;
                final int qMin = loSec <= 0 ? 1 : 1 + (loSec + 2) / 3;
                final int qMax = Math.min(3_000, 1 + hiSec / 3);
                long sum = 0;
                boolean hasAny = false;
                boolean hasAtLo = false;
                for (int qi = qMin; qi <= qMax; qi++) {
                    if (qi % 5 == mk) {
                        sum += qi;
                        hasAny = true;
                        if ((qi - 1) * 3 == loSec) {
                            hasAtLo = true;
                        }
                    }
                }
                if (!hasAtLo && loSec > 0) {
                    final int qPrevMax = Math.min(3_000, 1 + (loSec - 1) / 3);
                    final int prev = qPrevMax - ((qPrevMax % 5 - mk + 5) % 5);
                    if (prev >= 1) {
                        sum += prev;
                        hasAny = true;
                    }
                }
                q3.append(mi).append('\t').append(hasAny ? Long.toString(sum) : "null").append('\n');
            }
            hashSplitAssertBatchOpenFailuresReleaseSharedObjects(engine, compiler, context, new String[][]{
                    {"SELECT t.id, u.v, s.v, w.c FROM t JOIN u ON t.k = u.k ASOF JOIN (s WHERE v > 2) s ON (j) JOIN w ON t.id = w.lo", q1.toString(), "unordered"},
                    {"SELECT m.id, h.offset, q.id FROM m HORIZON JOIN q ON (k) LIST (-5s, 0s, 5s) AS h", q2.toString(), "unordered"},
                    {"SELECT m.id, sum(q.id) s FROM m WINDOW JOIN q ON (k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING", q3.toString(), "unordered"}
            });
        });
    }

    @Test
    public void testHashSplitOpenFailuresReleaseEverySetDirectory() throws Exception {
        // the partitions of a set operation's directory, which the lane of each driver holds open, in the drivers of
        // its branches' scans or behind a fan-out over function scans
        runParallel(4, (engine, compiler, context) -> {
            hashSplitTables(engine, context);
            final String left = "SELECT x % 37 % 5 g, x % 37 k FROM long_sequence(20_000)";
            final String right = "SELECT x % 13 % 5 g, x % 13 k FROM long_sequence(10_000)";
            final long[] unionN = new long[5];
            final long[] unionS = new long[5];
            for (int k = 0; k < 37; k++) {
                unionN[k % 5]++;
                unionS[k % 5] += k;
            }
            final long[] interN = new long[5];
            final long[] interS = new long[5];
            for (int k = 0; k < 13; k++) {
                interN[k % 5]++;
                interS[k % 5] += k;
            }
            final StringBuilder expUnion = new StringBuilder("g\tn\ts\n");
            final StringBuilder expInter = new StringBuilder("g\tn\ts\n");
            for (int g = 0; g < 5; g++) {
                expUnion.append(g).append('\t').append(unionN[g]).append('\t').append(unionS[g]).append('\n');
                expInter.append(g).append('\t').append(interN[g]).append('\t').append(interS[g]).append('\n');
            }
            hashSplitAssertBatchOpenFailuresReleaseSharedObjects(engine, compiler, context, new String[][]{
                    {"SELECT g, count() n, sum(k) s FROM (" + left + " UNION " + right + ") GROUP BY g ORDER BY g", expUnion.toString(), "ordered"},
                    {"SELECT g, count() n, sum(k) s FROM (" + left + " INTERSECT " + right + ") GROUP BY g ORDER BY g", expInter.toString(), "ordered"},
                    {"SELECT k, count() n FROM (SELECT k FROM t EXCEPT SELECT k FROM u) GROUP BY k ORDER BY k", "k\tn\n5\t1\n", "ordered"}
            });
        });
    }

    @Test
    public void testIPv4MathColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ips (a ipv4, b ipv4, n int)");
            execute("insert into ips values ('255.255.255.255','0.0.0.1',1), ('192.0.0.1','128.0.0.2',-1), "
                    + "('0.0.0.1','0.0.0.1',0), (null,'0.0.0.2',5), ('0.0.0.2',null,null)");
            final int[] as = {
                    Numbers.parseIPv4("255.255.255.255"),
                    Numbers.parseIPv4("192.0.0.1"),
                    Numbers.parseIPv4("0.0.0.1"),
                    Numbers.IPv4_NULL,
                    Numbers.parseIPv4("0.0.0.2")
            };
            final int[] bs = {
                    Numbers.parseIPv4("0.0.0.1"),
                    Numbers.parseIPv4("128.0.0.2"),
                    Numbers.parseIPv4("0.0.0.1"),
                    Numbers.parseIPv4("0.0.0.2"),
                    Numbers.IPv4_NULL
            };
            final int[] ns = {1, -1, 0, 5, Numbers.INT_NULL};
            final StringBuilder expAll = new StringBuilder();
            final StringBuilder expNonZero = new StringBuilder();
            for (int i = 0; i < as.length; i++) {
                final int a = as[i];
                final int b = bs[i];
                final int n = ns[i];
                final int and = a != Numbers.IPv4_NULL && b != Numbers.IPv4_NULL ? a & b : Numbers.IPv4_NULL;
                final int or = a != Numbers.IPv4_NULL && b != Numbers.IPv4_NULL ? a | b : Numbers.IPv4_NULL;
                final int notA = a != Numbers.IPv4_NULL ? ~a : Numbers.IPv4_NULL;
                final long aMinusB = a != Numbers.IPv4_NULL && b != Numbers.IPv4_NULL
                        ? Numbers.ipv4ToLong(a) - Numbers.ipv4ToLong(b)
                        : Numbers.LONG_NULL;
                final long la = Numbers.ipv4ToLong(a);
                final long lnUnsigned = Numbers.ipv4ToLong(n);
                final int aMinusN = lnUnsigned >= la || a == Numbers.IPv4_NULL || n == Numbers.INT_NULL
                        ? Numbers.IPv4_NULL
                        : (int) (la - lnUnsigned);
                final long aPlusNSum = la + n;
                final int aPlusN = (aPlusNSum >> 32) != 0 || a == Numbers.IPv4_NULL || n == Numbers.INT_NULL
                        ? Numbers.IPv4_NULL
                        : (int) aPlusNSum;
                final long nPlusASum = Numbers.ipv4ToLong(n + a);
                final int nPlusA = (nPlusASum >> 32) != 0 || n == Numbers.INT_NULL || a == Numbers.IPv4_NULL
                        ? Numbers.IPv4_NULL
                        : (int) nPlusASum;
                final String row = fmtIPv4(and) + '\t' + fmtIPv4(or) + '\t' + fmtIPv4(notA) + '\t'
                        + fmtLong(aMinusB) + '\t' + fmtIPv4(aMinusN) + '\t' + fmtIPv4(aPlusN) + '\t' + fmtIPv4(nPlusA) + '\n';
                expAll.append(row);
                if (n != 0) {
                    expNonZero.append(row);
                }
            }
            final String select = "select a&b, a|b, ~a, a-b, a-n, a+n, n+a from ips";
            assertBatchData(select, expAll.toString(), 7);
            assertBatchData(select + " where n != 0", expNonZero.toString(), 7);
        });
    }

    @Test
    public void testIndexEstimateBoundsBitmapBlockSeeks() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL INDEX CAPACITY 8, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t SELECT timestamp_sequence(0, 1), CASE WHEN x % 4 = 0 THEN 'A' ELSE 'B' END, x FROM long_sequence(100_000)");
            final String sql = "SELECT v FROM t WHERE k = 'A' AND ts >= 40_000L::timestamp AND ts < 60_000L::timestamp";
            final StringSink expected = new StringSink();
            expected.put("v\n");
            for (long x = 40_004; x <= 60_000; x += 4) {
                expected.put(x).put('\n');
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Frame Scan");
                TestUtils.assertContains(plan, "index count unavailable within the sample budget");
                try (RecordCursorFactory factory = select(sql)) {
                    assertFactory(expected, factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIndexFetchMixedNativeAndParquet() throws Exception {
        // a mixed native and Parquet table exercises ScanRows.Fetch.isMapped on batches lying strictly in mapped native
        // frames (fast readPages path, zero fetch decodes), batches spanning native and Parquet frames, and native
        // batches after an unmapped Parquet frame
        keepWideFileValues();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT
                            CASE
                                WHEN x <= 2_500 THEN CASE WHEN x <= 2_000 THEN 0 ELSE 1 END
                                WHEN x <= 5_000 THEN CASE WHEN x <= 3_000 THEN 0 WHEN x <= 4_500 THEN 1 ELSE 3 END
                                WHEN x <= 7_500 THEN CASE WHEN x <= 6_000 THEN 1 ELSE 3 END
                                WHEN x <= 10_000 THEN 2
                                ELSE 3
                            END::INT k,
                            x,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE rpad('v_' || x, 600, 'p') END::VARCHAR v,
                            CASE WHEN x % 5 = 0 THEN NULL ELSE x * 1.5 END d,
                            timestamp_sequence('2024-01-01', 34_560_000) ts
                        FROM long_sequence(13_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // 6 daily partitions: Day 0 native, Day 1 native, Day 2 Parquet, Day 3 native, Day 4 Parquet, Day 5 active native
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-03', '2024-01-05'");
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final StringBuilder[] byK = {new StringBuilder(), new StringBuilder(), new StringBuilder(), new StringBuilder()};
            final StringSink tsSink = new StringSink();
            for (int x = 1; x <= 13_000; x++) {
                final int k;
                if (x <= 2_500) {
                    k = x <= 2_000 ? 0 : 1;
                } else if (x <= 5_000) {
                    k = x <= 3_000 ? 0 : x <= 4_500 ? 1 : 3;
                } else if (x <= 7_500) {
                    k = x <= 6_000 ? 1 : 3;
                } else if (x <= 10_000) {
                    k = 2;
                } else {
                    k = 3;
                }
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, baseTs + (x - 1L) * 34_560_000L);
                final String v = x % 7 == 0 ? "" : padCodePoints("v_" + x, 600, "p", false);
                final String d = x % 5 == 0 ? "null" : fmtDouble(x * 1.5);
                byK[k].append(k).append('\t').append(tsSink).append('\t').append(x).append('\t').append(v).append('\t').append(d).append('\n');
            }
            // k = 0 lies strictly in mapped frames (Day 0 & Day 1) -> zero Parquet fetch decodes
            final String nativeOnly = "SELECT k, ts, x, v, d FROM t WHERE k = 0 ORDER BY k, ts";
            assertBatch(nativeOnly, "k\tts\tx\tv\td\n" + byK[0], null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(nativeOnly)) {
                final PlanAnalysis evidence;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        Assert.assertNotNull(cursor.getRecord());
                    }
                    evidence = metrics.metrics();
                }
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FETCH_DECODES));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // k = 0 (mapped Day 0..1), k = 1 (spans Day 0..1 + Parquet Day 2), k = 2 (mapped Day 3 past unmapped Day 2),
            // and k = 3 (spans mapped Day 1 + Parquet Day 2 + Parquet Day 4 + native Day 5)
            final String mixed = "SELECT k, ts, x, v, d FROM t ORDER BY k, ts";
            assertBatch(mixed, "k\tts\tx\tv\td\n" + byK[0] + byK[1] + byK[2] + byK[3], null);
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(mixed)) {
                final PlanAnalysis evidence;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        Assert.assertNotNull(cursor.getRecord());
                    }
                    evidence = metrics.metrics();
                }
                Assert.assertTrue(evidence.getMetric(PlanAnalysis.Metric.FETCH_DECODES) >= 2);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testIndexScanCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 50_000);
            final StringSink expBt = new StringSink();
            expBt.put("ts\tsym\tv\tw\n");
            final StringSink expPt = new StringSink();
            expPt.put("ts\tsym\tv\tw\n");
            final Set<String> distinctPtSym = new HashSet<>();
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory f = select("SELECT ts, sym, v, w FROM bt");
                     RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    final Record r = c.getRecord();
                    final StringSink line = new StringSink();
                    while (c.hasNext()) {
                        final CharSequence sym = r.getSymA(1);
                        final long v = r.getLong(2);
                        if (sym != null && (Chars.equals(sym, "AA") || Chars.equals(sym, "C")) && (v % 2 == 0)) {
                            line.clear();
                            CursorPrinter.println(r, f.getMetadata(), line);
                            expBt.put(line);
                        }
                    }
                }
                try (RecordCursorFactory f = select("SELECT ts, sym, v, w FROM pt");
                     RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    final Record r = c.getRecord();
                    final StringSink line = new StringSink();
                    while (c.hasNext()) {
                        final CharSequence sym = r.getSymA(1);
                        distinctPtSym.add(sym != null ? sym.toString() : null);
                        if (sym == null || !Chars.equals(sym, "AB")) {
                            line.clear();
                            CursorPrinter.println(r, f.getMetadata(), line);
                            expPt.put(line);
                        }
                    }
                }
            });
            final StringSink expDistinct = new StringSink();
            expDistinct.put("sym\n");
            for (String sym : distinctPtSym) {
                expDistinct.put(sym != null ? sym : "").put('\n');
            }
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            try {
                final String[] sqls = {
                        "SELECT * FROM bt WHERE sym IN ('AA', 'C') AND v % 2 = 0",
                        "SELECT * FROM pt WHERE sym != 'AB'",
                        "SELECT DISTINCT sym FROM pt"
                };
                final StringSink[] expecteds = {expBt, expPt, expDistinct};
                for (int q = 0; q < sqls.length; q++) {
                    final String sql = sqls[q];
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            breaker.cancel();
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected cancellation");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        breaker.reset();
                        if (q == 2) {
                            TestUtils.assertEquals(sortedRows(expecteds[q]), printSorted(factory, false));
                        } else {
                            assertFactory(expecteds[q], factory);
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testIndexScanCompileFailuresReleaseEverything() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, sym SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01', 1, 'A'), ('2024-01-02', 2, 'B')");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertException("SELECT a FROM t WHERE sym ~ '['", 29, "Unclosed character class");
            assertException("SELECT a FROM t WHERE sym !~ '['", 30, "Unclosed character class");
        });
    }

    @Test
    public void testIndexScanExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE keys (k SYMBOL)");
            assertExplain("SELECT * FROM t WHERE sym = 'A'", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym = 'A'
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym IN ('A', 'B') AND v > 0 AND ts IN '2024-01-02'", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym IN ('A', 'B')
                          intervals: ts in [2024-01-02, 2024-01-03)
                          filter: v > 0
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym != 'A'", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym != 'A'
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym NOT IN ('A', NULL)", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym NOT IN ('A', null)
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym IN (SELECT k FROM keys)", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Index Scan     | t     |       1 |
                    |  1 | └─Subquery #1  |       |       1 |
                    |  2 |   └─Table Scan | keys  |       1 |
                    -----------------------------------------
                    
                      0 - keys: sym IN (subquery #1)
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym LIKE 'A%'", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym LIKE 'A%'
                          filter: sym LIKE 'A%'
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym = 'A' ORDER BY ts DESC", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym = 'A'
                          order: ts desc
                    
                    Note
                      - output ordered by ts desc
                    """);
            assertExplain("SELECT * FROM t WHERE sym IN ('A', 'B') AND ts IN '2024-01-02' ORDER BY sym, ts DESC", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym IN ('A', 'B')
                          intervals: ts in [2024-01-02, 2024-01-03)
                          order: sym, ts desc
                    """);
            assertExplain("SELECT * FROM t WHERE ts IN '2024-01-02' ORDER BY sym DESC, ts", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - intervals: ts in [2024-01-02, 2024-01-03)
                          order: sym desc, ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym = 'A' AND ts > now()", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym = 'A'
                          intervals: ts > now()
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym = 'A' AND ts IN ('2024-01-02', '2024-01-04')", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym = 'A'
                          intervals: ts in 2024-01-02T00:00:00Z, 2024-01-04T00:00:00Z
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT DISTINCT sym FROM p WHERE ts IN '2024-01-02'", """
                    ----------------------------------------------
                    | Id | Operation           | Table | Workers |
                    ----------------------------------------------
                    |* 0 | Distinct Index Scan | p     |       1 |
                    ----------------------------------------------
                    
                      0 - keys: [sym]
                          intervals: ts in [2024-01-02, 2024-01-03)
                    """);
            execute("CREATE TABLE bounds (lo TIMESTAMP)");
            assertExplain("SELECT DISTINCT sym FROM p WHERE ts >= (SELECT lo FROM bounds)", """
                    -----------------------------------------------
                    | Id | Operation           | Table  | Workers |
                    -----------------------------------------------
                    |* 0 | Distinct Index Scan | p      |       1 |
                    |  1 | └─Subquery #1       |        |       1 |
                    |  2 |   └─Table Scan      | bounds |       1 |
                    -----------------------------------------------
                    
                      0 - keys: [sym]
                          intervals: ts >= (subquery #1)
                    """);
        });
    }

    @Test
    public void testIndexScanFallsBackToFrameScan() throws Exception {
        assertMemoryLeak(() -> {
            final boolean[] isIndexUnreadable = {true};
            ff = new RefusedOpens() {
                @Override
                boolean isRefused(LPSZ name) {
                    // a read through the index opens the index of a partition past the frames the estimate probes
                    return isIndexUnreadable[0] && Utf8s.containsAscii(name, "2024-01-12") && Utf8s.containsAscii(name, "sym.k");
                }
            };
            execute("""
                    CREATE TABLE f AS (
                        SELECT timestamp_sequence('2024-01-01', 600_000_000) ts, CASE WHEN x % 10 = 0 THEN 'S' || (x / 10 % 300) ELSE 'Q' END::SYMBOL sym, x v
                        FROM long_sequence(3_000)
                    ), INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            // the keys select most rows, or are more than the estimate counts, and the frames are filtered instead
            for (String keys : new String[]{"sym = 'Q'", "sym IN ('Q', 'S10')", "sym NOT LIKE 'S1%'", "sym LIKE 'S1%'", "sym LIKE 'S%'"}) {
                final StringSink expected = new StringSink();
                expected.put("ts\tsym\tv\n");
                for (int x = 1; x <= 3_000; x++) {
                    final String sym = x % 10 == 0 ? "S" + (x / 10 % 300) : "Q";
                    final boolean matches = switch (keys) {
                        case "sym = 'Q'" -> sym.equals("Q");
                        case "sym IN ('Q', 'S10')" -> sym.equals("Q") || sym.equals("S10");
                        case "sym NOT LIKE 'S1%'" -> !sym.startsWith("S1");
                        case "sym LIKE 'S1%'" -> sym.startsWith("S1");
                        case "sym LIKE 'S%'" -> sym.startsWith("S");
                        default -> throw new AssertionError(keys);
                    };
                    if (matches) {
                        MicrosTimestampDriver.INSTANCE.append(expected, baseTs + (x - 1L) * 600_000_000L);
                        expected.put('\t').put(sym).put('\t').put(x).put('\n');
                    }
                }
                engine.releaseAllReaders();
                assertBatch("SELECT * FROM f WHERE " + keys, expected.toString(), "ts");
            }
            // few rows, or the keys of a sub-query: the index is read
            for (String keys : new String[]{"sym = 'S10'", "sym IN ('S10', 'S20')", "sym LIKE 'S10%'", "sym IN (SELECT 'Q'::VARCHAR FROM long_sequence(1))"}) {
                final StringSink expected = new StringSink();
                expected.put("ts\tsym\tv\n");
                for (int x = 1; x <= 3_000; x++) {
                    final String sym = x % 10 == 0 ? "S" + (x / 10 % 300) : "Q";
                    final boolean matches = switch (keys) {
                        case "sym = 'S10'" -> sym.equals("S10");
                        case "sym IN ('S10', 'S20')" -> sym.equals("S10") || sym.equals("S20");
                        case "sym LIKE 'S10%'" -> sym.startsWith("S10");
                        default -> sym.equals("Q");
                    };
                    if (matches) {
                        MicrosTimestampDriver.INSTANCE.append(expected, baseTs + (x - 1L) * 600_000_000L);
                        expected.put('\t').put(sym).put('\t').put(x).put('\n');
                    }
                }
                engine.releaseAllReaders();
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT * FROM f WHERE " + keys)) {
                    assertFactoryFails(factory, "could not open");
                    isIndexUnreadable[0] = false;
                    assertFactory(expected, factory);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    isIndexUnreadable[0] = true;
                }
            }
        });
    }

    @Test
    public void testIndexScanFiltersFramesByKeysOfAnyNumber() throws Exception {
        // the keys have most of the rows, so the scan reads the symbols of all rows in place of the index: it compares them
        // with up to 16 keys, and looks for more in the bits of the keys
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT CASE WHEN x % 101 = 0 THEN NULL WHEN x % 97 = 0 THEN 'rare' || x % 5 ELSE 's' || x % 40 END::SYMBOL s, x,"
                    + " timestamp_sequence('2024-01-01', 17_280_000) ts FROM long_sequence(20_003)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");
            // symbols that the first partitions do not know
            execute("INSERT INTO t SELECT 'new' || x % 3, x, timestamp_sequence('2024-01-05T12', 17_280_000) FROM long_sequence(3_000)");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'");
            final int totalRows = 23_003;
            final String[] allS = new String[totalRows];
            final long[] allX = new long[totalRows];
            final long[] allTs = new long[totalRows];
            final long ts1 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final long ts2 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-05T12");
            for (int x = 1; x <= 20_003; x++) {
                allS[x - 1] = x % 101 == 0 ? null : x % 97 == 0 ? "rare" + (x % 5) : "s" + (x % 40);
                allX[x - 1] = x;
                allTs[x - 1] = ts1 + (x - 1L) * 17_280_000L;
            }
            for (int x = 1; x <= 3_000; x++) {
                allS[20_003 + x - 1] = "new" + (x % 3);
                allX[20_003 + x - 1] = x;
                allTs[20_003 + x - 1] = ts2 + (x - 1L) * 17_280_000L;
            }
            for (int count : new int[]{12, 15, 16, 17, 31, 40}) {
                for (String others : new String[]{"", ", NULL, 'new1'"}) {
                    final StringSink keys = new StringSink();
                    final Set<String> allowed = new HashSet<>();
                    for (int i = 40 - count; i < 40; i++) {
                        keys.put(i > 40 - count ? ", 's" : "'s").put(i).put('\'');
                        allowed.add("s" + i);
                    }
                    final boolean allowNull = !others.isEmpty();
                    if (allowNull) {
                        allowed.add("new1");
                    }
                    final StringSink expAsc = new StringSink();
                    final StringSink expDesc = new StringSink();
                    expAsc.put("s\tx\tts\n");
                    expDesc.put("s\tx\tts\n");
                    long matchCount = 0;
                    long matchSum = 0;
                    final IntList matched = new IntList();
                    for (int r = 0; r < totalRows; r++) {
                        final String s = allS[r];
                        if (s == null ? allowNull : allowed.contains(s)) {
                            matched.add(r);
                            matchCount++;
                            matchSum += allX[r];
                            if (s != null) {
                                expAsc.put(s);
                            }
                            expAsc.put('\t').put(allX[r]).put('\t');
                            MicrosTimestampDriver.INSTANCE.append(expAsc, allTs[r]);
                            expAsc.put('\n');
                        }
                    }
                    for (int i = matched.size() - 1; i >= 0; i--) {
                        final int r = matched.getQuick(i);
                        if (allS[r] != null) {
                            expDesc.put(allS[r]);
                        }
                        expDesc.put('\t').put(allX[r]).put('\t');
                        MicrosTimestampDriver.INSTANCE.append(expDesc, allTs[r]);
                        expDesc.put('\n');
                    }
                    final StringSink expAgg = new StringSink();
                    expAgg.put("c\tx\n").put(matchCount).put('\t').put(matchCount == 0 ? "null" : Long.toString(matchSum)).put('\n');

                    final String where = " FROM t WHERE s IN (" + keys + others + ")";
                    final String[] sqls = {
                            "SELECT s, x, ts" + where,
                            "SELECT s, x, ts" + where + " ORDER BY ts DESC",
                            "SELECT count(*) c, sum(x) x" + where
                    };
                    final StringSink[] expecteds = {expAsc, expDesc, expAgg};
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        for (int q = 0; q < sqls.length; q++) {
                            try (RecordCursorFactory factory = select(sqls[q])) {
                                assertIndexUsage(false, sqls[q], expecteds[q], factory);
                            }
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testIndexScanFindsKeysOfAnyNumber() throws Exception {
        // the set of the keys has a bit for each of them behind that of NULL, in words of 64
        assertMemoryLeak(() -> {
            for (int count : new int[]{1, 62, 63, 64, 65, 127, 128}) {
                execute("CREATE TABLE w AS (SELECT x, ('s' || x)::SYMBOL sym, x::TIMESTAMP ts FROM long_sequence(" + count + ")), INDEX(sym)"
                        + " TIMESTAMP(ts) PARTITION BY DAY");
                for (boolean hasNull : new boolean[]{false, true}) {
                    if (hasNull) {
                        execute("INSERT INTO w VALUES (0, NULL, 1_000_000)");
                    }
                    for (int excluded : new int[]{1, count, count + 1}) {
                        final StringSink expected = new StringSink();
                        expected.put("x\n");
                        for (int x = 1; x <= count; x++) {
                            if (x != excluded) {
                                expected.put(x).put('\n');
                            }
                        }
                        expected.put(hasNull ? "0\n" : "");
                        assertBatch("SELECT x FROM w WHERE sym != 's" + excluded + "'", expected.toString(), null);
                        if (excluded > count) {
                            // each key has one row, which is its latest
                            assertBatch("SELECT x FROM (SELECT * FROM w LATEST ON ts PARTITION BY sym)", expected.toString(), null);
                        }
                    }
                }
                execute("DROP TABLE w");
            }
        });
    }

    @Test
    public void testIndexScanMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 5_000);
            final Map<String, IndexTableSnapshot> snapshots = new HashMap<>();
            withQueryEngine(QueryEngine.BATCH, () -> {
                for (String table : INDEX_TABLES) {
                    try (RecordCursorFactory factory = select("SELECT ts, sym, v, w FROM " + table)) {
                        snapshots.put(table, snapshotIndexTable(factory, sqlExecutionContext, table.endsWith("t")));
                    }
                }
            });
            bindVariableService.clear();
            bindVariableService.setStr(0, "Z");
            for (String table : INDEX_TABLES) {
                final IndexTableSnapshot data = snapshots.get(table);
                final ObjList<String> queries = indexQueries(table);
                for (int i = 0, n = queries.size(); i < n; i++) {
                    final String sql = queries.getQuick(i);
                    assertBatch(sql, evalIndexQuery(data, i, "Z"), indexQueryTimestamp(i), indexQueryIsDesc(i));
                }
            }
            for (String table : INDEX_TABLES) {
                final IndexTableSnapshot data = snapshots.get(table);
                final String header = data.starHeader();
                assertBatch(
                        "SELECT ts, first(v), last(v) FROM " + table + " WHERE sym = 'AB' SAMPLE BY 1d",
                        evalIndexSampleByDay(data, "AB"),
                        "ts"
                );
                final String inKeysExpected = evalIndexQuery(data, 5 * 13, "Z");
                assertBatch("SELECT * FROM " + table + " WHERE sym IN (SELECT k::STRING FROM keys)", inKeysExpected, "ts");
                assertBatch("SELECT * FROM " + table + " WHERE sym IN (SELECT k::VARCHAR FROM keys)", inKeysExpected, "ts");
                assertBatch("SELECT * FROM " + table + " WHERE sym = 'AB' LIMIT 0", header, "ts");
                assertBatch("SELECT * FROM " + table + " WHERE sym = 'AB' ORDER BY ts DESC LIMIT 0", header, "ts", true);
                assertBatch("SELECT * FROM " + table + " WHERE sym IN ('Z1', 'Z2') AND ts IN '2024-01-04' ORDER BY sym, ts", header, null);
            }
            final long d04 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-04");
            final long d06_12 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-06T12");
            final long d03_21 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-03T21");
            // the posting index lists its keys in symbol key order, NULL last
            assertBatch("SELECT DISTINCT sym FROM pt", distinctSymsInKeyOrder(snapshots.get("pt"), Long.MIN_VALUE, Long.MAX_VALUE), null);
            assertBatch("SELECT DISTINCT sym FROM pt WHERE ts >= '2024-01-04' AND ts < '2024-01-06T12'",
                    distinctSymsInKeyOrder(snapshots.get("pt"), d04, d06_12), null);
            assertBatch("SELECT DISTINCT sym FROM pc WHERE ts > '2024-01-03T21'",
                    distinctSymsInKeyOrder(snapshots.get("pc"), d03_21 + 1, Long.MAX_VALUE), null);
            assertBatch("SELECT DISTINCT sym FROM pt WHERE ts >= (SELECT '2024-01-04'::TIMESTAMP FROM long_sequence(1))",
                    distinctSymsInKeyOrder(snapshots.get("pt"), d04, Long.MAX_VALUE), null);
            assertBatchUnordered("SELECT DISTINCT sym FROM bt", distinctSymsInKeyOrder(snapshots.get("bt"), Long.MIN_VALUE, Long.MAX_VALUE));
        });
    }

    @Test
    public void testIndexScanNullKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nk AS (SELECT NULL::SYMBOL k FROM long_sequence(1))");
            for (String index : new String[]{"INDEX", "INDEX TYPE POSTING"}) {
                execute("CREATE TABLE n (ts TIMESTAMP, sym SYMBOL " + index + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                assertBatch("SELECT v FROM n WHERE sym = 'A'", "v\n", null);
                assertBatch("SELECT DISTINCT sym FROM n", "sym\n", null);
                execute("INSERT INTO n VALUES ('2024-01-01', 'A', 1), ('2024-01-01T01', 'B', 2), ('2024-01-02', 'A', 3)");
                // the column holds no NULL, so excluding values reads no NULL key
                assertBatch("SELECT v FROM n WHERE sym != 'A'", "v\n2\n", null);
                assertBatch("SELECT v FROM n WHERE sym != 'Z'", "v\n1\n2\n3\n", null);
                assertBatch("SELECT v FROM n WHERE sym NOT LIKE 'A%'", "v\n2\n", null);
                assertBatch("SELECT v FROM n WHERE sym = NULL", "v\n", null);
                execute("INSERT INTO n VALUES ('2024-01-02T01', NULL, 4)");
                assertBatch("SELECT v FROM n WHERE sym != 'A'", "v\n2\n4\n", null);
                assertBatch("SELECT v FROM n WHERE sym NOT IN ('A', 'B')", "v\n4\n", null);
                assertBatch("SELECT v FROM n WHERE sym NOT LIKE 'A%'", "v\n2\n4\n", null);
                assertBatch("SELECT v FROM n WHERE sym = NULL", "v\n4\n", null);
                assertBatch("SELECT v FROM n WHERE sym IN (SELECT k FROM nk)", "v\n4\n", null);
                assertBatch("SELECT v FROM n WHERE sym != 'A' ORDER BY ts DESC", "v\n4\n2\n", null);
                assertBatch("SELECT v FROM n WHERE sym = NULL ORDER BY ts DESC", "v\n4\n", null);
                execute("DROP TABLE n");
            }
            execute("CREATE TABLE n (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO n VALUES ('2024-01-01', 'A', 1), ('2024-01-01T01', 'B', 2), ('2024-01-02', NULL, 3)");
            // the keys in symbol key order, NULL last
            assertBatch("SELECT DISTINCT sym FROM n", "sym\nA\nB\n\n", null);
        });
    }

    @Test
    public void testIndexScanParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            createIndexTables(engine, context, 60_000);
            final Map<String, IndexTableSnapshot> snapshots = new HashMap<>();
            withQueryEngine(QueryEngine.BATCH, context, () -> {
                for (String table : INDEX_TABLES) {
                    try (RecordCursorFactory factory = compiler.compile("SELECT ts, sym, v, w FROM " + table, context).getRecordCursorFactory()) {
                        snapshots.put(table, snapshotIndexTable(factory, context, table.endsWith("t")));
                    }
                }
            });
            final long d04 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-04");
            final long d06_12 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-06T12");
            context.getBindVariableService().clear();
            context.getBindVariableService().setStr(0, "Z");
            for (int pageFrameMaxRows : new int[]{1_000_000, 1_000}) {
                context.changePageFrameSizes(100, pageFrameMaxRows);
                for (String table : INDEX_TABLES) {
                    final IndexTableSnapshot data = snapshots.get(table);
                    final ObjList<String> queries = indexQueries(table);
                    for (int i = 0, n = queries.size(); i < n; i++) {
                        final String sql = queries.getQuick(i);
                        TestUtils.assertEquals(sql, evalIndexQuery(data, i, "Z"), printBatch(compiler, context, sql));
                    }
                }
                // the drivers hand on the keys they found, NULL apart from the symbols, in any order
                final String[] distinctQueries = {
                        "SELECT DISTINCT sym FROM pt",
                        "SELECT DISTINCT sym FROM pc WHERE ts >= '2024-01-04' AND ts < '2024-01-06T12'"
                };
                final List<List<String>> distinctLists = List.of(
                        distinctSymList(snapshots.get("pt"), Long.MIN_VALUE, Long.MAX_VALUE),
                        distinctSymList(snapshots.get("pc"), d04, d06_12)
                );
                for (int q = 0; q < distinctQueries.length; q++) {
                    final String keys = distinctQueries[q];
                    final List<String> syms = new ArrayList<>(distinctLists.get(q));
                    syms.sort(BatchEngineScanAndParquetTest::compareSymbolAsc);
                    final StringBuilder asc = new StringBuilder("sym\n");
                    for (String s : syms) {
                        asc.append(s == null ? "" : s).append('\n');
                    }
                    final StringBuilder descTop5 = new StringBuilder("sym\n");
                    for (int i = syms.size() - 1, emitted = 0; i >= 0 && emitted < 5; i--, emitted++) {
                        final String s = syms.get(i);
                        descTop5.append(s == null ? "" : s).append('\n');
                    }
                    TestUtils.assertEquals(keys, sortedRows(asc.toString()), sortedRows(printBatch(compiler, context, keys)));
                    TestUtils.assertEquals(keys + " ORDER BY sym", asc.toString(), printBatch(compiler, context, keys + " ORDER BY sym"));
                    TestUtils.assertEquals(keys + " ORDER BY sym DESC LIMIT 5", descTop5.toString(),
                            printBatch(compiler, context, keys + " ORDER BY sym DESC LIMIT 5"));
                }
            }
            context.restoreToDefaultPageFrameSizes();
        });
    }

    @Test
    public void testIndexScanReadsInTheOrderOfTheTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 5_000);
            final Map<String, IndexTableSnapshot> snapshots = new HashMap<>();
            withQueryEngine(QueryEngine.BATCH, () -> {
                for (String table : INDEX_TABLES) {
                    try (RecordCursorFactory factory = select("SELECT ts, sym, v, w FROM " + table)) {
                        snapshots.put(table, snapshotIndexTable(factory, sqlExecutionContext, table.endsWith("t")));
                    }
                }
            });
            final IndexTableSnapshot bt = snapshots.get("bt");
            bindVariableService.clear();
            bindVariableService.setStr(0, "AB");
            final String[] predicates = {
                    "sym = 'AB'", "sym = $1", "sym = NULL", "sym IN ('AA', 'C', $1)", "sym IN ('AA', NULL)",
                    "sym != 'Q'", "sym NOT IN ('Q', NULL)", "sym IN (SELECT k FROM keys)", "sym LIKE 'A%'"
            };
            for (String table : INDEX_TABLES) {
                final IndexTableSnapshot data = snapshots.get(table);
                for (int p = 0; p < predicates.length; p++) {
                    final String keys = predicates[p];
                    final IntList matched = filterIndexTimestampOrderPredicate(data, p);
                    final String rows = "SELECT ts, sym, v FROM " + table + " WHERE " + keys;
                    assertBatchDoesNotSort(rows + " ORDER BY ts", formatIndexRowsTsSymV(data, matched, false, 0, matched.size()), "ts", false);
                    assertBatchDoesNotSort(rows + " ORDER BY ts DESC", formatIndexRowsTsSymV(data, matched, true, 0, matched.size()), "ts", true);
                    assertBatchDoesNotSort(rows + " ORDER BY ts DESC LIMIT 5, 20", formatIndexRowsTsSymV(data, matched, true, 5, 20), "ts", true);
                    assertBatchDoesNotSort(rows + " ORDER BY ts LIMIT -7",
                            formatIndexRowsTsSymV(data, matched, false, Math.max(0, matched.size() - 7), matched.size()), "ts", false);
                    final IntList mod3 = new IntList();
                    for (int i = 0, n = matched.size(); i < n; i++) {
                        final int r = matched.getQuick(i);
                        if (data.v[r] % 3 == 0) {
                            mod3.add(r);
                        }
                    }
                    assertBatchDoesNotSort(rows + " AND v % 3 = 0 ORDER BY ts DESC LIMIT 5",
                            formatIndexRowsTsSymV(data, mod3, true, 0, 5), "ts", true);
                    assertBatchDoesNotSort("SELECT * FROM (" + rows + " ORDER BY ts) m SPLICE JOIN bt s ON (m.sym = s.sym)",
                            evalIndexSpliceJoin(data, matched, bt), null, false);
                }
            }
        });
    }

    @Test
    public void testIndexScanReadsItsSnapshotWhileTheTableGrows() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 5_000);
            // the last partition in frames of 100 rows, whose index the first frame publishes
            sqlExecutionContext.changePageFrameSizes(100, 100);
            final long d09Lo = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-09");
            final long d09Hi = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-10");
            for (String table : new String[]{"bt", "pt"}) {
                // C has no row in the last partition yet
                final String sql = "SELECT * FROM " + table + " WHERE sym IN ('AA', 'C') AND ts IN '2024-01-09'";
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    final String expectedBefore;
                    try (RecordCursorFactory raw = select("SELECT ts, sym, v, w FROM " + table)) {
                        expectedBefore = filterSnapshotAaCDay(snapshotIndexTable(raw, sqlExecutionContext, true), d09Lo, d09Hi);
                    }
                    try (RecordCursorFactory factory = select(sql)) {
                        final StringSink actual = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            // rows of both keys past the rows the cursor reads, C's in index blocks past the published index
                            execute("INSERT INTO " + table + " SELECT timestamp_sequence('2024-01-09T20', 1_000_000) ts, "
                                    + "rnd_symbol('AA', 'C') sym, x v, x::INT w FROM long_sequence(1_000)");
                            CursorPrinter.println(factory.getMetadata(), actual);
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                            while (cursor.hasNext()) {
                                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                            }
                        }
                        TestUtils.assertEquals(expectedBefore, actual);
                        final String expectedAfter;
                        try (RecordCursorFactory raw = select("SELECT ts, sym, v, w FROM " + table)) {
                            expectedAfter = filterSnapshotAaCDay(snapshotIndexTable(raw, sqlExecutionContext, true), d09Lo, d09Hi);
                        }
                        assertFactory(expectedAfter, factory);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testIndexScanRejectsAStalePlanOfExcludedKeysInKeyOrder() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_SYMBOL_NOT_EQUALS_COUNT, 3);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, sym SYMBOL INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES ('2024-01-01', 'A', 1), ('2024-01-01T01', 'B', 2)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory keyOrder = select("SELECT * FROM x WHERE sym != 'A' AND ts IN '2024-01-01' ORDER BY sym DESC, ts");
                    RecordCursorFactory tableOrder = select("SELECT * FROM x WHERE sym != 'A'")
            ) {
                assertFactory("ts\tsym\tv\n2024-01-01T01:00:00.000000Z\tB\t2\n", keyOrder);
                execute("INSERT INTO x VALUES ('2024-01-01T02', 'C', 3), ('2024-01-01T03', 'D', 4)");
                // past the limit the planner plans a sort, so the read in key order is out of date
                try (RecordCursor ignored = keyOrder.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected a stale plan");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "x");
                }
                assertFactory("""
                        ts\tsym\tv
                        2024-01-01T01:00:00.000000Z\tB\t2
                        2024-01-01T02:00:00.000000Z\tC\t3
                        2024-01-01T03:00:00.000000Z\tD\t4
                        """, tableOrder);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIndexScanReversedOpenTailManyPartitions() throws Exception {
        // Exercises IndexScan.findCountedFrame binary search in descending order (openTail) over 24 partitions
        // for both posting and bitmap indexes, ensuring zero duplicate match counts and exact results.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tp_rev (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 4096 INDEX TYPE POSTING INCLUDE (id, ts),
                        id INT
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO tp_rev
                    SELECT
                        ('2024-01-01'::TIMESTAMP + x * 86_400_000L)::TIMESTAMP,
                        CASE WHEN x % 700 = 0 THEN 'hit1' WHEN x % 700 = 1 THEN 'hit2' ELSE 's' || (x % 97) END,
                        x::INT
                    FROM long_sequence(24_000)""");
            execute("""
                    CREATE TABLE tb_rev (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 4096 INDEX,
                        id INT
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO tb_rev SELECT ts, sym, id FROM tp_rev");

            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final IntList hits = new IntList();
            for (int x = 1; x <= 24_000; x++) {
                if (x % 700 == 0 || x % 700 == 1) {
                    hits.add(x);
                }
            }
            final StringSink expDescAll = new StringSink();
            final StringSink expDescTop5 = new StringSink();
            final StringSink expAscLast5 = new StringSink();
            final StringSink expDescLast5 = new StringSink();
            expDescAll.put("ts\tid\n");
            expDescTop5.put("ts\tid\n");
            expAscLast5.put("ts\tid\n");
            expDescLast5.put("ts\tid\n");
            for (int i = hits.size() - 1; i >= 0; i--) {
                final int x = hits.getQuick(i);
                MicrosTimestampDriver.INSTANCE.append(expDescAll, baseTs + x * 86_400_000L);
                expDescAll.put('\t').put(x).put('\n');
                if (hits.size() - 1 - i < 5) {
                    MicrosTimestampDriver.INSTANCE.append(expDescTop5, baseTs + x * 86_400_000L);
                    expDescTop5.put('\t').put(x).put('\n');
                }
                if (i < 5) {
                    MicrosTimestampDriver.INSTANCE.append(expDescLast5, baseTs + x * 86_400_000L);
                    expDescLast5.put('\t').put(x).put('\n');
                }
            }
            for (int i = hits.size() - 5; i < hits.size(); i++) {
                final int x = hits.getQuick(i);
                MicrosTimestampDriver.INSTANCE.append(expAscLast5, baseTs + x * 86_400_000L);
                expAscLast5.put('\t').put(x).put('\n');
            }

            // 25 partitions (days 2024-01-01..2024-01-25) x 2 keys = 50 single-pass match counts when findCountedFrame
            // hits every cached partition (a miss in findCountedFrame would re-probe openFrame and double to 100).
            final String[] tails = {" ORDER BY ts DESC", " ORDER BY ts DESC LIMIT 5", " LIMIT -5", " ORDER BY ts DESC LIMIT -5"};
            final long[] maxProbesArr = {50, 6, 50, 50};
            final boolean[] isDescArr = {true, true, false, true};
            final String[] expecteds = {expDescAll.toString(), expDescTop5.toString(), expAscLast5.toString(), expDescLast5.toString()};
            for (String table : new String[]{"tp_rev", "tb_rev"}) {
                for (int q = 0; q < tails.length; q++) {
                    final String sql = "SELECT ts, id FROM " + table + " WHERE sym IN ('hit1', 'hit2')" + tails[q];
                    final long maxProbes = maxProbesArr[q];
                    assertBatch(sql, expecteds[q], "ts", isDescArr[q]);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        final PlanAnalysis evidence;
                        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                            }
                            evidence = metrics.metrics();
                        }
                        final long counts = evidence.getMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS);
                        Assert.assertTrue(sql + " expected indexMatchCounts > 0 and <= " + maxProbes + ", got " + counts,
                                counts > 0 && counts <= maxProbes);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testIndexUsageFollowsTheLimitOfThisExecution() throws Exception {
        // the first partition has a common symbol in one row of a hundred, the others in nine rows of ten, so a read that
        // ends in the first one takes the index and any other the frames
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT CASE WHEN x <= 10_000 AND x % 100 = 0 OR x > 10_000 AND x % 10 > 0 THEN 'common' ELSE 'other' END::SYMBOL s, x,"
                    + " timestamp_sequence('2024-01-01', 8_640_000) ts FROM long_sequence(50_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE w (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            bindVariableService.setStr("s", "common");
            bindVariableService.setLong("lo", 0);
            bindVariableService.setLong("n", 1);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int f = 0; f < 2; f++) {
                    final String filter = f == 0 ? "s = :s" : "s = :s AND x % 2 = 0";
                    final IntList matching = new IntList();
                    for (int x = 1; x <= 50_000; x++) {
                        final boolean isCommon = (x <= 10_000 && x % 100 == 0) || (x > 10_000 && x % 10 > 0);
                        if (isCommon && (f == 0 || x % 2 == 0)) {
                            matching.add(x);
                        }
                    }
                    final String sql = "SELECT x, ts FROM t WHERE " + filter + " LIMIT ";
                    try (RecordCursorFactory factory = select(sql + ":lo, :n")) {
                        for (long[] bounds : new long[][]{{0, 5}, {0, 1_000_000}, {0, 2_048}, {0, 2_049}, {10_000, 10_005}, {5, 10}, {-5, 0}, {-5, -2}, {-5_000, 0}}) {
                            bindVariableService.setLong("lo", bounds[0]);
                            bindVariableService.setLong("n", bounds[1]);
                            final String constant = sql + bounds[0] + ", " + bounds[1];
                            final int len = matching.size();
                            final int start = bounds[0] < 0 ? Math.max(0, (int) (len + bounds[0])) : Math.min(len, (int) bounds[0]);
                            final int end = bounds[0] < 0 ? Math.max(start, (int) (len + bounds[1])) : Math.min(len, (int) bounds[1]);
                            final StringSink expected = new StringSink();
                            expected.put("x\tts\n");
                            for (int i = start; i < end; i++) {
                                final int x = matching.getQuick(i);
                                expected.put(x).put('\t');
                                MicrosTimestampDriver.INSTANCE.append(expected, baseTs + (x - 1L) * 8_640_000L);
                                expected.put('\n');
                            }
                            final boolean isIndexed = (bounds[0] >= 0 && bounds[1] <= 2_048)
                                    || (bounds[0] < 0 && bounds[1] <= 0 && -bounds[0] <= 2_048);
                            assertIndexUsage(isIndexed, constant, expected, factory);
                            try (RecordCursorFactory other = select(constant)) {
                                assertIndexUsage(isIndexed, constant, expected, other);
                            }
                        }
                    }
                    // the open of the LIMIT waits for the bound, and the scan does not know it
                    final String waiting = sql + "CASE WHEN wait_wal_table('w') THEN 5 END";
                    final StringSink expected = new StringSink();
                    expected.put("x\tts\n");
                    for (int i = 0; i < 5; i++) {
                        final int x = matching.getQuick(i);
                        expected.put(x).put('\t');
                        MicrosTimestampDriver.INSTANCE.append(expected, baseTs + (x - 1L) * 8_640_000L);
                        expected.put('\n');
                    }
                    try (RecordCursorFactory factory = select(waiting)) {
                        assertIndexUsage(false, waiting, expected, factory);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIndexUsageReportsTheAccessChosenForThisExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (sym symbol index, ts timestamp) timestamp(ts) partition by day");
            execute("insert into t select case when x = 1 then 'rare' else 'common' end, x::timestamp from long_sequence(2048)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String value : new String[]{"rare", "common"}) {
                    try (RecordCursorFactory factory = select("select ts from t where sym = '" + value + "'");
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(value, value.equals("rare"), cursor.isUsingIndex());
                        int rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(value, value.equals("rare") ? 1 : 2047, rows);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testInsertValueKernelsReadCurrentParameters() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (v long, s string, u boolean)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.setLong("n", -2);
            bindVariableService.setStr("s", null);
            bindVariableService.setUuid("u", 0, 0);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    InsertOperation insert = compiler.compile("insert into t values(abs(:n), concat(:n, upper(:s)), "
                            + ":u = '00000000-0000-0000-0000-000000000000'::uuid)", sqlExecutionContext).popInsertOperation()
            ) {
                try (RecordCursorFactory reused = compiler.compile("select x+99 z from long_sequence(2)", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertEquals("z\n100\n101\n", print(reused));
                }
                try (var method = insert.createMethod(sqlExecutionContext)) {
                    method.execute(sqlExecutionContext);
                    bindVariableService.setLong("n", 9);
                    bindVariableService.setStr("s", "two");
                    bindVariableService.setUuid("u", 1, 2);
                    method.execute(sqlExecutionContext);
                    method.commit();
                }
                try (RecordCursorFactory rows = select("select * from t")) {
                    Assert.assertEquals("v\ts\tu\n2\t-2\ttrue\n9\t9TWO\tfalse\n", print(rows));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIntervalColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT CASE WHEN x % 5 = 0 THEN NULL ELSE x::INT END a, (x % 3)::INT k, timestamp_sequence('2024-01-01', 60_000_000) ts,
                            timestamp_sequence('2024-01-01', 60_000)::TIMESTAMP_NS tn
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            final String intervals = "(SELECT CASE WHEN a IS NULL THEN NULL ELSE interval(ts, dateadd('m', k, ts)) END i, interval(tn, tn) n, a, k, ts FROM t)";
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final long baseTn = baseTs * 1_000L;
            final String iv00 = fmtInterval(0, 0, ColumnType.INTERVAL_TIMESTAMP_MICRO);
            final String iv01 = fmtInterval(0, 1, ColumnType.INTERVAL_TIMESTAMP_MICRO);
            final String iv02 = fmtInterval(0, 2, ColumnType.INTERVAL_TIMESTAMP_MICRO);
            final String[] iv0k = {iv00, iv01, iv02};

            final StringSink q1 = new StringSink();

            q1.put("i\tn\ta\tk\tts\n");
            final StringSink q2 = new StringSink();
            q2.put("i\ta\n");
            final StringSink q3 = new StringSink();
            q3.put("c\n");
            final StringSink q4 = new StringSink();
            q4.put("i\n");
            final StringSink q5 = new StringSink();
            q5.put("i\ta\n");
            final StringSink q7 = new StringSink();
            q7.put("i\n");
            final StringSink q8 = new StringSink();
            q8.put("i\n");
            final StringSink q9 = new StringSink();
            q9.put("i\n");
            final Map<Long, Long> hourCounts = new LinkedHashMap<>();
            for (int x = 1; x <= 5_000; x++) {
                final boolean isNull = x % 5 == 0;
                final int k = x % 3;
                final long ts = baseTs + (x - 1L) * 60_000_000L;
                final long tn = baseTn + (x - 1L) * 60_000_000L;
                final String iv = isNull ? "" : fmtInterval(ts, ts + k * 60_000_000L, ColumnType.INTERVAL_TIMESTAMP_MICRO);
                final String nv = fmtInterval(tn, tn, ColumnType.INTERVAL_TIMESTAMP_NANO);
                final String aStr = isNull ? "null" : Integer.toString(x);
                q1.put(iv).put('\t').put(nv).put('\t').put(aStr).put('\t').put(k).put('\t');
                MicrosTimestampDriver.INSTANCE.append(q1, ts);
                q1.put('\n');
                if (k == 1) {
                    q2.put(iv).put('\t').put(aStr).put('\n');
                }
                q3.put(isNull ? iv01 : iv).put('\n');
                if (x >= 4_998) {
                    q4.put(iv).put('\n');
                }
                if (x == 1) {
                    q5.put(iv).put("\t1\n");
                }
                if (!isNull && x < 3) {
                    q7.put(iv).put('\n');
                    q8.put(iv).put('\n');
                }
                if (!isNull && x < 30) {
                    q9.put(iv).put('\n');
                }
                if (!isNull && x > 10) {
                    final long hour = (ts / 3_600_000_000L) * 3_600_000_000L;
                    hourCounts.merge(hour, 1L, Long::sum);
                }
            }
            q7.put(iv01).put('\n');
            q8.put("x\n");
            q9.put(iv01).put('\n').put(iv02).put('\n').put(iv00).put('\n');

            final StringBuilder q10 = new StringBuilder("i\ta\n");
            for (int lx = 1; lx <= 3; lx++) {
                final int lk = lx % 3;
                for (int rx = 1; rx <= 8; rx++) {
                    if (rx % 5 != 0 && rx % 3 == lk) {
                        q10.append(iv0k[lk]).append('\t').append(rx).append('\n');
                    }
                }
            }
            final StringSink q11 = new StringSink();
            q11.put("ts\ti\tc\n");
            final boolean[] seenK = new boolean[3];
            final int[] keyOrder = {1, 2, 0};
            for (int x = 1; x <= 9; x++) {
                final long ts = baseTs + (x - 1L) * 60_000_000L;
                final int dataK = x == 5 ? -1 : x % 3;
                if (dataK >= 0) {
                    seenK[dataK] = true;
                    MicrosTimestampDriver.INSTANCE.append(q11, ts);
                    q11.put('\t').put(iv0k[dataK]).put("\t1\n");
                }
                for (int ko : keyOrder) {
                    if (ko != dataK) {
                        MicrosTimestampDriver.INSTANCE.append(q11, ts);
                        q11.put('\t').put(iv0k[ko]).put('\t').put(seenK[ko] ? "1" : "null").put('\n');
                    }
                }
            }
            final String q12 = "i\tn\tc\n"
                    + iv00 + '\t' + iv00 + "\t1666\n"
                    + iv01 + '\t' + iv01 + "\t1667\n"
                    + iv02 + '\t' + iv02 + "\t1667\n";
            final String q13Data = fmtInterval(100_000L, 200_000L, ColumnType.INTERVAL_TIMESTAMP_MICRO) + "\t2\n\t1\n";
            final StringBuilder q14 = new StringBuilder("i\tc\n");
            for (Map.Entry<Long, Long> entry : hourCounts.entrySet()) {
                q14.append(fmtInterval(entry.getKey(), entry.getKey(), ColumnType.INTERVAL_TIMESTAMP_MICRO))
                        .append('\t').append(entry.getValue()).append('\n');
            }

            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                assertBatch("SELECT * FROM " + intervals, q1.toString(), "ts");
                assertBatch("SELECT i, a FROM " + intervals + " WHERE i <> interval(0, 1) AND k = 1", q2.toString(), null);
                assertBatch("SELECT coalesce(i, interval(0, 1)) c FROM " + intervals, q3.toString(), null);
                assertBatch("SELECT i FROM " + intervals + " LIMIT -3", q4.toString(), null);
                assertBatch("SELECT i, a FROM " + intervals + " WHERE a = 1", q5.toString(), null);
                assertBatch("SELECT i, a FROM " + intervals + " WHERE a < 0", "i\ta\n", null);
                assertBatch("SELECT i FROM " + intervals + " WHERE a < 3 UNION ALL SELECT interval(0, 1) FROM t WHERE a = 2", q7.toString(), null);
                assertBatch("SELECT i FROM " + intervals + " WHERE a < 3 UNION ALL SELECT 'x' FROM t WHERE a = 2", q8.toString(), null);
                assertBatch("SELECT i FROM " + intervals + " WHERE a < 30 UNION SELECT interval(0, k) FROM t WHERE a < 30", q9.toString(), null);
                assertBatch("SELECT l.i, r.a FROM (SELECT interval(0, k) i FROM t WHERE a < 4) l JOIN (SELECT interval(0, k) i, a FROM t WHERE a < 9) r ON l.i = r.i",
                        q10.toString(), null);
                assertBatch("SELECT ts, interval(0, k) i, count() c FROM t WHERE a < 10 SAMPLE BY 1m FILL(PREV)", q11.toString(), "ts");
                assertBatch("SELECT i, n, count() c FROM (SELECT interval(0, k) i, interval(0, k) n FROM t) ORDER BY c", q12, null);
                assertBatchData("SELECT i, count() FROM (SELECT interval(100_000, 200_000) i UNION ALL SELECT interval(100_000, 200_000) i UNION ALL SELECT NULL::INTERVAL i)",
                        q13Data, 2);
                assertBatchUnordered("SELECT i, count() c FROM (SELECT interval(timestamp_floor('h', ts), timestamp_floor('h', ts)) i FROM t WHERE a > 10)",
                        q14.toString());
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testIntervalScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-02T00:00:00.000000Z', 2),
                    ('2024-01-02T23:00:00.000000Z', 3),
                    ('2024-01-03T00:00:00.000000Z', 4)
                    """);
            assertBatch(
                    "SELECT ts, a FROM t WHERE ts IN '2024-01-02'",
                    """
                            ts\ta
                            2024-01-02T00:00:00.000000Z\t2
                            2024-01-02T23:00:00.000000Z\t3
                            """,
                    "ts"
            );
            assertBatch("SELECT a FROM t WHERE ts > '2024-01-02T12:00:00' AND a % 2 = 0", "a\n4\n", null);
            assertBatch("SELECT a FROM t WHERE ts IN '2025'", "a\n", null);
            assertBatch(
                    "SELECT ts, a + 1 AS b FROM t WHERE ts BETWEEN '2024-01-01T12' AND '2024-01-03'",
                    """
                            ts\tb
                            2024-01-02T00:00:00.000000Z\t3
                            2024-01-02T23:00:00.000000Z\t4
                            2024-01-03T00:00:00.000000Z\t5
                            """,
                    "ts"
            );
        });
    }

    @Test
    public void testJitFilterBindsFoldedOperandColumnsInParallel() throws Exception {
        runParallel(4, BatchEngineScanAndParquetTest::assertBatchJitFilterBindsFoldedOperandColumns);
    }

    @Test
    public void testJitFilterBindsFoldedOperandColumnsSerially() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertBatchJitFilterBindsFoldedOperandColumns(engine, compiler, sqlExecutionContext);
            }
        });
    }

    @Test
    public void testKeyOrderedReadFiltersInDrivers() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, CASE WHEN x % 10 = 0 THEN NULL ELSE 'k' || (x % 10) END::SYMBOL s, "
                    + "timestamp_sequence(0, 3_000_000) ts FROM long_sequence(90_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            final StringBuilder exp1 = new StringBuilder("id\ts\n");
            for (int x = 28_801; x <= 57_600; x++) {
                if (x % 10 == 0 && x % 7 == 3) {
                    exp1.append(x).append("\t\n");
                }
            }
            for (int k = 2; k <= 9; k++) {
                for (int x = 28_801; x <= 57_600; x++) {
                    if (x % 10 == k && x % 7 == 3) {
                        exp1.append(x).append("\tk").append(k).append('\n');
                    }
                }
            }
            final StringBuilder exp2 = new StringBuilder("id\ts\n");
            for (int k : new int[]{7, 5, 2}) {
                for (int x = 57_600; x >= 28_801; x--) {
                    if (x % 10 == k && x % 7 == 3) {
                        exp2.append(x).append("\tk").append(k).append('\n');
                    }
                }
            }
            final String[] queries = {
                    // a read of one partition takes the order from the index
                    "SELECT id, s FROM t WHERE ts IN '1970-01-02' AND s != 'k1' AND id % 7 = 3 ORDER BY s",
                    "SELECT id, s FROM t WHERE ts IN '1970-01-02' AND s IN ('k2', 'k7', 'k5') AND id % 7 = 3 ORDER BY s DESC, ts DESC",
            };
            final String[] expecteds = {exp1.toString(), exp2.toString()};
            for (int q = 0; q < queries.length; q++) {
                final String query = queries[q];
                final String expected = expecteds[q];
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(query, context).getRecordCursorFactory()) {
                    final StringSink plan = new StringSink();
                    TestUtils.printSql(compiler, context, "EXPLAIN " + query, plan);
                    TestUtils.assertContains(plan, "Index Scan");
                    TestUtils.assertContains(plan, "filter: id % 7 = 3");
                    assertRunsInDrivers(plan.toString(), 4, "Ordered Gather");
                    TestUtils.assertEquals(expected, printFactoryRows(factory, context));
                    // over a Parquet partition one driver fetches the rows of all keys, so the plan holds for native ones alone
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-02'", context);
                    final var error = Assert.assertThrows(TableReferenceOutOfDateException.class, () -> printFactoryRows(factory, context));
                    TestUtils.assertContains(error.getFlyweightMessage(), "table partition format has changed");
                    TestUtils.assertEquals(expected, printBatch(compiler, context, query));
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO NATIVE LIST '1970-01-02'", context);
                }
            }
        });
    }

    /**
     * A sort over a LIMIT over a read in key order, whose rows one driver fetches where a partition is Parquet. Rows of
     * equal keys come in the order of the table in either format, and the drivers sort the rows of a large LIMIT.
     */
    @Test
    public void testKeyOrderedReadUnderALimitIsSortedAgain() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 10))::SYMBOL s, (x * 7_919) % 90_001 v, x % 37 w, 'text of ' || x n, "
                    + "timestamp_sequence(0, 3_000_000) ts FROM long_sequence(90_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            final String read = "SELECT id, s, v, w, n FROM t WHERE ts IN '1970-01-02' AND s IN ('k2', 'k7')";
            final String[] queries = {
                    "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 100) ORDER BY v",
                    "SELECT * FROM (" + read + " AND id % 7 = 3 ORDER BY s, ts LIMIT 500) ORDER BY v DESC",
                    "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 5_000) ORDER BY v LIMIT 10, 40",
                    "SELECT * FROM (" + read + " ORDER BY s DESC, ts DESC LIMIT 5_000) ORDER BY v LIMIT -10",
                    "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 100) ORDER BY s DESC",
                    "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 5_000) ORDER BY s DESC",
                    "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 5_000) ORDER BY w",
                    "SELECT * FROM (" + read + " AND id % 7 = 3 ORDER BY s DESC, ts LIMIT 5_000) ORDER BY w DESC, s",
                    "SELECT * FROM (" + read + " ORDER BY s DESC, ts DESC LIMIT 5_000) ORDER BY w DESC, s",
            };
            for (String format : new String[]{"NATIVE", "PARQUET"}) {
                final boolean isParquet = format.equals("PARQUET");
                if (isParquet) {
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-02'", context);
                }
                final String[] expecteds = buildKeyOrderedLimitExpected(isParquet);
                for (int q = 0; q < queries.length; q++) {
                    final String query = queries[q];
                    TestUtils.assertContains(printBatch(compiler, context, "EXPLAIN " + query), "Index Scan");
                    TestUtils.assertEquals(format + ": " + query, expecteds[q], printBatch(compiler, context, query));
                }
                assertPlanLine(compiler, context, "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 5_000_000) ORDER BY v", "Sort", 4);
            }
        });
    }

    @Test
    public void testMaterializeFixedColumnsOwnDenseAndMappedValues() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int[] types = {ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.UUID, ColumnType.LONG256};
            final int[] positions = {1, 2, 3, 4, 1, 1, 0, 3, 2};
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            for (int c = 0; c < types.length; c++) {
                metadata.add(new TableColumnMetadata("c" + c, types[c]));
            }
            final BatchCopier copy = new BatchCopier(metadata);
            try (BatchView output = new BatchView(types.length)) {
                output.open(null);
                copy.clear(output);
                final long pages = Unsafe.malloc(5 * 32L * types.length, MemoryTag.NATIVE_DEFAULT);
                try (BatchView input = new BatchView(types.length)) {
                    input.open(null);
                    input.setRowCount(5);
                    for (int c = 0; c < types.length; c++) {
                        final int width = ColumnType.sizeOf(types[c]);
                        final long page = pages + c * 5 * 32L;
                        for (int i = 0; i < 5 * width; i++) {
                            Unsafe.putByte(page + i, (byte) (i + c));
                        }
                        input.getColumn(c).of(ColumnView.LAYOUT_FIXED, page, 5L * width, 0, 0, null);
                    }
                    copy.append(input, 1, 4, output);
                    final DirectIntList indexes = input.getIntList(0);
                    for (int i = 3; i < 7; i++) {
                        indexes.add(positions[i]);
                    }
                    for (int c = 0; c < types.length; c++) {
                        input.getColumn(c).mapIndexed(indexes, 4, 5);
                    }
                    copy.append(input, 0, 4, output);
                    for (int c = 0; c < types.length; c++) {
                        input.getColumn(c).mapIdentity(4, -1);
                    }
                    copy.append(input, 1, 3, output);
                } finally {
                    Unsafe.free(pages, 5 * 32L * types.length, MemoryTag.NATIVE_DEFAULT);
                }
                Assert.assertEquals(positions.length, output.getRowCount());
                for (int c = 0; c < types.length; c++) {
                    final int width = ColumnType.sizeOf(types[c]);
                    final ColumnView column = output.getColumn(c);
                    Assert.assertTrue(column.isIdentity());
                    for (int r = 0; r < positions.length; r++) {
                        for (int b = 0; b < width; b++) {
                            Assert.assertEquals((byte) (positions[r] * width + b + c), Unsafe.getByte(column.getDataAddress() + (long) r * width + b));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testMaterializeSymbolDictionaryRollsBackOnFailure() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
            metadata.add(new TableColumnMetadata("v", ColumnType.VARCHAR));
            final BatchCopier copier = new BatchCopier(metadata);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
            try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                 BatchView source = new BatchView(2)) {
                final ColumnBuffer symbols = source.getBuffer(0, ColumnType.SYMBOL);
                final ColumnBuffer payloads = source.getBuffer(1, ColumnType.VARCHAR);
                for (String payload : new String[]{"small", "x".repeat(2 << 20)}) {
                    symbols.append(SymbolConstant.TRUE, null);
                    payloads.append(new VarcharConstant(payload), null);
                }
                symbols.publish(source.getColumn(0), SymbolConstant.TRUE);
                payloads.publish(source.getColumn(1), null);
                source.setRowCount(2);
                // Reserve two fixed-width keys so the charge below measures dictionary rollback.
                try (BatchView target = new BatchView(2, 2); BatchRecord record = new BatchRecord()) {
                    target.open(tracker);
                    copier.append(source, 0, 1, target);
                    final long capacity = tracker.getUsed();
                    for (int i = 0; i < 8; i++) {
                        symbols.publish(source.getColumn(0), SymbolConstant.fromValue("z".repeat(8192) + i));
                        Assert.assertTrue(Assert.assertThrows(CairoException.class, () -> copier.append(source, 1, 2, target)).isOutOfMemory());
                        Assert.assertEquals(1, target.getRowCount());
                        Assert.assertEquals(capacity, tracker.getUsed());
                        Assert.assertNull(target.getColumn(0).getSymbolTable().valueOf(1));
                    }
                    symbols.publish(source.getColumn(0), SymbolConstant.FALSE);
                    copier.append(source, 0, 1, target);
                    record.of(target);
                    record.setRow(0);
                    TestUtils.assertEquals("true", record.getSymA(0));
                    record.setRow(1);
                    Assert.assertEquals(1, record.getInt(0));
                    TestUtils.assertEquals("false", record.getSymA(0));
                }
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testMembershipColumnSets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE listed (c CHAR, s STRING, v VARCHAR, k SYMBOL INDEX, ip IPv4, id UUID, h LONG256)");
            execute("INSERT INTO listed VALUES ('x','猫','猫','10','255.255.255.255','00000000-0000-0000-0000-000000000001',0x01),"
                    + "('y','','','猫','127.0.0.1','00000000-0000-0000-0000-000000000002',0x02),(null,null,null,null,null,null,null)");
            final String sql = "SELECT c IN ('x','',null),s IN ('猫','x',null), v IN ('猫','x',null),k IN (10, '猫', null),"
                    + "ip IN ('255.255.255.255','10.0.0.1',null),id IN ('00000000-0000-0000-0000-000000000001',null),"
                    + "h IN ('0x01',null) FROM listed";
            assertBatchData(sql, """
                    true\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue
                    false\tfalse\tfalse\ttrue\tfalse\tfalse\tfalse
                    true\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue
                    """, 7);
            bindVariableService.setStr(0, "猫");
            final String boundSql = "SELECT s IN ($1,'y'), v IN ($1,'y'), k IN ($1,'y') FROM listed";
            final String[] keys = {"猫", "", null};
            final String[] boundExpected = {
                    "true\ttrue\tfalse\nfalse\tfalse\ttrue\nfalse\tfalse\tfalse\n",
                    "false\tfalse\tfalse\ntrue\ttrue\tfalse\nfalse\tfalse\tfalse\n",
                    "false\tfalse\tfalse\nfalse\tfalse\tfalse\ntrue\ttrue\ttrue\n"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(boundSql)) {
                final StringSink header = new StringSink();
                CursorPrinter.println(batch.getMetadata(), header);
                for (int i = 0; i < keys.length; i++) {
                    bindVariableService.setStr(0, keys[i]);
                    TestUtils.assertEquals(boundSql + " key=" + keys[i], header.toString() + boundExpected[i], print(batch));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMixedColumnMappingsAndRepeatedRows() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (BatchView input = new BatchView(4); BatchView joined = new BatchView(4); BatchRecord record = new BatchRecord()) {
                final ColumnBuffer price = input.getBuffer(0, ColumnType.LONG);
                final ColumnBuffer payload = input.getBuffer(1, ColumnType.VARCHAR);
                final ColumnBuffer currency = input.getBuffer(3, ColumnType.VARCHAR);
                currency.append(new VarcharConstant("USD"), null);
                currency.publish(input.getColumn(3), null);
                input.getColumn(3).mapConstant();
                for (int i = 0; i < 10; i++) {
                    price.appendLong(100 + i);
                }
                final DirectIntList positions = input.getIntList(0);
                for (int i : new int[]{2, 7, 9}) {
                    positions.add(i);
                    payload.append(new VarcharConstant("row-" + i), null);
                }
                price.publish(input.getColumn(0), null);
                payload.publish(input.getColumn(1), null);
                input.getColumn(0).mapIndexed(positions, 3, 10);
                input.getColumn(2).copyFrom(input.getColumn(0));
                input.getColumn(2).ofAbsent();
                input.setRowCount(3);

                final BatchMapping duplicates = joined.getIntList(0);
                for (int row : new int[]{2, 0, 2, 1}) {
                    duplicates.add(row);
                }
                final LongList mappingKeys = new LongList();
                BatchView.select(input, duplicates, joined, mappingKeys);
                record.of(joined);
                Assert.assertEquals(4, joined.getRowCount());
                Assert.assertTrue(joined.getColumn(2).isIdentity());
                Assert.assertTrue(joined.getColumn(3).isConstant());
                Assert.assertEquals(input.getColumn(3).getAuxAddress(), joined.getColumn(3).getAuxAddress());
                final int[] expected = {9, 2, 9, 7};
                for (int row = 0; row < expected.length; row++) {
                    record.setRow(row);
                    Assert.assertEquals(100 + expected[row], record.getLong(0));
                    TestUtils.assertEquals("row-" + expected[row], record.getVarcharA(1).asAsciiCharSequence());
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(2));
                    TestUtils.assertEquals("USD", record.getVarcharA(3));
                }
                TestUtils.assertContains(Assert.assertThrows(CairoException.class,
                        () -> input.getColumn(1).mapIndexed(positions, 3, 3)).getFlyweightMessage(), "index=7, physicalRows=3");
                TestUtils.assertContains(Assert.assertThrows(CairoException.class,
                        () -> input.getColumn(0).mapIndexed(positions, 4, 10)).getFlyweightMessage(), "rows=4, indexes=3");
                for (int invalid : new int[]{-1, 3}) {
                    duplicates.set(1, invalid);
                    TestUtils.assertContains(Assert.assertThrows(CairoException.class,
                                    () -> BatchView.select(input, duplicates, joined, mappingKeys)).getFlyweightMessage(),
                            "index=" + invalid + ", physicalRows=3");
                }
                duplicates.clear();
                BatchView.select(input, duplicates, joined, mappingKeys);
                Assert.assertEquals(0, joined.getRowCount());
                input.getColumn(0).mapIndexed(duplicates, 0, 10);
                Assert.assertTrue(input.getColumn(0).isIdentity());
            }
        });
    }

    @Test
    public void testNativeTablePagePinKeepsItsSnapshotFromTheNextExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pinned (x LONG)");
            execute("INSERT INTO pinned VALUES (1), (2), (3)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            QuietCloseable pin = null;
            try (RecordCursorFactory factory = select("SELECT x FROM pinned")) {
                final long address;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(result.ensureRows());
                    address = result.contiguousAddress(0, 3);
                    pin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(0)).retainData());
                }
                // the plan opens another snapshot while the pin reads the first, and the same one once nothing reads it
                final int pinnedReaders = isExplicitRead() ? 0 : 1;
                for (int rows = 4; rows <= 6; rows++) {
                    execute("INSERT INTO pinned VALUES (" + rows + ")");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int x = 1; x <= rows; x++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(x, cursor.getRecord().getLong(0));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertEquals(rows == 6 ? 0 : pinnedReaders, engine.getBusyReaderCount());
                    if (rows == 5) {
                        Assert.assertEquals(3, Unsafe.getLong(address + 16));
                        pin = Misc.free(pin);
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }
                }
            } finally {
                Misc.free(pin);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testNonPartitionedTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, b STRING, c BINARY)");
            execute("INSERT INTO t VALUES (1, 'x', NULL), (2, NULL, NULL), (3, '', NULL)");
            assertBatch(
                    "SELECT a, b, b IS NULL AS n FROM t WHERE a <> 2 OR b IS NULL",
                    """
                            a\tb\tn
                            1\tx\tfalse
                            2\t\ttrue
                            3\t\tfalse
                            """,
                    null
            );
        });
    }

    @Test
    public void testNullSymbolsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x % 2 = 0 b, (x % 3)::STRING::SYMBOL y FROM long_sequence(7))");
            final String[] ys = {"1", "2", "0", "1", "2", "0", "1"};
            final String[] symbols = {"NULL::SYMBOL", "CASE WHEN b THEN NULL::SYMBOL END", "CASE WHEN b THEN NULL::SYMBOL ELSE y END"};
            // SYMBOLs without a dictionary, and with one in some rows
            for (int mode = 0; mode < symbols.length; mode++) {
                final String[] rs = new String[7];
                for (int i = 0; i < 7; i++) {
                    final int x = i + 1;
                    rs[i] = (mode == 2 && x % 2 != 0) ? ys[i] : null;
                }
                final String from = " FROM (SELECT x, b, y, " + symbols[mode] + " r FROM t)";
                final StringBuilder rx = new StringBuilder("r\tx\n");
                final StringBuilder xNull = new StringBuilder("x\n");
                final StringBuilder xEq1 = new StringBuilder("x\n");
                final StringBuilder xEqY = new StringBuilder("x\n");
                final StringBuilder concat = new StringBuilder("v\tw\n");
                final Map<String, Integer> rCounts = new LinkedHashMap<>();
                final Map<String, List<Integer>> rParts = new LinkedHashMap<>();
                for (int i = 0; i < 7; i++) {
                    final int x = i + 1;
                    final String r = rs[i];
                    rx.append(r == null ? "" : r).append('\t').append(x).append('\n');
                    if (r == null) {
                        xNull.append(x).append('\n');
                    }
                    if ("1".equals(r)) {
                        xEq1.append(x).append('\n');
                    }
                    if (Objects.equals(r, ys[i])) {
                        xEqY.append(x).append('\n');
                    }
                    concat.append(r == null ? "x" : r + "x").append('\t').append(r == null ? "" : r).append('\n');
                    rCounts.merge(r, 1, Integer::sum);
                    rParts.computeIfAbsent(r, ignored -> new ArrayList<>()).add(x);
                }
                final StringBuilder grouped = new StringBuilder("r\tc\n");
                final StringBuilder distinctR = new StringBuilder("r\n");
                int nonNullDistinct = 0;
                for (Map.Entry<String, Integer> e : rCounts.entrySet()) {
                    final String r = e.getKey();
                    grouped.append(r == null ? "" : r).append('\t').append(e.getValue()).append('\n');
                    distinctR.append(r == null ? "" : r).append('\n');
                    if (r != null) {
                        nonNullDistinct++;
                    }
                }
                final String agg = "f\tl\tc\n" + (rs[0] == null ? "" : rs[0]) + '\t' + (rs[6] == null ? "" : rs[6]) + '\t' + nonNullDistinct + '\n';
                final StringBuilder win = new StringBuilder("x\tn\tf\n");
                for (List<Integer> part : rParts.values()) {
                    final int firstX = part.get(0);
                    for (int idx = 0; idx < part.size(); idx++) {
                        win.append(part.get(idx)).append('\t').append(idx + 1).append('\t').append(firstX).append('\n');
                    }
                }
                final Set<String> unionSet = new LinkedHashSet<>(rCounts.keySet());
                unionSet.add("0");
                unionSet.add("1");
                unionSet.add("2");
                final StringBuilder unionExp = new StringBuilder("r\n");
                for (String s : unionSet) {
                    unionExp.append(s == null ? "" : s).append('\n');
                }
                final StringBuilder exceptExp = new StringBuilder("r\n");
                for (String s : rCounts.keySet()) {
                    if (!"0".equals(s) && !"1".equals(s) && !"2".equals(s)) {
                        exceptExp.append(s == null ? "" : s).append('\n');
                    }
                }
                final StringBuilder joinExp = new StringBuilder("x\tz\n");
                final StringBuilder leftJoinExp = new StringBuilder("x\tz\n");
                for (int i = 0; i < 7; i++) {
                    for (int j = 0; j < 7; j++) {
                        if (Objects.equals(rs[i], ys[j])) {
                            joinExp.append(i + 1).append('\t').append(j + 1).append('\n');
                        }
                        if (Objects.equals(rs[i], rs[j])) {
                            leftJoinExp.append(i + 1).append('\t').append(j + 1).append('\n');
                        }
                    }
                }
                assertBatchUnordered("SELECT r, x" + from, rx.toString());
                assertBatchUnordered("SELECT r, x" + from + " ORDER BY r, x", rx.toString());
                assertBatchUnordered("SELECT x" + from + " WHERE r IS NULL", xNull.toString());
                assertBatchUnordered("SELECT x" + from + " WHERE r = '1'", xEq1.toString());
                assertBatchUnordered("SELECT x" + from + " WHERE r = y", xEqY.toString());
                assertBatchUnordered("SELECT r || 'x' v, r::VARCHAR w" + from, concat.toString());
                assertBatchUnordered("SELECT r, count() c" + from, grouped.toString());
                assertBatchUnordered("SELECT DISTINCT r" + from, distinctR.toString());
                assertBatchUnordered("SELECT first(r) f, last(r) l, count_distinct(r) c" + from, agg);
                assertBatchUnordered("SELECT x, row_number() OVER (PARTITION BY r ORDER BY x) n, first_value(x) OVER (PARTITION BY r ORDER BY x) f" + from, win.toString());
                assertBatchUnordered("SELECT r" + from + " UNION SELECT y FROM t", unionExp.toString());
                assertBatchUnordered("SELECT r" + from + " EXCEPT SELECT y FROM t", exceptExp.toString());
                assertBatchUnordered("SELECT l.x, t.x z FROM (SELECT x, r" + from + ") l JOIN t ON l.r = t.y", joinExp.toString());
                assertBatchUnordered("SELECT l.x, z.x z FROM (SELECT x, r" + from + ") l LEFT JOIN (SELECT x, r" + from + ") z ON l.r = z.r", leftJoinExp.toString());
            }
        });
    }

    @Test
    public void testNumericExtremaColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table extremes (b byte, h short, i int, l long, d double, f float, dt date, t timestamp, n timestamp_ns,"
                    + "a decimal(38,2), z decimal(76,5), small decimal(2,1))");
            execute("insert into extremes values (-1,8,3,9,-0.0,0.0,4,-2,3,-99.98m,-99.98001m,3.5m),"
                    + "(0,0,null,null,null,null,null,null,null,null,null,null),"
                    + "(1,2,3,4,2.2,-1.4,-2,4,-3,1234567890123456789012345678.25m,2.04001m,-9.9m)");
            final String[] argList = {
                    "b,b", "h,b", "b,i,null", "l,i,null", "dt,t,l", "dt,n,t,i", "dt,l", "d,f,null",
                    "f,z,i", "z,a,i", "a,small,b", "small,small", "i,d", "null,null",
                    "n,small", "small,n", "n,a", "a,n", "z,n", "n,z", "small,t", "a,dt"
            };
            final String[] greatestExpected = {
                    "-1\n0\n1\n",
                    "8\n0\n2\n",
                    "3\n0\n3\n",
                    "9\nnull\n4\n",
                    "1970-01-01T00:00:00.004000Z\n\n1970-01-01T00:00:00.000004Z\n",
                    "1970-01-01T00:00:00.004000000Z\n\n1970-01-01T00:00:00.000004000Z\n",
                    "1970-01-01T00:00:00.009Z\n\n1970-01-01T00:00:00.004Z\n",
                    "0.0\nnull\n2.2\n",
                    fmtFloat(3.0f) + "\nnull\n" + fmtFloat(3.0f) + "\n",
                    "3.00000\n\n1234567890123456789012345678.25000\n",
                    "3.50\n0.00\n1234567890123456789012345678.25\n",
                    "3.5\n\n-9.9\n",
                    "3.0\nnull\n3.0\n",
                    "null\nnull\nnull\n",
                    "3.5\n\n-3.0\n",
                    "3.5\n\n-3.0\n",
                    "3.00\n\n1234567890123456789012345678.25\n",
                    "3.00\n\n1234567890123456789012345678.25\n",
                    "3.00000\n\n2.04001\n",
                    "3.00000\n\n2.04001\n",
                    "3.5\n\n4.0\n",
                    "4.00\n\n1234567890123456789012345678.25\n"
            };
            final String[] leastExpected = {
                    "-1\n0\n1\n",
                    "-1\n0\n1\n",
                    "-1\n0\n1\n",
                    "3\nnull\n3\n",
                    "1969-12-31T23:59:59.999998Z\n\n1969-12-31T23:59:59.998000Z\n",
                    "1969-12-31T23:59:59.999998000Z\n\n1969-12-31T23:59:59.998000000Z\n",
                    "1970-01-01T00:00:00.004Z\n\n1969-12-31T23:59:59.998Z\n",
                    "-0.0\nnull\n" + fmtDouble((double) -1.4f) + "\n",
                    fmtFloat((float) -99.98001) + "\nnull\n" + fmtFloat(-1.4f) + "\n",
                    "-99.98001\n\n2.04001\n",
                    "-99.98\n0.00\n-9.90\n",
                    "3.5\n\n-9.9\n",
                    "-0.0\nnull\n2.2\n",
                    "null\nnull\nnull\n",
                    "3.0\n\n-9.9\n",
                    "3.0\n\n-9.9\n",
                    "-99.98\n\n-3.00\n",
                    "-99.98\n\n-3.00\n",
                    "-99.98001\n\n-3.00000\n",
                    "-99.98001\n\n-3.00000\n",
                    "-2.0\n\n-9.9\n",
                    "-99.98\n\n-2.00\n"
            };
            for (int f = 0; f < 2; f++) {
                final boolean isGreatest = f == 0;
                final String fn = isGreatest ? "greatest" : "least";
                final String[] expectedArr = isGreatest ? greatestExpected : leastExpected;
                for (int i = 0; i < argList.length; i++) {
                    assertBatchData("select " + fn + "(" + argList[i] + ") from extremes", expectedArr[i], 1);
                }
                final String decExpected = isGreatest ? "3.5\t3.5\n\t\n-3.0\t-3.0\n" : "3.0\t3.0\n\t\n-9.9\t-9.9\n";
                for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                    final String dec = "small::decimal(" + precision + ",1)";
                    assertBatchData("select " + fn + "(n," + dec + ")," + fn + "(" + dec + ",n) from extremes", decExpected, 2);
                }
                assertBatchData(
                        "select case when l is null then " + fn + "(i,('bad'||i)::decimal(5,1)) else a end from extremes where l is not null",
                        "-99.98\n1234567890123456789012345678.25\n",
                        1
                );
                assertBatchFails("select " + fn + "(z::decimal(76,73),l*100000) from extremes", "inconvertible");
                final Rnd rnd = new Rnd(42, 7);
                final StringBuilder rndExpected = new StringBuilder();
                for (int r = 0; r < 8; r++) {
                    final double d0 = rnd.nextDouble();
                    final double d1 = rnd.nextDouble();
                    final double d2 = rnd.nextDouble();
                    final double v = isGreatest ? Math.max(d0, Math.max(d1, d2)) : Math.min(d0, Math.min(d1, d2));
                    rndExpected.append(fmtDouble(v)).append('\n');
                }
                assertBatchData("select " + fn + "(rnd_double(),rnd_double(),rnd_double()) from long_sequence(8,42,7)", rndExpected.toString(), 1);
            }
            bindVariableService.setLong(0, -5);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select greatest($1,l) x, least($1,l) y from extremes where i=3 limit 1")) {
                assertFactory("x\ty\n9\t-5\n", factory);
                bindVariableService.setLong(0, 14);
                assertFactory("x\ty\n14\t9\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testNumericMembershipColumnLists() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE numbered (n LONG, d DOUBLE, i INT, t VARCHAR)");
            execute("INSERT INTO numbered VALUES (1,1.0,2,'1'),(null,null,null,'bad'),(3,3.5,3,null),(9007199254740993,4.0,0,'猫')");
            final String[] itemLists = {"1,2,3,4,null", "t,i,1,null", "i,1,2,3,t", "$1,3,4,null"};
            final String[] expectedData = {
                    "true\ttrue\tfalse\ntrue\ttrue\tfalse\ntrue\tfalse\ttrue\nfalse\ttrue\tfalse\n",
                    "true\ttrue\tfalse\ntrue\ttrue\tfalse\ntrue\tfalse\ttrue\nfalse\tfalse\ttrue\n",
                    "true\ttrue\tfalse\ntrue\ttrue\tfalse\ntrue\tfalse\ttrue\nfalse\tfalse\ttrue\n",
                    "true\ttrue\tfalse\ntrue\ttrue\tfalse\ntrue\tfalse\ttrue\nfalse\ttrue\tfalse\n"
            };
            for (int i = 0; i < itemLists.length; i++) {
                bindVariableService.setStr(0, "1");
                assertBatchData("SELECT n IN (" + itemLists[i] + "), d IN (" + itemLists[i] + "), d NOT IN (" + itemLists[i] + ") FROM numbered",
                        expectedData[i], 3);
            }
            bindVariableService.setStr(0, "bad");
            assertBatchFails("SELECT n IN ($1,3,4) FROM numbered", "invalid LONG value");
            assertBatchFails("SELECT d IN ($1,3,4) FROM numbered", "invalid DOUBLE value");
        });
    }

    @Test
    public void testOperandFixedCastReadsOperandAsItsOverloadDeclares() throws Exception {
        // a cast whose overload declares its operand as text casts a CHAR as text, and one that declares an INT reads
        // a narrower integer as an INT
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_cast AS (
                        SELECT (CASE x % 4 WHEN 0 THEN '7' WHEN 1 THEN 'a' WHEN 2 THEN NULL ELSE '0' END)::CHAR c, (x * 1_000)::SHORT h, x::BYTE b
                        FROM long_sequence(8)
                    )""");
            final StringBuilder q1 = new StringBuilder("c\ta\ts\n");
            final StringBuilder q2 = new StringBuilder("h\ta\tv\ti\n");
            final StringBuilder q3 = new StringBuilder("c\ti\tl\td\n");
            for (int x = 1; x <= 8; x++) {
                final String c = switch (x % 4) {
                    case 0 -> "7";
                    case 1 -> "a";
                    case 2 -> "";
                    default -> "0";
                };
                q1.append(c).append("\t\t").append(c).append('\n');
                final int h = x * 1_000;
                q2.append(h).append('\t').append(fmtIPv4(h)).append('\t').append(fmtIPv4(x)).append('\t').append(h).append('\n');
                if (c.equals("7") || c.equals("0")) {
                    final int d = c.charAt(0) - '0';
                    q3.append(c).append('\t').append(d).append('\t').append(d).append('\t').append(d).append(".0\n");
                }
            }
            assertBatch("SELECT c, c::IPv4 a, c::STRING s FROM operand_cast", q1.toString(), null);
            assertBatch("SELECT h, h::IPv4 a, b::IPv4 v, (h::IPv4)::INT i FROM operand_cast", q2.toString(), null);
            assertBatch("SELECT c, c::INT i, c::LONG l, c::DOUBLE d FROM operand_cast WHERE c IN ('7', '0')", q3.toString(), null);
        });
    }

    @Test
    public void testOperandTextColumnReadersReadEveryLayout() throws Exception {
        // a text column reads alike in each layout a batch holds it in: native STRING, VARCHAR, BINARY and SYMBOL
        // columns, VARCHAR decoded from a Parquet partition, whose long values the slice layout holds out of line, and a
        // column added after a day was written, which that day holds as absent; and the rows of UNION ALL branches, which a
        // filter above the union reads
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_text_layout AS (
                        SELECT x, CASE WHEN x % 7 = 0 THEN NULL ELSE 's' || x END s, CASE WHEN x % 5 = 0 THEN NULL ELSE ('vé' || x || '-of-a-longer-value')::VARCHAR END vc,
                            CASE WHEN x % 6 = 0 THEN NULL ELSE 'k' || (x % 3) END::SYMBOL sym, rnd_bin(1, 4, 2) b, timestamp_sequence('2024-01-01', 60_000_000) ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("ALTER TABLE operand_text_layout CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("ALTER TABLE operand_text_layout ADD COLUMN s2 STRING, vc2 VARCHAR, sym2 SYMBOL, b2 BINARY");
            execute("""
                    INSERT INTO operand_text_layout (x, s, vc, sym, b, ts, s2, vc2, sym2, b2)
                    SELECT x, 'n' || x, ('ñ' || x)::VARCHAR, 'k' || (x % 3), rnd_bin(1, 4, 2), timestamp_sequence('2024-01-04', 60_000_000),
                        CASE WHEN x % 2 = 0 THEN NULL ELSE 'm' || x END, ('ü' || x)::VARCHAR, 'n' || (x % 2), rnd_bin(1, 4, 1)
                    FROM long_sequence(300)""");
            final int totalRows = 4_300;
            final long[] bLen = new long[totalRows];
            final String[] bStr = new String[totalRows];
            final long[] b2Len = new long[totalRows];
            final String[] b2Str = new String[totalRows];
            withQueryEngine(QueryEngine.BATCH, () -> {
                final StringSink sink = new StringSink();
                try (RecordCursorFactory factory = select("SELECT b, b2 FROM operand_text_layout");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    int idx = 0;
                    while (cursor.hasNext()) {
                        bLen[idx] = rec.getBinLen(0);
                        final BinarySequence bin0 = rec.getBin(0);
                        if (bin0 != null) {
                            sink.clear();
                            Chars.toSink(bin0, sink);
                            bStr[idx] = sink.toString();
                        }
                        b2Len[idx] = rec.getBinLen(1);
                        final BinarySequence bin1 = rec.getBin(1);
                        if (bin1 != null) {
                            sink.clear();
                            Chars.toSink(bin1, sink);
                            b2Str[idx] = sink.toString();
                        }
                        idx++;
                    }
                    Assert.assertEquals(totalRows, idx);
                }
            });
            final StringBuilder q1 = new StringBuilder("x\ta\tb\tc\td\te\tf\tg\th\ti\tj\tk\tl\tm\tn\to\tp\tq\tr\tt\tu\tv\tw\n");
            final StringBuilder q2 = new StringBuilder("x\tus\ttv\tb\n");
            final StringBuilder q3a = new StringBuilder("x\ts2\tvc2\n");
            final StringBuilder q3b = new StringBuilder();
            final StringBuilder q4a = new StringBuilder("x\tk\n");
            final StringBuilder q4b = new StringBuilder();
            for (int r = 0; r < totalRows; r++) {
                final boolean isFirst = r < 4_000;
                final int x = isFirst ? r + 1 : r - 4_000 + 1;
                final String s = isFirst ? (x % 7 == 0 ? null : "s" + x) : "n" + x;
                final String vc = isFirst ? (x % 5 == 0 ? null : "vé" + x + "-of-a-longer-value") : "ñ" + x;
                final String sym = isFirst ? (x % 6 == 0 ? null : "k" + (x % 3)) : "k" + (x % 3);
                final String s2 = isFirst ? null : (x % 2 == 0 ? null : "m" + x);
                final String vc2 = isFirst ? null : "ü" + x;
                final String sym2 = isFirst ? null : "n" + (x % 2);
                final String upperS = s == null ? null : toUpperUnit(s);
                final String upperVc2 = vc2 == null ? null : toUpperUnit(vc2);
                final int vcBytes = vc == null ? -1 : vc.getBytes(StandardCharsets.UTF_8).length;
                final int vc2Bytes = vc2 == null ? -1 : vc2.getBytes(StandardCharsets.UTF_8).length;
                final String concat = (s == null ? "" : s) + (vc == null ? "" : vc) + (sym == null ? "" : sym)
                        + (s2 == null ? "" : s2) + (vc2 == null ? "" : vc2) + (sym2 == null ? "" : sym2);
                q1.append(x).append('\t')
                        .append(s == null ? -1 : s.length()).append('\t')
                        .append(upperS == null ? "" : upperS).append('\t')
                        .append("s7".equals(s)).append('\t')
                        .append(s == null).append('\t')
                        .append(vc == null ? -1 : vc.codePointCount(0, vc.length())).append('\t')
                        .append(vc != null && vc.startsWith("vé1")).append('\t')
                        .append("vé12".equals(vc)).append('\t')
                        .append(vc == null).append('\t')
                        .append("k1".equals(sym)).append('\t')
                        .append(sym == null ? -1 : sym.length()).append('\t')
                        .append("k0".equals(sym) || "k2".equals(sym)).append('\t')
                        .append(bLen[r]).append('\t')
                        .append(bStr[r] == null).append('\t')
                        .append(s2 == null).append('\t')
                        .append(s2 == null ? -1 : s2.length()).append('\t')
                        .append(vc2 == null).append('\t')
                        .append(upperVc2 == null ? "" : upperVc2).append('\t')
                        .append("n1".equals(sym2)).append('\t')
                        .append(b2Len[r]).append('\t')
                        .append(concat).append('\t')
                        .append(vcBytes).append('\t')
                        .append(vc2Bytes).append('\n');
                if (upperS != null && upperS.length() > 3 && vc != null && vc.contains("-of-") && vcBytes > 20 && bLen[r] > 1 && !"S10".equals(upperS)) {
                    q2.append(x).append('\t').append(upperS).append('\t').append(vc).append('\t').append(bStr[r] == null ? "" : bStr[r]).append('\n');
                }
                if (s2 == null || "ü3".equals(vc2)) {
                    q3a.append(x).append('\t').append(s2 == null ? "" : s2).append('\t').append(vc2 == null ? "" : vc2).append('\n');
                }
                if (s == null || "ü3".equals(vc)) {
                    q3b.append(x).append('\t').append(s == null ? "" : s).append('\t').append(vc == null ? "" : vc).append('\n');
                }
                if ("k1".equals(sym) || (sym != null && sym.length() > 2)) {
                    q4a.append(x).append('\t').append(sym).append('\n');
                }
                if ("k1".equals(sym2) || (sym2 != null && sym2.length() > 2)) {
                    q4b.append(x).append('\t').append(sym2).append('\n');
                }
            }
            assertBatch("""
                    SELECT x, length(s) a, upper(s) b, s = 's7' c, s IS NULL d, length(vc) e, vc LIKE 'vé1%' f, vc = 'vé12' g, vc IS NULL h,
                        sym = 'k1' i, length(sym) j, sym IN ('k0', 'k2') k, length(b) l, b IS NULL m, s2 IS NULL n, length(s2) o, vc2 IS NULL p,
                        upper(vc2) q, sym2 = 'n1' r, length(b2) t, concat(s, vc, sym, s2, vc2, sym2) u, length_bytes(vc) v, length_bytes(vc2) w
                    FROM operand_text_layout""", q1.toString(), null);
            assertBatch("""
                            SELECT x, us, tv, b FROM (
                                SELECT x, upper(s) us, ltrim(vc) tv, b FROM operand_text_layout
                                UNION ALL SELECT x, s2, vc2, b2 FROM operand_text_layout
                            ) WHERE length(us) > 3 AND tv LIKE '%-of-%' AND length_bytes(tv) > 20 AND length(b) > 1 AND us <> 'S10'""",
                    q2.toString(), null);
            assertBatch("SELECT x, s2, vc2 FROM (SELECT x, s2, vc2 FROM operand_text_layout UNION ALL SELECT x, s, vc FROM operand_text_layout) WHERE s2 IS NULL OR vc2 = 'ü3'",
                    q3a.toString() + q3b, null);
            assertBatch("SELECT x, k FROM (SELECT x, sym k FROM operand_text_layout UNION ALL SELECT x, sym2 FROM operand_text_layout) WHERE k = 'k1' OR length(k) > 2",
                    q4a.toString() + q4b, null);
        });
    }

    @Test
    public void testOperandTextSymbolComparisonsMatchLegacy() throws Exception {
        // a SYMBOL column compares by key with a constant, a CHAR and a bind variable, by key with a column of its own
        // dictionary, and by text with a column of another dictionary or of another table, with and without JIT; a factory
        // run again after the dictionary grows translates its constant into the new dictionary
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_text_sym AS (
                        SELECT x, CASE WHEN x % 4 = 0 THEN NULL ELSE 'k' || (x % 5) END::SYMBOL a, ('k' || (x % 3))::SYMBOL b, 'k' || (x % 5) s,
                            CASE x % 3 WHEN 0 THEN 'k' WHEN 1 THEN NULL ELSE 'z' END::SYMBOL c
                        FROM long_sequence(40)
                    )""");
            execute("CREATE TABLE operand_text_sym2 AS (SELECT x, ('k' || (x % 4))::SYMBOL a FROM long_sequence(20))");
            final List<long[]> symRows = new ArrayList<>();
            final List<String[]> symVals = new ArrayList<>();
            for (int x = 1; x <= 40; x++) {
                symRows.add(new long[]{x});
                symVals.add(new String[]{
                        x % 4 == 0 ? null : "k" + (x % 5),
                        "k" + (x % 3),
                        "k" + (x % 5),
                        x % 3 == 0 ? "k" : x % 3 == 1 ? null : "z"
                });
            }
            final int jit = sqlExecutionContext.getJitMode();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    final StringBuilder q1 = new StringBuilder("x\te\tf\tg\th\ti\tj\tk\tl\tm\tn\to\tp\n");
                    final StringBuilder q2 = new StringBuilder("x\n");
                    final StringBuilder q3 = new StringBuilder("x\n");
                    final StringBuilder q4 = new StringBuilder("x\te\tf\n");
                    for (int r = 0; r < symRows.size(); r++) {
                        final long x = symRows.get(r)[0];
                        final String a = symVals.get(r)[0];
                        final String b = symVals.get(r)[1];
                        final String s = symVals.get(r)[2];
                        final String c = symVals.get(r)[3];
                        q1.append(x).append('\t')
                                .append("k1".equals(a)).append('\t')
                                .append("k2".equals(a)).append('\t')
                                .append(!"k3".equals(a)).append('\t')
                                .append(a == null).append('\t')
                                .append("zz".equals(a)).append('\t')
                                .append(Objects.equals(a, s)).append('\t')
                                .append(Objects.equals(a, b)).append('\t')
                                .append(true).append('\t')
                                .append("k".equals(c)).append('\t')
                                .append(!"z".equals(c)).append('\t')
                                .append("k".equals(s)).append('\t')
                                .append("kk".equals(s)).append('\n');
                        if ("k1".equals(a) || "z".equals(c)) {
                            q2.append(x).append('\n');
                        }
                        if (!"k2".equals(a) && "k1".equals(b)) {
                            q3.append(x).append('\n');
                        }
                        if (x >= 1 && x <= 20) {
                            final String ua = "k" + (x % 4);
                            q4.append(x).append('\t').append(Objects.equals(a, ua)).append('\t').append("k3".equals(ua)).append('\n');
                        }
                    }
                    assertBatch("SELECT x, a = 'k1' e, 'k2' = a f, a <> 'k3' g, a = NULL h, a = 'zz' i, a = s j, a = b k, a = a l, c = 'k' m, c <> 'z' n, s = 'k' o, s = 'kk' p FROM operand_text_sym",
                            q1.toString(), null);
                    assertBatch("SELECT x FROM operand_text_sym WHERE a = 'k1' OR c = 'z'", q2.toString(), null);
                    assertBatch("SELECT x FROM operand_text_sym WHERE a <> 'k2' AND b = 'k1'", q3.toString(), null);
                    assertBatch("SELECT t.x, t.a = u.a e, u.a = 'k3' f FROM operand_text_sym t JOIN operand_text_sym2 u ON t.x = u.x", q4.toString(), null);

                    final String[] bindVals = {"k1", "k4", null};
                    final String[] bindExp1 = new String[3];
                    final String[] bindExp2 = new String[3];
                    for (int bi = 0; bi < bindVals.length; bi++) {
                        final String bv = bindVals[bi];
                        final StringBuilder b1 = new StringBuilder("x\n");
                        final StringBuilder b2 = new StringBuilder("x\te\tf\n");
                        for (int r = 0; r < symRows.size(); r++) {
                            final long x = symRows.get(r)[0];
                            final String a = symVals.get(r)[0];
                            final boolean eq = Objects.equals(a, bv);
                            if (eq) {
                                b1.append(x).append('\n');
                            }
                            b2.append(x).append('\t').append(eq).append('\t').append(!eq).append('\n');
                        }
                        bindExp1[bi] = b1.toString();
                        bindExp2[bi] = b2.toString();
                    }
                    final OperandFixedBinding[] symBindings = {
                            bindings -> bindings.setStr(0, "k1"),
                            bindings -> bindings.setStr(0, "k4"),
                            bindings -> bindings.setStr(0, null)
                    };
                    assertBatchOperandFixedRebinds("SELECT x FROM operand_text_sym WHERE a = $1", symBindings, bindExp1);
                    assertBatchOperandFixedRebinds("SELECT x, a = $1 e, $1 <> a f FROM operand_text_sym", symBindings, bindExp2);

                    final String added = "g" + mode;
                    final String sql = "SELECT x, a FROM operand_text_sym WHERE a = '" + added + "'";
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = select(sql)) {
                        TestUtils.assertEquals("x\ta\n", print(batch));
                        execute("INSERT INTO operand_text_sym (x, a) VALUES (100, '" + added + "'), (101, 'h'), (102, '" + added + "')");
                        symRows.add(new long[]{100});
                        symVals.add(new String[]{added, null, null, null});
                        symRows.add(new long[]{101});
                        symVals.add(new String[]{"h", null, null, null});
                        symRows.add(new long[]{102});
                        symVals.add(new String[]{added, null, null, null});
                        TestUtils.assertEquals(sql, "x\ta\n100\t" + added + "\n102\t" + added + "\n", print(batch));
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jit);
            }
        });
    }

    @Test
    public void testOperandWideArraySliceBoundsReadEverySource() throws Exception {
        // a slice bound that is not a constant reads its interval through the reader of its source: the kernel of its
        // call, a column, a bind variable or a function
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_slice AS (
                        SELECT x, x::INT i, ((x % 3) + 1)::SHORT h, ((x % 4) + 1)::BYTE b, ((x % 3) + 1)::STRING::CHAR c, ((x % 3) + 1)::SYMBOL s,
                            ((x % 3) + 1)::VARCHAR v, ((x % 3) + 1)::STRING t, ARRAY[1.0, 2.0, 3.0, 4.0] a, ARRAY[[1.0, 2.0], [3.0, 4.0]] m
                        FROM long_sequence(6)
                    )""");
            final StringBuilder q1 = new StringBuilder("x\tr\n");
            final StringBuilder q2 = new StringBuilder("x\tr\n");
            final StringBuilder q3 = new StringBuilder("x\tr\n");
            final StringBuilder q4 = new StringBuilder("x\tr\tq\tp\to\n");
            final StringBuilder q5 = new StringBuilder("x\tr\n");
            final StringBuilder q6 = new StringBuilder("x\tr\tq\n");
            final StringBuilder q7 = new StringBuilder("x\tr\tq\n");
            final StringBuilder q8 = new StringBuilder("x\tr\n");
            final StringBuilder rebind2 = new StringBuilder("x\tr\n");
            final StringBuilder rebindNull = new StringBuilder("x\tr\n");
            for (int x = 1; x <= 6; x++) {
                final int h = (x % 3) + 1;
                final int b = (x % 4) + 1;
                final String s1i = fmtSlice1d(1, x);
                q1.append(x).append('\t').append(s1i).append('\n');
                q2.append(x).append('\t').append(fmtSlice1d(h, 5)).append('\n');
                q3.append(x).append('\t').append(fmtSlice1d(b, x + 1)).append('\n');
                final String s1h = fmtSlice1d(1, h);
                q4.append(x).append('\t').append(s1h).append('\t').append(s1h).append('\t').append(s1h).append('\t').append(s1h).append('\n');
                q5.append(x).append('\t').append(fmtSlice1d((x % 2) + 1, x)).append('\n');
                q6.append(x).append("\tnull\t[2.0]\n");
                final String mr = x == 1 ? "[]" : x == 2 ? "[2.0]" : "[2.0,4.0]";
                final String mq = h == 1 ? "[[1.0],[3.0]]" : h == 2 ? "[[3.0]]" : "[]";
                q7.append(x).append('\t').append(mr).append('\t').append(mq).append('\n');
                q8.append(x).append('\t').append(x <= 1 ? "null" : "1.0").append('\n');
                rebind2.append(x).append('\t').append(fmtSlice1d(2, x)).append('\n');
                rebindNull.append(x).append("\tnull\n");
            }
            assertBatch("SELECT x, a[1:i] r FROM operand_slice", q1.toString(), null);
            assertBatch("SELECT x, a[h:] r FROM operand_slice", q2.toString(), null);
            assertBatch("SELECT x, a[b:i + 1] r FROM operand_slice", q3.toString(), null);
            assertBatch("SELECT x, a[1:c] r, a[1:s] q, a[1:v] p, a[1:t] o FROM operand_slice", q4.toString(), null);
            assertBatch("SELECT x, a[(i % 2) + 1:i::SHORT] r FROM operand_slice", q5.toString(), null);
            assertBatch("SELECT x, a[1:NULL] r, a[2:3] q FROM operand_slice", q6.toString(), null);
            assertBatch("SELECT x, m[1:i, 2] r, m[h:, 1:2] q FROM operand_slice", q7.toString(), null);
            assertBatch("SELECT x, a[1:i][1] r FROM operand_slice", q8.toString(), null);
            assertBatchOperandFixedRebinds("SELECT x, a[$1:i] r FROM operand_slice",
                    new OperandFixedBinding[]{
                            bindings -> bindings.setInt(0, 2),
                            bindings -> bindings.setInt(0, Numbers.INT_NULL)
                    },
                    new String[]{rebind2.toString(), rebindNull.toString()});
        });
    }

    @Test
    public void testOperandWideComparisonBuildsNoReaderItDoesNotRead() throws Exception {
        // a comparison of wide values reads each operand through the reader of its source, a cast bind variable's
        // included, and builds no other: the function of an operand whose kernel is that function is built once per call
        assertMemoryLeak(() -> {
            registerOperandWideCounter("operand_wide_uuid(L)", ColumnType.UUID);
            registerOperandWideCounter("operand_wide_long256(L)", ColumnType.LONG256);
            execute("CREATE TABLE operand_wide_eq AS (SELECT x FROM long_sequence(6))");
            final String[] queries = {
                    "SELECT x, operand_wide_uuid(x) = $1::UUID e FROM operand_wide_eq",
                    "SELECT x, operand_wide_long256(x) = $2::LONG256 e, $2::LONG256 < operand_wide_long256(x) l FROM operand_wide_eq"
            };
            final String[] expecteds = {
                    """
                            x\te
                            1\tfalse
                            2\tfalse
                            3\ttrue
                            4\tfalse
                            5\tfalse
                            6\tfalse
                            """,
                    """
                            x\te\tl
                            1\tfalse\ttrue
                            2\tfalse\ttrue
                            3\tfalse\ttrue
                            4\ttrue\tfalse
                            5\tfalse\tfalse
                            6\tfalse\tfalse
                            """
            };
            final int[] expectedConstructions = {1, 2};
            for (int i = 0; i < queries.length; i++) {
                final String sql = queries[i];
                bindVariableService.clear();
                bindVariableService.setUuid(0, 3, -3);
                bindVariableService.setLong256(1, 4, 8, 12, -4);
                OPERAND_WIDE_CONSTRUCTIONS.set(0);
                TestUtils.assertEquals(sql, expecteds[i], printBatch(sql));
                Assert.assertEquals(sql, expectedConstructions[i], OPERAND_WIDE_CONSTRUCTIONS.get());
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testOrdinaryBooleanColumnFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table flags (ts timestamp, id int, sym symbol index) timestamp(ts) partition by day bypass wal");
            execute("insert into flags values ('2024-01-01', 0, 'a')");
            execute("alter table flags add column keep boolean");
            execute("insert into flags select ('2024-01-02'::timestamp + x)::timestamp, x::int, "
                    + "case when x % 2 = 0 then 'a' else 'b' end, x % 3 = 0 from long_sequence(12)");
            final QueryEngine savedEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory scan = select("select id from flags where keep");
                 RecordCursorFactory indexed = select("select id from flags where sym = 'a' and keep order by ts desc")) {
                assertFactory("id\n3\n6\n9\n12\n", scan);
                assertFactory("id\n12\n6\n", indexed);
            } finally {
                sqlExecutionContext.setQueryEngine(savedEngine);
            }
        });
    }

    @Test
    public void testOrdinaryFilterIndexedAndBackwardMappings() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table jf (ts timestamp, sym symbol index, i int) timestamp(ts) partition by day bypass wal");
            execute("insert into jf select x::timestamp, case when x % 2 = 0 then 'ok' else 'no' end, x::int from long_sequence(7)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory indexed = select("select i from jf where sym = 'ok' and i > 2")) {
                    assertFactory("i\n4\n6\n", indexed);
                }
                try (RecordCursorFactory backward = select("select i from jf where i > 2 order by ts desc limit 3")) {
                    assertFactory("i\n7\n6\n5\n", backward);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOrdinaryFilterSymbolDictionaryRebind() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table jf (i int, sym symbol)");
            execute("insert into jf values (1, 'ax'), (2, 'bx'), (3, null)");
            bindVariableService.setStr(0, "bx");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select i from jf where sym = $1 or sym = 'new'")) {
                assertFactory("i\n2\n", factory);
                execute("insert into jf values (4, 'new')");
                bindVariableService.setStr(0, "ax");
                assertFactory("i\n1\n4\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParquetConvertedColumnsAfterPrepassMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x::INT i, x::INT j, (x % 5)::VARCHAR v, ('s' || (x % 3))::SYMBOL s, CAST(x / 4.0 AS FLOAT) f,
                            timestamp_sequence('2024-01-01', 7_200_000_000) ts
                        FROM long_sequence(24)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final StringSink beforeDec = new StringSink();
            beforeDec.put("i\tj\tv\ts\tf\tts\n");
            final StringSink afterDec = new StringSink();
            afterDec.put("i\tj\tv\ts\tf\tts\n");
            final StringBuilder grouped = new StringBuilder("j\tv\ts\tc\n");
            for (int x = 1; x <= 24; x++) {
                final long ts = baseTs + (x - 1L) * 7_200_000_000L;
                final int v = x % 5;
                final String s = "s" + (x % 3);
                beforeDec.put(x).put('\t').put(x).put('\t').put(v).put('\t').put(s).put('\t')
                        .put(fmtFloat((float) (x / 4.0))).put('\t');
                MicrosTimestampDriver.INSTANCE.append(beforeDec, ts);
                beforeDec.put('\n');

                afterDec.put(x).put('\t').put(x).put('\t').put(v).put('\t').put(s).put('\t')
                        .put(BigDecimal.valueOf(x * 25L, 2).toPlainString()).put('\t');
                MicrosTimestampDriver.INSTANCE.append(afterDec, ts);
                afterDec.put('\n');

                grouped.append(x).append('\t').append(v).append('\t').append(s).append("\t1\n");
            }
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t ALTER COLUMN i TYPE LONG");
            assertBatchParquetPartitions("t", 1);
            assertBatch("SELECT * FROM t", beforeDec.toString(), "ts");
            // the file stores INT, which reads as VARCHAR otherwise than LONG does: the partition becomes native first
            execute("ALTER TABLE t ALTER COLUMN i TYPE VARCHAR");
            assertBatchParquetPartitions("t", 0);
            assertBatch("SELECT * FROM t", beforeDec.toString(), "ts");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t ALTER COLUMN j TYPE SYMBOL");
            assertBatchParquetPartitions("t", 0);
            assertBatch("SELECT * FROM t", beforeDec.toString(), "ts");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t ALTER COLUMN v TYPE SYMBOL");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t ALTER COLUMN f TYPE DECIMAL(10,2)");
            assertBatchParquetPartitions("t", 0);
            assertBatch("SELECT * FROM t", afterDec.toString(), "ts");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            // the file stores the SYMBOL columns as SYMBOL, so these stay lazy
            execute("ALTER TABLE t ALTER COLUMN j TYPE INT");
            execute("ALTER TABLE t ALTER COLUMN v TYPE STRING");
            execute("ALTER TABLE t ALTER COLUMN s TYPE VARCHAR");
            assertBatchParquetPartitions("t", 1);
            assertBatch("SELECT * FROM t", afterDec.toString(), "ts");
            assertBatch("SELECT j, v, s, count() c FROM t GROUP BY j, v, s ORDER BY j, v, s", grouped.toString(), null);
        });
    }

    @Test
    public void testParquetConvertedColumnsCancellation() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x::INT i, (x % 100)::VARCHAR v, timestamp_sequence('2024-01-01', 10_000_000) ts FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("ALTER TABLE t ALTER COLUMN i TYPE STRING");
            execute("ALTER TABLE t ALTER COLUMN v TYPE INT");
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final StringSink expected = new StringSink();
            expected.put("i\tv\tts\n");
            for (int x = 2; x <= 20_000; x += 2) {
                expected.put(x).put('\t').put(x % 100).put('\t');
                MicrosTimestampDriver.INSTANCE.append(expected, baseTs + (x - 1L) * 10_000_000L);
                expected.put('\n');
            }
            final String sql = "SELECT i, v, ts FROM t WHERE v % 2 = 0";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    breaker.cancel();
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    Assert.fail("expected cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }
                breaker.reset();
                assertFactory(expected, factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testParquetConvertedColumnsIndexReadsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT rnd_symbol('A', 'B', 'C', NULL) sym, x::INT a, (x % 7)::VARCHAR v, timestamp_sequence('2024-01-01', 600_000_000) ts
                        FROM long_sequence(500)
                    ), INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY""");
            final String[] syms = new String[500];
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT sym FROM t"); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    int idx = 0;
                    while (cursor.hasNext()) {
                        final CharSequence s = rec.getSymA(0);
                        syms[idx++] = s == null ? null : s.toString();
                    }
                    Assert.assertEquals(500, idx);
                }
            });
            execute("CREATE TABLE keys (k SYMBOL)");
            execute("INSERT INTO keys VALUES ('A'), ('C')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            execute("ALTER TABLE t ALTER COLUMN a TYPE STRING");
            execute("ALTER TABLE t ALTER COLUMN v TYPE LONG");

            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final StringSink qA = new StringSink();
            qA.put("sym\ta\tv\tts\n");
            final StringSink qAC = new StringSink();
            qAC.put("sym\ta\tv\tts\n");
            final StringSink qNotB = new StringSink();
            qNotB.put("sym\ta\tv\tts\n");
            final StringSink qACDesc = new StringSink();
            qACDesc.put("sym\ta\tv\tts\n");
            for (int i = 0; i < 500; i++) {
                final int x = i + 1;
                final String sym = syms[i];
                final long ts = baseTs + i * 600_000_000L;
                if ("A".equals(sym)) {
                    appendConvertedIndexRow(qA, sym, x, ts);
                }
                if ("A".equals(sym) || "C".equals(sym)) {
                    appendConvertedIndexRow(qAC, sym, x, ts);
                }
                if (!"B".equals(sym) && (x % 7) > 2) {
                    appendConvertedIndexRow(qNotB, sym, x, ts);
                }
            }
            for (int i = 499; i >= 0; i--) {
                final String sym = syms[i];
                if ("A".equals(sym) || "C".equals(sym)) {
                    appendConvertedIndexRow(qACDesc, sym, i + 1, baseTs + i * 600_000_000L);
                }
            }
            assertBatch("SELECT * FROM t WHERE sym = 'A'", qA.toString(), "ts");
            assertBatch("SELECT * FROM t WHERE sym IN ('A', 'C')", qAC.toString(), "ts");
            assertBatch("SELECT * FROM t WHERE sym IN (SELECT k FROM keys)", qAC.toString(), "ts");
            assertBatch("SELECT * FROM t WHERE sym != 'B' AND v > 2", qNotB.toString(), "ts");
            assertBatch("SELECT * FROM t WHERE sym IN ('A', 'C') ORDER BY ts DESC", qACDesc.toString(), "ts", true);
        });
    }

    @Test
    public void testParquetConvertedColumnsMatchLegacyAndNative() throws Exception {
        // a day of Parquet holds several frames, each converted on its own
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 5);
        assertMemoryLeak(() -> {
            final String columns = createConvertedTable();
            assertBatchParquetPartitions("t", 1);
            // Day 1 (Parquet) and Day 2 (Native) carry identical 12-row payloads shifted by 1 day
            final String nativeDay = printBatch("SELECT " + columns + " FROM t WHERE ts IN '2024-01-02'");
            final String parquetDay = printBatch("SELECT " + columns + " FROM t WHERE ts IN '2024-01-01'");
            TestUtils.assertEquals(nativeDay, parquetDay);

            final String[] dayLines = nativeDay.split("\n");
            Assert.assertEquals(13, dayLines.length);
            final String header = dayLines[0] + "\tts\n";
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final String[] allRows = new String[24];
            final StringSink tsSink = new StringSink();
            for (int r = 0; r < 24; r++) {
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, baseTs + r * 7_200_000_000L);
                allRows[r] = dayLines[1 + (r % 12)] + '\t' + tsSink + '\n';
            }
            final StringBuilder allAsc = new StringBuilder(header);
            final StringBuilder allDesc = new StringBuilder(header);
            for (int r = 0; r < 24; r++) {
                allAsc.append(allRows[r]);
                allDesc.append(allRows[23 - r]);
            }
            assertBatch("SELECT * FROM t", allAsc.toString(), "ts");
            assertBatch("SELECT * FROM t ORDER BY ts DESC", allDesc.toString(), "ts", true);
            assertBatch("SELECT * FROM t LIMIT 3", header + allRows[0] + allRows[1] + allRows[2], "ts");
            assertBatch("SELECT * FROM t LIMIT -3", header + allRows[21] + allRows[22] + allRows[23], "ts");
            assertBatch("SELECT * FROM t LIMIT 4, 9", header + allRows[4] + allRows[5] + allRows[6] + allRows[7] + allRows[8], "ts");
            // a pushdown condition on a converted column must not prune by the statistics of the stored type
            assertBatch("SELECT ts, varchar_int FROM t WHERE varchar_int >= 12", """
                    ts\tvarchar_int
                    2024-01-01T06:00:00.000000Z\t12
                    2024-01-01T12:00:00.000000Z\t1000
                    2024-01-02T06:00:00.000000Z\t12
                    2024-01-02T12:00:00.000000Z\t1000
                    """, "ts");
            assertBatch("SELECT ts, varchar_int, int_string FROM t WHERE varchar_int > 10 OR int_string = '0'", """
                    ts\tvarchar_int\tint_string
                    2024-01-01T02:00:00.000000Z\tnull\t0
                    2024-01-01T06:00:00.000000Z\t12\t2147483647
                    2024-01-01T12:00:00.000000Z\t1000\t
                    2024-01-02T02:00:00.000000Z\tnull\t0
                    2024-01-02T06:00:00.000000Z\t12\t2147483647
                    2024-01-02T12:00:00.000000Z\t1000\t
                    """, "ts");
            assertBatch("SELECT ts, symbol_int, varchar_double FROM t WHERE symbol_int IS NULL AND varchar_double IS NOT NULL",
                    "ts\tsymbol_int\tvarchar_double\n"
                            + "2024-01-01T06:00:00.000000Z\tnull\t" + fmtDouble(1e308) + "\n"
                            + "2024-01-01T12:00:00.000000Z\tnull\t" + fmtDouble(4.9e-324) + "\n"
                            + "2024-01-02T06:00:00.000000Z\tnull\t" + fmtDouble(1e308) + "\n"
                            + "2024-01-02T12:00:00.000000Z\tnull\t" + fmtDouble(4.9e-324) + "\n",
                    "ts");
            final long nullGroupSum = Long.MAX_VALUE + Long.MAX_VALUE - 10L;
            assertBatch("SELECT varchar_int, count() c, sum(string_long) s, min(double_varchar) m FROM t GROUP BY varchar_int ORDER BY varchar_int",
                    "varchar_int\tc\ts\tm\n"
                            + "null\t18\t" + nullGroupSum + "\t" + fmtDouble(-0.0) + "\n"
                            + "-2147483647\t2\tnull\t" + fmtDouble(4.9e-324) + "\n"
                            + "12\t2\tnull\t" + fmtDouble(1.7976931348623157e308) + "\n"
                            + "1000\t2\tnull\t" + fmtDouble(123456789.125) + "\n",
                    null);
        });
    }

    @Test
    public void testParquetConvertedColumnsNullsAndColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR, i INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00', NULL, NULL, NULL),
                        ('2024-01-01T01', '', 0, '12'),
                        ('2024-01-01T02', 'abc', -1, 'x')""");
            execute("ALTER TABLE t ADD COLUMN b BYTE");
            execute("ALTER TABLE t ADD COLUMN f BOOLEAN");
            execute("ALTER TABLE t ADD COLUMN sh SHORT");
            execute("ALTER TABLE t ADD COLUMN c CHAR");
            execute("ALTER TABLE t ADD COLUMN w BYTE");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T03', '1_000', 2_147_483_647, NULL, 0, false, 0, 'a', 0),
                        ('2024-01-01T04', '-2147483648', -2_147_483_647, '-5', -128, true, -32_768, 'é', -128),
                        ('2024-01-02T00', '5', 5, '5', 5, true, 5, 'z', 5)""");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t ADD COLUMN late SHORT");
            // BYTE, BOOLEAN, SHORT and CHAR have no NULL: a row that leaves them out stores 0
            execute("INSERT INTO t (ts, late) VALUES ('2024-01-02T01', 7)");
            for (String change : new String[]{"v TYPE INT", "i TYPE STRING", "s TYPE INT", "b TYPE VARCHAR", "f TYPE STRING",
                    "sh TYPE VARCHAR", "c TYPE STRING", "w TYPE INT", "late TYPE VARCHAR"}) {
                execute("ALTER TABLE t ALTER COLUMN " + change);
            }
            assertBatchParquetPartitions("t", 1);
            assertBatch(
                    "SELECT ts, v, i, s, b, f, sh, c, w, late FROM t",
                    """
                            ts\tv\ti\ts\tb\tf\tsh\tc\tw\tlate
                            2024-01-01T00:00:00.000000Z\tnull\t\tnull\t\t\t\t\tnull\t
                            2024-01-01T01:00:00.000000Z\tnull\t0\t12\t\t\t\t\tnull\t
                            2024-01-01T02:00:00.000000Z\tnull\t-1\tnull\t\t\t\t\tnull\t
                            2024-01-01T03:00:00.000000Z\t1000\t2147483647\tnull\t0\tfalse\t0\ta\t0\t
                            2024-01-01T04:00:00.000000Z\tnull\t-2147483647\t-5\t-128\ttrue\t-32768\té\t-128\t
                            2024-01-02T00:00:00.000000Z\t5\t5\t5\t5\ttrue\t5\tz\t5\t
                            2024-01-02T01:00:00.000000Z\tnull\t\tnull\t0\tfalse\t0\t\t0\t7
                            """,
                    "ts"
            );
            assertBatch("SELECT i, b, f, sh FROM t WHERE i IN ('-1', '2147483647') ORDER BY ts DESC",
                    "i\tb\tf\tsh\n2147483647\t0\tfalse\t0\n-1\t\t\t\n", null);
            assertBatch("SELECT v, i, b, f, sh, c FROM t LIMIT 2,4",
                    "v\ti\tb\tf\tsh\tc\nnull\t-1\t\t\t\t\n1000\t2147483647\t0\tfalse\t0\ta\n", null);
            assertBatch(
                    "SELECT * FROM t ORDER BY ts DESC LIMIT 3,6",
                    """
                            ts\tv\ti\ts\tb\tf\tsh\tc\tw\tlate
                            2024-01-01T03:00:00.000000Z\t1000\t2147483647\tnull\t0\tfalse\t0\ta\t0\t
                            2024-01-01T02:00:00.000000Z\tnull\t-1\tnull\t\t\t\t\tnull\t
                            2024-01-01T01:00:00.000000Z\tnull\t0\t12\t\t\t\t\tnull\t
                            """,
                    "ts",
                    true
            );
            assertBatch(
                    "SELECT * FROM t ORDER BY ts DESC",
                    """
                            ts\tv\ti\ts\tb\tf\tsh\tc\tw\tlate
                            2024-01-02T01:00:00.000000Z\tnull\t\tnull\t0\tfalse\t0\t\t0\t7
                            2024-01-02T00:00:00.000000Z\t5\t5\t5\t5\ttrue\t5\tz\t5\t
                            2024-01-01T04:00:00.000000Z\tnull\t-2147483647\t-5\t-128\ttrue\t-32768\té\t-128\t
                            2024-01-01T03:00:00.000000Z\t1000\t2147483647\tnull\t0\tfalse\t0\ta\t0\t
                            2024-01-01T02:00:00.000000Z\tnull\t-1\tnull\t\t\t\t\tnull\t
                            2024-01-01T01:00:00.000000Z\tnull\t0\t12\t\t\t\t\tnull\t
                            2024-01-01T00:00:00.000000Z\tnull\t\tnull\t\t\t\t\tnull\t
                            """,
                    "ts",
                    true
            );
        });
    }

    @Test
    public void testParquetConvertedColumnsParallelMatchLegacy() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 5_000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT rnd_int(-1_000, 1_000, 5) i, rnd_varchar('1', '-7', '1_000', 'x', NULL) v, rnd_double(5) d,
                            rnd_symbol('1.5', '2', 'x', NULL) s, rnd_short() sh, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(100_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final int n = 100_000;
            final String[] convI = new String[n];
            final int[] convV = new int[n];
            final String[] convD = new String[n];
            final double[] convS = new double[n];
            final String[] convSh = new String[n];
            final long[] tsArr = new long[n];
            withQueryEngine(QueryEngine.BATCH, context, () -> {
                try (RecordCursorFactory raw = compiler.compile("SELECT i, v, d, s, sh, ts FROM t", context).getRecordCursorFactory();
                     RecordCursor cursor = raw.getCursor(context)) {
                    final Record rec = cursor.getRecord();
                    int idx = 0;
                    while (cursor.hasNext()) {
                        final int iVal = rec.getInt(0);
                        convI[idx] = iVal == Numbers.INT_NULL ? null : Integer.toString(iVal);
                        final var vSeq = rec.getVarcharA(1);
                        if (vSeq == null) {
                            convV[idx] = Numbers.INT_NULL;
                        } else {
                            convV[idx] = switch (vSeq.toString()) {
                                case "1" -> 1;
                                case "-7" -> -7;
                                case "1_000" -> 1_000;
                                default -> Numbers.INT_NULL;
                            };
                        }
                        final double dVal = rec.getDouble(2);
                        convD[idx] = Numbers.isFinite(dVal) ? fmtDouble(dVal) : null;
                        final CharSequence sSeq = rec.getSymA(3);
                        if (sSeq == null) {
                            convS[idx] = Double.NaN;
                        } else {
                            convS[idx] = switch (sSeq.toString()) {
                                case "1.5" -> 1.5;
                                case "2" -> 2.0;
                                default -> Double.NaN;
                            };
                        }
                        convSh[idx] = Short.toString(rec.getShort(4));
                        tsArr[idx] = rec.getTimestamp(5);
                        idx++;
                    }
                    Assert.assertEquals(n, idx);
                }
            });
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T20'", context);
            for (String change : new String[]{"i TYPE VARCHAR", "v TYPE INT", "d TYPE STRING", "s TYPE DOUBLE", "sh TYPE STRING"}) {
                engine.execute("ALTER TABLE t ALTER COLUMN " + change, context);
            }
            final StringSink q1 = new StringSink();
            q1.put("i\tv\td\ts\tsh\tts\n");
            final StringSink q2 = new StringSink();
            q2.put("ts\ti\tv\ts\n");
            final StringSink q4 = new StringSink();
            q4.put("ts\td\tsh\n");
            final TreeMap<Integer, long[]> grpCounts = new TreeMap<>();
            final Map<Integer, String> grpMinI = new HashMap<>();
            for (int r = 0; r < n; r++) {
                if (convI[r] != null) {
                    q1.put(convI[r]);
                }
                q1.put('\t').put(fmtInt(convV[r])).put('\t');
                if (convD[r] != null) {
                    q1.put(convD[r]);
                }
                q1.put('\t').put(fmtDouble(convS[r])).put('\t').put(convSh[r]).put('\t');
                MicrosTimestampDriver.INSTANCE.append(q1, tsArr[r]);
                q1.put('\n');

                if ((convV[r] != Numbers.INT_NULL && convV[r] > 0) || "7".equals(convI[r])) {
                    MicrosTimestampDriver.INSTANCE.append(q2, tsArr[r]);
                    q2.put('\t');
                    if (convI[r] != null) {
                        q2.put(convI[r]);
                    }
                    q2.put('\t').put(fmtInt(convV[r])).put('\t').put(fmtDouble(convS[r])).put('\n');
                }

                // Exact integer half-unit accumulation for sum(s) (values are 1.5 or 2.0)
                final long[] stats = grpCounts.computeIfAbsent(convV[r], ignored -> new long[3]);
                stats[0]++;
                if (Numbers.isFinite(convS[r])) {
                    stats[1] += Math.round(convS[r] * 2.0);
                    stats[2]++;
                }
                if (convI[r] != null) {
                    final String prevMin = grpMinI.get(convV[r]);
                    if (prevMin == null || compareCodePoints(convI[r], prevMin) < 0) {
                        grpMinI.put(convV[r], convI[r]);
                    }
                }
            }
            for (int r = n - 1; r >= 0; r--) {
                MicrosTimestampDriver.INSTANCE.append(q4, tsArr[r]);
                q4.put('\t');
                if (convD[r] != null) {
                    q4.put(convD[r]);
                }
                q4.put('\t').put(convSh[r]).put('\n');
            }
            final StringBuilder q3 = new StringBuilder("v\tc\ts\ti\n");
            for (Map.Entry<Integer, long[]> e : grpCounts.entrySet()) {
                final int vKey = e.getKey();
                final long[] st = e.getValue();
                final String minI = grpMinI.get(vKey);
                q3.append(fmtInt(vKey)).append('\t').append(st[0]).append('\t')
                        .append(st[2] == 0 ? "null" : fmtDouble(st[1] / 2.0)).append('\t')
                        .append(minI == null ? "" : minI).append('\n');
            }

            TestUtils.assertEquals("SELECT * FROM t", q1, printBatch(compiler, context, "SELECT * FROM t"));
            TestUtils.assertEquals("SELECT ts, i, v, s FROM t WHERE v > 0 OR i = '7'", q2,
                    printBatch(compiler, context, "SELECT ts, i, v, s FROM t WHERE v > 0 OR i = '7'"));
            TestUtils.assertEquals("SELECT v, count() c, sum(s) s, min(i) i FROM t GROUP BY v ORDER BY v", q3.toString(),
                    printBatch(compiler, context, "SELECT v, count() c, sum(s) s, min(i) i FROM t GROUP BY v ORDER BY v"));
            TestUtils.assertEquals("SELECT ts, d, sh FROM t ORDER BY ts DESC", q4,
                    printBatch(compiler, context, "SELECT ts, d, sh FROM t ORDER BY ts DESC"));
        });
    }

    @Test
    public void testParquetConvertedColumnsReusedFactoryMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT i, (x * 10)::VARCHAR v, timestamp_sequence('2024-01-01', 7_200_000_000) ts FROM long_sequence(36)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            execute("ALTER TABLE t ALTER COLUMN i TYPE STRING");
            execute("ALTER TABLE t ALTER COLUMN v TYPE INT");
            final String sql = "SELECT i, v FROM t WHERE ts IN $1";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-01");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                // each execution reads its first frame at the same frame index
                final String[] days = {"2024-01-01", "2024-01-02", "2024-01-03", "2024-01-01"};
                final int[] starts = {1, 13, 25, 1};
                for (int d = 0; d < days.length; d++) {
                    bindVariableService.setStr(0, days[d]);
                    final StringBuilder expected = new StringBuilder("i\tv\n");
                    for (int x = starts[d]; x < starts[d] + 12; x++) {
                        expected.append(x).append('\t').append(x * 10).append('\n');
                    }
                    assertFactory(expected.toString(), factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParquetFilterDecodesSelectedPayload() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicLong predicateBytes = new AtomicLong();
            final AtomicLong payloadBytes = new AtomicLong();
            final AtomicInteger rowGroupSize = new AtomicInteger(40_960);
            final CairoConfiguration tracking = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getPartitionEncoderParquetRowGroupSize() {
                    return rowGroupSize.get();
                }

                @Override
                public ParquetPartitionDecoder newParquetPartitionDecoder() {
                    return new ParquetPartitionDecoder() {
                        @Override
                        public int decodeRowGroup(RowGroupBuffers buffers, DirectIntList columns, int group, int lo, int hi) {
                            final int count = super.decodeRowGroup(buffers, columns, group, lo, hi);
                            predicateBytes.addAndGet(buffers.sumChunkBytes(0, (int) (columns.size() / 2)));
                            return count;
                        }

                        @Override
                        public void decodeRowGroupWithRowFilter(RowGroupBuffers buffers, int offset, DirectIntList columns,
                                                                int group, int lo, int hi, long rows, long count) {
                            super.decodeRowGroupWithRowFilter(buffers, offset, columns, group, lo, hi, rows, count);
                            payloadBytes.addAndGet(buffers.sumChunkBytes(offset, (int) (columns.size() / 2)));
                        }
                    };
                }
            };
            try (CairoEngine localEngine = new CairoEngine(tracking); SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(localEngine, 1)) {
                localEngine.execute("create table t (ts timestamp, id int parquet(plain), v double) timestamp(ts) partition by day bypass wal", ctx);
                localEngine.execute("insert into t select timestamp_sequence(0,1), (2*x-1)::int, x * 1.25 from long_sequence(40_960)", ctx);
                localEngine.execute("insert into t values ('1970-01-02', -3, 0)", ctx);
                localEngine.execute("alter table t convert partition to parquet list '1970-01-01'", ctx);
                ctx.setQueryEngine(QueryEngine.BATCH);
                record Filter(String predicate, long expectedPredicateBytes, long expectedPayloadBytes, int... ids) {
                }
                final int[] all = new int[40_960];
                for (int i = 0; i < all.length; i++) {
                    all[i] = 2 * i + 1;
                }
                // Parquet page-index pruning decodes only the 256-row (1024-byte) INT data pages whose min/max match.
                // For id > 0 (100% selective), adaptive late-materialization switches to eager full-row decode after
                // sampling the first 8,192 rows (8,192 * 4 + 32,768 * 20 predicate/full bytes, 8,192 * 16 payload bytes).
                for (Filter filter : new Filter[]{
                        new Filter("id = 777", 256L * Integer.BYTES, 16L, 777),
                        new Filter("id = 778", 256L * Integer.BYTES, 0L),
                        new Filter("id = 777 or id = 6001", 512L * Integer.BYTES, 32L, 777, 6001),
                        new Filter("id = 777 or id = 6001 order by ts desc", 512L * Integer.BYTES, 32L, 6001, 777),
                        new Filter("id > 0", 8_192L * Integer.BYTES + 32_768L * 20L, 8_192L * 16L, all)
                }) {
                    final String sql = "select ts, id, v from t where " + filter.predicate();
                    predicateBytes.set(0);
                    payloadBytes.set(0);
                    try (RecordCursorFactory factory = localEngine.select(sql, ctx); RecordCursor cursor = factory.getCursor(ctx)) {
                        for (int id : filter.ids()) {
                            Assert.assertTrue(sql, cursor.hasNext());
                            Assert.assertEquals(id, cursor.getRecord().getInt(1));
                            Assert.assertEquals((id - 1) / 2, cursor.getRecord().getTimestamp(0));
                            Assert.assertEquals((id + 1) / 2 * 1.25, cursor.getRecord().getDouble(2), 0);
                        }
                        Assert.assertFalse(sql, cursor.hasNext());
                    }
                    Assert.assertEquals(sql, filter.expectedPredicateBytes(), predicateBytes.get());
                    Assert.assertEquals(sql, filter.expectedPayloadBytes(), payloadBytes.get());
                }
                predicateBytes.set(0);
                payloadBytes.set(0);
                try (RecordCursorFactory factory = localEngine.select("select count() from t where id = 777", ctx);
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertEquals(256L * Integer.BYTES, predicateBytes.get());
                Assert.assertEquals(0, payloadBytes.get());
                rowGroupSize.set(4096);
                localEngine.execute("create table d as (select timestamp_sequence(0,1) ts, x::int id, x::double v "
                        + "from long_sequence(12288)) timestamp(ts) partition by day bypass wal", ctx);
                localEngine.execute("insert into d values ('1970-01-02', -1, 0)", ctx);
                localEngine.execute("alter table d convert partition to parquet list '1970-01-01'", ctx);
                predicateBytes.set(0);
                payloadBytes.set(0);
                try (RecordCursorFactory factory = localEngine.select("select ts, id, v from d where id % 2 = 0", ctx);
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    for (int id = 2; id <= 12288; id += 2) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(id - 1, cursor.getRecord().getTimestamp(0));
                        Assert.assertEquals(id, cursor.getRecord().getInt(1));
                        Assert.assertEquals(id, cursor.getRecord().getDouble(2), 0);
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
                // the filter keeps half of the first row group, so the other two decode the three columns at once
                Assert.assertEquals(4096L * (4 + 20 + 20), predicateBytes.get());
                Assert.assertEquals(2048L * 16, payloadBytes.get());
            }
        });
    }

    @Test
    public void testParquetFilterPrefixAndRewind() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4096);
        assertMemoryLeak(() -> {
            execute("create table t as (select x, x*10 y, timestamp_sequence(0,1) ts from long_sequence(4096)) timestamp(ts) partition by day");
            execute("insert into t values (-1,-10,'1970-01-02')");
            execute("alter table t convert partition to parquet list '1970-01-01'");
            assertBatch("select x,y from t where x % 2 = 0 limit -3000,-2046", "x\ty\n2\t20\n4\t40\n", null);
            assertBatch("select x,y from t where ts >= 2044::timestamp and ts < 2099::timestamp and x % 4 = 0 order by ts desc limit 2",
                    "x\ty\n2096\t20960\n2092\t20920\n", null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String sql = "select x,y from t where (case when x = 2051 then 1000 when x in (1,2) then 1 else 0 end)::decimal(3,0) > 0";
                assertRowsBeforeError(sql, "1\t10\n2\t20\n", "inconvertible value: 1000 [INT -> DECIMAL(3,0)]");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParquetPartitionsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            // Capture ground truth from native storage before converting partitions to Parquet
            final String nativeAll = printBatch("SELECT * FROM all_types");
            final String nativeFiltered = printBatch("SELECT a_varchar, a_string, a_binary, a_array, a_symbol, a_long256 FROM all_types WHERE a_int > 0");
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T05'");
            assertBatchParquetPartitions("all_types", 5);
            assertBatch("SELECT * FROM all_types", nativeAll, "ts");
            assertBatch("SELECT a_varchar, a_string, a_binary, a_array, a_symbol, a_long256 FROM all_types WHERE a_int > 0", nativeFiltered, null);
        });
    }

    @Test
    public void testParquetSortDecodesOnlyWinningPayload() throws Exception {
        assertMemoryLeak(() -> {
            final ParquetReadCounts tracking = new ParquetReadCounts(temp.newFolder().getAbsolutePath());
            try (CairoEngine db = new CairoEngine(tracking); SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(db, 1)) {
                db.execute("create table t as (select x::int id, (x % 4096)::int k, lpad(x::varchar, 128, '0')::varchar payload, "
                        + "timestamp_sequence(0, 1) ts from long_sequence(8192)) timestamp(ts) partition by day bypass wal", ctx);
                db.execute("insert into t values(9000,9000,'active','1970-01-02')", ctx);
                db.execute("alter table t convert partition to parquet list '1970-01-01'", ctx);
                ctx.setQueryEngine(QueryEngine.BATCH);
                for (String filter : new String[]{"", " where id > 0"}) {
                    tracking.clearCounts();
                    final String sql = "select id, payload from t" + filter + " order by k, id limit 4";
                    try (RecordCursorFactory plan = db.select(sql, ctx); RecordCursor cursor = plan.getCursor(ctx)) {
                        for (int id : new int[]{4096, 8192, 1, 4097}) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(id, cursor.getRecord().getInt(0));
                            Assert.assertEquals(id, Integer.parseInt(cursor.getRecord().getVarcharA(1).toString()));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertEquals(sql, 8192L * 2 * Integer.BYTES, tracking.fullBytes.get());
                    Assert.assertEquals(sql, 4, tracking.selectedRows.get());
                    Assert.assertEquals(sql, 2, tracking.selectedFrames.get());
                }
            }
        });
    }

    @Test
    public void testParquetSymbolIndexDecodesOnlyMatchedRows() throws Exception {
        assertMemoryLeak(() -> {
            final ParquetReadCounts tracking = new ParquetReadCounts(temp.newFolder().getAbsolutePath());
            try (CairoEngine db = new CairoEngine(tracking); SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(db, 1)) {
                db.execute("create table t (ts timestamp, k symbol index, v int, s varchar) timestamp(ts) partition by day bypass wal", ctx);
                db.execute("insert into t select timestamp_sequence(0,1), case when x in (5,997,2133) then 'B' else 'A' end,"
                        + "x::int,lpad(x::varchar,128,'0') from long_sequence(8192)", ctx);
                db.execute("insert into t values('1970-01-02','A',9000,'active')", ctx);
                db.execute("alter table t convert partition to parquet list '1970-01-01'", ctx);
                ctx.setQueryEngine(QueryEngine.BATCH);
                for (boolean descending : new boolean[]{false, true}) {
                    final String sql = "select v,s from t where k='B' order by ts " + (descending ? "desc" : "asc");
                    tracking.clearCounts();
                    try (RecordCursorFactory factory = db.select(sql, ctx); RecordCursor cursor = factory.getCursor(ctx)) {
                        for (int id : descending ? new int[]{2133, 997, 5} : new int[]{5, 997, 2133}) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(id, cursor.getRecord().getInt(0));
                            Assert.assertEquals(id, Integer.parseInt(cursor.getRecord().getVarcharA(1).toString()));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertEquals(sql, 3, tracking.selectedRows.get());
                    Assert.assertEquals(sql, 1, tracking.selectedFrames.get());
                    Assert.assertEquals(sql, 0, tracking.fullBytes.get());
                }
            }
        });
    }

    @Test
    public void testPostingScanReleasesFrozenReaderAfterEarlyClose() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 12))::SYMBOL s, x::TIMESTAMP ts FROM long_sequence(100_000)), "
                    + "INDEX(s TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            context.changePageFrameSizes(1_000, 1_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT id FROM t WHERE s = 'k3'", context).getRecordCursorFactory()) {
                final AtomicReference<TableReader> borrowed = new AtomicReference<>();
                final ResourcePoolSupervisor<TableReader> previous = context.getReaderPoolSupervisor();
                context.setReaderPoolSupervisor(new ResourcePoolSupervisor<>() {
                    @Override
                    public void onResourceBorrowed(TableReader reader) {
                        borrowed.set(reader);
                    }

                    @Override
                    public void onResourceReturned(TableReader reader) {
                    }
                });
                final IndexReader posting;
                try (RecordCursor cursor = factory.getBaseFactory().getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(3, cursor.getRecord().getLong(0));
                    posting = borrowed.get().getIndexReader(0, 1, IndexReader.DIR_FORWARD);
                    Assert.assertTrue(posting.isFrozen());
                    try (TableWriter writer = engine.getWriter(borrowed.get().getTableToken(), "test")) {
                        final TableWriter.Row row = writer.newRow(100_011);
                        row.putLong(0, 100_011);
                        row.putSym(1, "k3");
                        row.append();
                        writer.commit();
                    }
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(15, cursor.getRecord().getLong(0));
                } finally {
                    context.setReaderPoolSupervisor(previous);
                }
                Assert.assertFalse(posting.isFrozen());
                try (RecordCursor cursor = factory.getCursor(context)) {
                    long expected = 3;
                    while (cursor.hasNext()) {
                        Assert.assertEquals(expected, cursor.getRecord().getLong(0));
                        expected += 12;
                    }
                    Assert.assertEquals(100_023, expected);
                }
                final LongList descIds = new LongList();
                for (long id = 100_011; id >= 3; id -= 12) {
                    if (id % 5 != 0) {
                        descIds.add(id);
                    }
                }
                final StringBuilder expectedTail = new StringBuilder("id\n");
                for (int i = descIds.size() - 3_000; i < descIds.size() - 17; i++) {
                    expectedTail.append(descIds.getQuick(i)).append('\n');
                }
                TestUtils.assertEquals(
                        expectedTail.toString(),
                        printBatch(compiler, context, "SELECT id FROM t WHERE s = 'k3' AND id % 5 <> 0 ORDER BY ts DESC LIMIT -3_000,-17")
                );
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPostingSelectionSurvivesProducerReadAhead() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("posting-read-ahead", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE p (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO p SELECT timestamp_sequence(0, 1), CASE x % 50 WHEN 1 THEN 'A' WHEN 2 THEN 'B' ELSE 'Z' END, x"
                    + " FROM long_sequence(800_000)", context);
            context.changePageFrameSizes(800_000, 800_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(compiler, "SELECT v FROM p WHERE k IN ('A','B')", context);
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertTrue(cursor.hasNext());
                awaitDriversParked(pool);
                final Record record = cursor.getRecord();
                for (int i = 0; i < 32_000; i++) {
                    Assert.assertEquals(50L * (i / 2) + 1 + i % 2, record.getLong(0));
                    Assert.assertEquals(i < 31_999, cursor.hasNext());
                }
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testPostingTimestampLimitCompletesEqualTimestampRuns() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING, id LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO t SELECT (x / 100_000 * 86_400_000_000L)::timestamp,"
                    + " CASE x % 100 WHEN 0 THEN 'A' WHEN 1 THEN 'B' ELSE 'Z' END, x FROM long_sequence(399_999)", context);
            context.changePageFrameSizes(40_000, 40_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                // The rows of a day have one time, so nothing defines their order: legacy returns those of a frame first to
                // last, and the batch engine reads the index backward. From the last day back the keys have 2_000 rows a day
                // and 1_999 on the first, so each LIMIT starts or ends within the rows of one time.
                final long[] endOfDay = {7_999, 6_000, 4_000, 2_000};
                final long[][] rows = {{0, 1}, {43, 67}, {0, 2_001}, {7_982, 7_999}};
                final String[] limits = {"1", "43, 67", "2_001", "-17"};
                context.setQueryEngine(QueryEngine.BATCH);
                for (int i = 0; i < 2 * limits.length; i++) {
                    final boolean hasTime = i >= limits.length;
                    final int limit = i % limits.length;
                    final String sql = "SELECT id" + (hasTime ? ", ts" : "") + " FROM t WHERE k IN ('A', 'B') ORDER BY ts DESC LIMIT " + limits[limit];
                    final StringSink plan = new StringSink();
                    TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                    TestUtils.assertContains(plan, "order: ts desc");
                    TestUtils.assertNotContains(plan, "Sort");
                    TestUtils.assertNotContains(plan, "Top K");
                    try (RecordCursorFactory factory = select(compiler, sql, context); RecordCursor cursor = factory.getCursor(context)) {
                        final Record record = cursor.getRecord();
                        final LongHashSet ids = new LongHashSet();
                        for (long row = rows[limit][0]; row < rows[limit][1]; row++) {
                            Assert.assertTrue(cursor.hasNext());
                            final long id = record.getLong(0);
                            final long day = id / 100_000;
                            Assert.assertTrue(sql + " returns " + id, id > 0 && id < 400_000 && id % 100 < 2 && ids.add(id));
                            if (hasTime) {
                                Assert.assertEquals(day * 86_400_000_000L, record.getTimestamp(1));
                            }
                            Assert.assertTrue(sql + " returns day " + day + " at " + row, row < endOfDay[(int) day] && (day == 3 || row >= endOfDay[(int) day + 1]));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testPrimitiveMathColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x, (x % 255 - 127)::byte b, " +
                    "(x % 65536 - 32768)::short s, nullif((x % 9 - 4)::int,3) i, nullif(x % 7 - 3,2) l, " +
                    "((x % 21 - 10) / 4.0)::float4 f, nullif((x % 21 - 10) / 4.0, 1.0) d " +
                    "from long_sequence(4103))");
            final String projections = "select x,abs(i),abs(l),abs(s),abs(b),abs(d),-b,-s,sign(b),sign(s),sign(i),sign(l),sign(f),sign(d),"
                    + "i%i,l%l,f%f,d%d,~i,~l,i&i,l&l,i|i,l|l,i^i,l^l,ceil(d),ceil(f),ceiling(d),ceiling(f),floor(d),floor(f),"
                    + "acos(d),asin(d),atan(d),atan2(d,f),sin(d),cos(d),tan(d),cot(d),degrees(d),radians(d),exp(d),"
                    + "ln(d),log(d),power(d,2.0),sqrt(d),round(d),round(d,i),round(d,0),round(d,-1),round_down(d,i),"
                    + "round_half_even(d,i),round_up(d,i),round_up(d,19) from t";
            final StringBuilder allExpected = new StringBuilder();
            final StringBuilder filteredDescExpected = new StringBuilder();
            for (int x = 1; x <= 4_103; x++) {
                appendPrimitiveMathRow(allExpected, x);
            }
            for (int x = 4_103; x >= 1; x--) {
                if (x % 3 != 0) {
                    appendPrimitiveMathRow(filteredDescExpected, x);
                }
            }
            assertBatchData(projections, allExpected.toString(), 55);
            assertBatchData(projections + " where x%3 <> 0 order by x desc", filteredDescExpected.toString(), 55);
            assertBatch("select abs(s) a from t where x=1", "a\n32767\n", null);
        });
    }

    @Test
    public void testPrimitiveRandomColumnGenerators() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(4103))");
            final String all = "select x,rnd_boolean(),rnd_byte(),rnd_byte(-12,78),rnd_char(),rnd_short(),rnd_short(-100,10),"
                    + "rnd_int(),rnd_int(-10000,32767,2),rnd_long(),rnd_long(-100000,230040,0),rnd_float(),rnd_float(3),"
                    + "rnd_double(),rnd_double(1),rnd_date(),rnd_date('1969-12-31'::date,'1970-02-12'::date,3),"
                    + "rnd_timestamp('1969-12-31'::timestamp_ns,'1970-02-12'::timestamp,2),"
                    + "rnd_timestamp_ns('1969-12-31'::timestamp,'1970-02-12'::timestamp_ns,1),"
                    + "rnd_ipv4(),rnd_ipv4('10.0.0.0/20',1) from rng";
            final long dateLo = MillisTimestampDriver.INSTANCE.parseFloorLiteral("1969-12-31");
            final long dateHi = MillisTimestampDriver.INSTANCE.parseFloorLiteral("1970-02-12");
            final long tsLo = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("1969-12-31");
            final long tsHi = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("1970-02-12");
            final long nsLo = NanosTimestampDriver.INSTANCE.parseFloorLiteral("1969-12-31");
            final long nsHi = NanosTimestampDriver.INSTANCE.parseFloorLiteral("1970-02-12");
            final long subnetAndBroadcast = Numbers.getBroadcastAddress("10.0.0.0/20");
            final int ipLo = (int) (subnetAndBroadcast >> 32);
            final int ipHi = (int) subnetAndBroadcast;

            final Rnd rndAll = new Rnd(42, 7);
            final StringSink expAll = new StringSink();
            for (int x = 1; x <= 4_103; x++) {
                appendPrimitiveRandomAllRow(expAll, x, rndAll, dateLo, dateHi, tsLo, tsHi, nsLo, nsHi, ipLo, ipHi);
            }
            assertBatchRandom(all, 42, 7, expAll.toString(), 21, rndAll.getSeed0(), rndAll.getSeed1());

            final Rnd rndSub = new Rnd(42, 7);
            final StringSink expSub = new StringSink();
            int subRows = 0;
            for (int x = 1; x <= 4_103 && subRows < 19; x++) {
                if (x % 3 == 1) {
                    appendPrimitiveRandomAllRow(expSub, x, rndSub, dateLo, dateHi, tsLo, tsHi, nsLo, nsHi, ipLo, ipHi);
                    subRows++;
                }
            }
            assertBatchRandom(all + " where x%3=1 limit 19", 42, 7, expSub.toString(), 21, rndSub.getSeed0(), rndSub.getSeed1());

            final Rnd rndCase = new Rnd(42, 7);
            final StringBuilder expCase = new StringBuilder();
            int keptCase = 0;
            for (int x = 1; x <= 4_103; x++) {
                if (x % 3 == 0 && rndCase.nextBoolean()) {
                    keptCase++;
                }
            }
            for (int i = 0, n = Math.min(37, keptCase); i < n; i++) {
                final int c0 = rndCase.nextBoolean() ? nextRndInt(rndCase, 7, 21, 1) : rndCase.nextShort();
                final int c1 = rndCase.nextInt();
                final long c2 = rndCase.nextLong();
                expCase.append(fmtInt(c0)).append('\t').append(fmtInt(c1)).append('\t').append(fmtLong(c2)).append('\n');
            }
            assertBatchRandom("select case when rnd_boolean() then rnd_int(7,21,1) else rnd_short() end,"
                            + " rnd_int(),rnd_long() from rng where x%3=0 and rnd_boolean() limit 37",
                    42, 7, expCase.toString(), 3, rndCase.getSeed0(), rndCase.getSeed1());

            final Rnd rndMemo = new Rnd(42, 7);
            final StringBuilder expMemo = new StringBuilder();
            for (int x = 1; x <= 42; x++) {
                final int r = rndMemo.nextInt();
                final int r2 = r == Numbers.INT_NULL ? Numbers.INT_NULL : r + r;
                final long l = rndMemo.nextLong();
                expMemo.append(fmtInt(r)).append('\t').append(fmtInt(r2)).append('\t').append(fmtLong(l)).append('\n');
            }
            assertBatchRandom("select rnd_int() r, r+r, rnd_long() from rng limit 42",
                    42, 7, expMemo.toString(), 3, rndMemo.getSeed0(), rndMemo.getSeed1());

            assertBatchFails("select rnd_int(7,7,0) from rng", "invalid range");
            assertBatchFails("select rnd_short(-1,-2) from rng", "invalid range");
            assertBatchFails("select rnd_float(-1) from rng", "invalid NaN rate");
            assertBatchFails("select rnd_long(0,2,-3) from rng", "invalid NULL rate");
            assertBatchFails("select rnd_ipv4('bad',0) from rng", "invalid argument");
        });
    }

    @Test
    public void testPrimitiveRandomDemandAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(4103))");
            final Rnd rng = new Rnd();
            final StringSink actual = new StringSink();
            sqlExecutionContext.setRandom(rng);
            final String[] queries = {
                    "select rnd_long(),rnd_int(1,7,2) from rng limit 0",
                    "select rnd_long(),rnd_int(1,7,2) from rng limit 3",
                    "select rnd_long() from rng where x%3=0 and rnd_boolean() limit 37",
                    "select case when x%2=0 then rnd_char() else 'z' end, rnd_long() from rng where x<32",
                    "select rnd_long(),case when x=7 then rnd_byte(-128,127) else rnd_byte() end,rnd_int() from rng"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    try (RecordCursorFactory batch = select(sql)) {
                        for (int seed : new int[]{17, 91}) {
                            final Rnd ref = new Rnd(seed, 7);
                            final StringBuilder expected = new StringBuilder();
                            switch (q) {
                                case 0 -> {
                                }
                                case 1 -> {
                                    for (int r = 0; r < 3; r++) {
                                        expected.append(fmtLong(ref.nextLong())).append('\t').append(fmtInt(nextRndInt(ref, 1, 7, 2))).append('\n');
                                    }
                                }
                                case 2 -> {
                                    int kept = 0;
                                    for (int x = 1; x <= 4_103; x++) {
                                        if (x % 3 == 0 && ref.nextBoolean()) {
                                            kept++;
                                        }
                                    }
                                    for (int i = 0, n = Math.min(37, kept); i < n; i++) {
                                        expected.append(fmtLong(ref.nextLong())).append('\n');
                                    }
                                }
                                case 3 -> {
                                    for (int x = 1; x < 32; x++) {
                                        final char c = x % 2 == 0 ? ref.nextChar() : 'z';
                                        expected.append(c).append('\t').append(fmtLong(ref.nextLong())).append('\n');
                                    }
                                }
                                case 4 -> {
                                    for (int x = 1; x <= 6; x++) {
                                        expected.append(fmtLong(ref.nextLong())).append('\t')
                                                .append(nextRndByte(ref, 20, 127)).append('\t')
                                                .append(fmtInt(ref.nextInt())).append('\n');
                                    }
                                    // Row 7 draws rnd_long(), then rnd.nextShort() inside rnd_byte(-128,127) before % 0 fails
                                    ref.nextLong();
                                    ref.nextShort();
                                    expected.append("error: java.lang.ArithmeticException: / by zero\n");
                                }
                                default -> throw new AssertionError(q);
                            }
                            final long expectedNext = ref.nextLong();
                            rng.reset(seed, 7);
                            printRowsBeforeError(batch, actual);
                            if (q == 4) {
                                TestUtils.assertContains(actual, "error: ");
                                Assert.assertEquals(7, occurrences(actual.toString(), "\n"));
                            }
                            TestUtils.assertEquals(sql, expected.toString(), actual);
                            Assert.assertEquals(sql, expectedNext, rng.nextLong());
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testProjectionReferencesToRandomValues() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "HOUR");
            final int[] aInts = new int[5_000];
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT a_int FROM all_types"); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    int idx = 0;
                    while (cursor.hasNext()) {
                        aInts[idx++] = rec.getInt(0);
                    }
                    Assert.assertEquals(5_000, idx);
                }
            });
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                // a later column reads the value the earlier column has in the same row
                final Rnd r1 = new Rnd(42, 7);
                final StringBuilder e1 = new StringBuilder();
                for (int i = 0; i < 5_000; i++) {
                    final int a = r1.nextInt();
                    final int b = a == Numbers.INT_NULL ? Numbers.INT_NULL : a + 1;
                    final long c = r1.nextLong();
                    final long d = c == Numbers.LONG_NULL ? Numbers.LONG_NULL : c * 2L;
                    final long e = (b == Numbers.INT_NULL || d == Numbers.LONG_NULL) ? Numbers.LONG_NULL : b + d;
                    e1.append(fmtInt(a)).append('\t').append(fmtInt(b)).append('\t').append(fmtInt(aInts[i])).append('\t')
                            .append(fmtLong(c)).append('\t').append(fmtLong(d)).append('\t').append(fmtLong(e)).append('\n');
                }
                assertBatchRandom("SELECT rnd_int() a, a + 1 b, a_int, rnd_long() c, c * 2 d, b + d e FROM all_types",
                        42, 7, e1.toString(), 6, r1.getSeed0(), r1.getSeed1());

                final Rnd r2 = new Rnd(42, 7);
                final StringBuilder e2 = new StringBuilder();
                for (int i = 0; i < 5_000; i++) {
                    final RndArray arr = nextRndDoubleArray(r2, 1, 2, 16, null);
                    final double f = arr.data.length > 0 ? arr.data[0] : Double.NaN;
                    arr.appendJson(e2);
                    e2.append('\t').append(fmtDouble(f)).append('\t').append(fmtDouble(f * 2.0)).append('\n');
                }
                assertBatchRandom("SELECT rnd_double_array(1, 2) arr, arr[1] f, f * 2 d FROM all_types",
                        42, 7, e2.toString(), 3, r2.getSeed0(), r2.getSeed1());

                final Rnd r3 = new Rnd(42, 7);
                final StringBuilder e3 = new StringBuilder();
                for (int i = 0; i < 5_000; i++) {
                    final String r = nextRndStr(r3, 1, 4, 1);
                    final String rr = r == null ? "" : r + r;
                    e3.append(r == null ? "" : r).append('\t').append(rr).append('\t').append(rr.length()).append('\n');
                }
                assertBatchRandom("SELECT rnd_str(1, 4, 1) r, r || r rr, length(rr) n FROM all_types",
                        42, 7, e3.toString(), 3, r3.getSeed0(), r3.getSeed1());

                final Rnd r4 = new Rnd(42, 7);
                final StringBuilder e4 = new StringBuilder();
                final String[] abc = {"a", "b", "c"};
                for (int i = 0; i < 5_000; i++) {
                    final String s = abc[r4.nextPositiveInt() % 3];
                    e4.append(s).append('\t').append(s).append("-\n");
                }
                assertBatchRandom("SELECT rnd_symbol('a', 'b', 'c') s, s || '-' t FROM all_types",
                        42, 7, e4.toString(), 2, r4.getSeed0(), r4.getSeed1());

                final Rnd r5 = new Rnd(42, 7);
                final StringBuilder e5 = new StringBuilder();
                for (int i = 0; i < 5_000; i++) {
                    final int a = r5.nextInt();
                    final int k = a == Numbers.INT_NULL ? Numbers.INT_NULL : a + 1;
                    e5.append(fmtInt(k)).append('\t').append(fmtInt(k)).append('\n');
                }
                assertBatchRandom("SELECT rnd_int() + 1 k, k FROM all_types",
                        42, 7, e5.toString(), 2, r5.getSeed0(), r5.getSeed1());

                // the stages above read the earlier column's value when they first read it
                final Rnd r6 = new Rnd(42, 7);
                final StringBuilder e6 = new StringBuilder();
                for (int i = 0; i < 5_000; i++) {
                    final int a = r6.nextInt();
                    final int b = a == Numbers.INT_NULL ? Numbers.INT_NULL : a % 10;
                    if (b != Numbers.INT_NULL && b > 2) {
                        e6.append(fmtInt(a)).append('\t').append(b).append('\t').append(fmtInt(aInts[i])).append('\n');
                    }
                }
                assertBatchRandom("SELECT * FROM (SELECT rnd_int() a, a % 10 b, a_int FROM all_types) WHERE b > 2",
                        42, 7, e6.toString(), 3, r6.getSeed0(), r6.getSeed1());

                final Rnd r7 = new Rnd(42, 7);
                final TreeMap<Integer, long[]> grp7 = new TreeMap<>();
                for (int i = 0; i < 5_000; i++) {
                    final int a = r7.nextInt();
                    final int b = a == Numbers.INT_NULL ? Numbers.INT_NULL : a % 4;
                    final long[] acc = grp7.computeIfAbsent(b, ignored -> new long[2]);
                    if (a != Numbers.INT_NULL) {
                        acc[0] += a;
                        acc[1]++;
                    }
                }
                final StringBuilder e7 = new StringBuilder();
                for (Map.Entry<Integer, long[]> entry : grp7.entrySet()) {
                    e7.append(fmtInt(entry.getKey())).append('\t')
                            .append(entry.getValue()[1] == 0 ? "null" : Long.toString(entry.getValue()[0])).append('\n');
                }
                assertBatchRandom("SELECT b, sum(a) s FROM (SELECT rnd_int() a, a % 4 b FROM all_types) ORDER BY b",
                        42, 7, e7.toString(), 2, r7.getSeed0(), r7.getSeed1());

                final Rnd r8 = new Rnd(42, 7);
                final StringBuilder e8 = new StringBuilder();
                for (int i = 0; i < 5_000; i++) {
                    if (aInts[i] != Numbers.INT_NULL && aInts[i] > 0) {
                        final int a = r8.nextInt();
                        final int x = a == Numbers.INT_NULL ? Numbers.INT_NULL : a + 1;
                        final int y = x == Numbers.INT_NULL ? Numbers.INT_NULL : x * 2;
                        e8.append(fmtInt(x)).append('\t').append(fmtInt(y)).append('\n');
                    }
                }
                assertBatchRandom("SELECT a + 1 x, x * 2 y FROM (SELECT rnd_int() a, a_int FROM all_types) WHERE a_int > 0",
                        42, 7, e8.toString(), 2, r8.getSeed0(), r8.getSeed1());
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testRandomArrayDecimalAndCycle() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(2061))");

            final Rnd r1 = new Rnd(42, 7);
            final StringSink e1 = new StringSink();
            for (int i = 0; i < 2_061; i++) {
                appendRndDecimal(r1, 2, 1, 3, e1);
                e1.put('\t');
                appendRndDecimal(r1, 4, 3, 3, e1);
                e1.put('\t');
                appendRndDecimal(r1, 9, 2, 3, e1);
                e1.put('\t');
                appendRndDecimal(r1, 17, 5, 3, e1);
                e1.put('\t');
                appendRndDecimal(r1, 36, 9, 3, e1);
                e1.put('\t');
                appendRndDecimal(r1, 72, 12, 3, e1);
                e1.put('\t').put(fmtLong(r1.nextLong())).put('\n');
            }
            assertBatchRandom("select rnd_decimal(2,1,3),rnd_decimal(4,3,3),rnd_decimal(9,2,3),"
                            + "rnd_decimal(17,5,3),rnd_decimal(36,9,3),rnd_decimal(72,12,3),rnd_long() from rng",
                    42, 7, e1.toString(), 7, r1.getSeed0(), r1.getSeed1());

            final Rnd r2 = new Rnd(42, 7);
            final StringBuilder e2 = new StringBuilder();
            final int[] fixed2x3 = {2, 3};
            for (int i = 0; i < 37; i++) {
                nextRndDoubleArray(r2, 1, 0, 16, null).appendJson(e2);
                e2.append('\t');
                nextRndDoubleArray(r2, 2, 3, 4, null).appendJson(e2);
                e2.append('\t');
                nextRndDoubleArray(r2, 2, 0, 0, fixed2x3).appendJson(e2);
                e2.append("\tnull\t").append(fmtLong(r2.nextLong())).append('\n');
            }
            assertBatchRandom("select rnd_double_array(1),rnd_double_array(2,3,4),rnd_double_array(2,0,0,2,3),"
                            + "rnd_double_array(0),rnd_long() from rng where x%2=0 limit 37",
                    42, 7, e2.toString(), 5, r2.getSeed0(), r2.getSeed1());

            final Rnd r3 = new Rnd(42, 7);
            final StringBuilder e3 = new StringBuilder();
            final StringSink decSink = new StringSink();
            final String[] cycle4 = {"a", "", "β", "a"};
            final int dec8Range = (int) Numbers.getMaxValue(8);
            for (int i = 0; i < 51; i++) {
                final double sum = nextRndDoubleArray(r3, 1, 2, 4, null).kahanSum();
                final double decD;
                if ((r3.nextInt() % 4) == 1) {
                    decD = Double.NaN;
                } else {
                    final int raw = r3.nextPositiveInt() % dec8Range;
                    decD = DecimalUtil.toDouble(decSink, raw, 2, 8);
                }
                e3.append(fmtDouble(sum)).append('\t').append(cycle4[i % 4]).append('\t')
                        .append(fmtDouble(decD)).append('\t').append(fmtLong(r3.nextLong())).append('\n');
            }
            assertBatchRandom("select array_sum(rnd_double_array(1,2,4)),list('a',null,'β','a'),"
                            + "rnd_decimal(8,2,3)::double,rnd_long() from rng limit 51",
                    42, 7, e3.toString(), 4, r3.getSeed0(), r3.getSeed1());

            final Rnd r4 = new Rnd(42, 7);
            final StringBuilder e4 = new StringBuilder();
            final String[] cycle3 = {"a", "", "β"};
            for (int i = 0; i < 29; i++) {
                final String s = cycle3[i % 3];
                e4.append(s).append('\t').append(s).append('\t').append(s).append('\n');
            }
            assertBatchRandom("select s,s,s::string from (select list('a',null,'β') s from rng) limit 29",
                    42, 7, e4.toString(), 3, r4.getSeed0(), r4.getSeed1());

            final Rnd r5 = new Rnd(42, 7);
            final StringBuilder e5 = new StringBuilder();
            for (int i = 0; i < 3; i++) {
                e5.append("false\t").append(fmtLong(r5.nextLong())).append('\n');
            }
            assertBatchRandom("select rnd_log(1,0.0),rnd_long() from rng limit 3",
                    42, 7, e5.toString(), 2, r5.getSeed0(), r5.getSeed1());

            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            final Rnd r6 = new Rnd(42, 7);
            final StringBuilder e6 = new StringBuilder();
            for (int i = 0; i < 3; i++) {
                r6.nextDouble();
                r6.nextString(25);
                e6.append("true\t").append(fmtLong(r6.nextLong())).append('\n');
            }
            assertBatchRandom("select rnd_log(1,0.0),rnd_long() from rng limit 3",
                    42, 7, e6.toString(), 2, r6.getSeed0(), r6.getSeed1());
        });
    }

    @Test
    public void testRandomArrayQuotaAndLogPermission() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory array = select("select count() from long_sequence(1) where array_sum(rnd_double_array(2,0,0,256,256)) > 0");
                 RecordCursorFactory log = select("select rnd_log(0,0.0) l from long_sequence(1)");
                 SqlExecutionContext denied = new SqlExecutionContextImpl(engine, 0).with(new AllowAllSecurityContext() {
                     @Override
                     public void authorizeSystemAdmin() {
                         throw CairoException.nonCritical().put("denied log generation");
                     }

                     @Override
                     protected SecurityContext newPrincipalContext(CharSequence principal) {
                         return this;
                     }
                 })) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024);
                try (RecordCursor cursor = array.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected the generated array to exceed the query memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                try (RecordCursor cursor = array.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                TestUtils.assertContains(outcome(log, denied), "denied log generation");
                Assert.assertEquals("l\ntrue\n", print(log));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRandomArrayRetainsConfiguredSubquery() throws Exception {
        assertMemoryLeak(() -> {
            final String array = "rnd_double_array(1, case when (select test_latched_counter() from long_sequence(1)) then 1 else 2 end, 0, 2)";
            final String projection = "dim_length(" + array + ",1)";
            for (String sql : new String[]{"select " + projection + " len from long_sequence(3)",
                    "select abs(" + projection + ") len from long_sequence(3)",
                    "select 2 len from long_sequence(3) where " + projection + "=2"}) {
                final AtomicInteger closes = new AtomicInteger();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public void onClose() {
                        closes.incrementAndGet();
                    }
                });
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    try (RecordCursorFactory factory = select(sql)) {
                        assertFactory("len\n2\n2\n2\n", factory);
                        assertFactory("len\n2\n2\n2\n", factory);
                    }
                    Assert.assertEquals(sql, 2, TestLatchedCounterFunctionFactory.getCount());
                    Assert.assertEquals(sql, 1, closes.get());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    @Test
    public void testRandomBinaryPayloadFollowsResultReads() throws Exception {
        assertMemoryLeak(() -> {
            final String input = "select rnd_bin(10,16000,3) b, rnd_long() v from long_sequence(1300,42,17)";
            final String filtered = "select b,v from (" + input + ") where v<0";
            bindVariableService.setLong(0, 10);
            final String[] queries = {
                    input,
                    input + " limit 2,12",
                    input + " limit -9",
                    filtered + " limit $1",
                    input + " union all " + input,
                    filtered + " union all " + input
            };
            final String[] expecteds = {
                    buildRandomBinaryConsumerExpected(1_300, false, false, 1_300),
                    buildRandomBinaryConsumerExpected(10, false, false, 10),
                    buildRandomBinaryConsumerExpected(9, false, false, 9),
                    buildRandomBinaryConsumerExpected(1_300, true, false, 10),
                    buildRandomBinaryConsumerExpected(1_300, false, true, 1_300),
                    buildRandomBinaryConsumerExpected(1_300, true, true, 1_300)
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int pass = 0; pass < 2; pass++) {
                            final StringSink values = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final ResultBatch batch = pass == 1 ? ResultBatch.of(cursor) : null;
                                if (pass == 1) {
                                    Assert.assertNotNull(batch);
                                }
                                final Record row = cursor.getRecord();
                                int index = 0;
                                while (batch == null ? cursor.hasNext() : batch.advanceRow()) {
                                    values.put(row.getLong(1)).put(',');
                                    if (index % 3 == 0) {
                                        values.put(row.getBinLen(0));
                                    } else if (index % 3 == 1) {
                                        final var value = row.getBin(0);
                                        if (value != null) {
                                            values.put(value.length()).put(',').put(value.byteAt(0)).put(',').put(value.byteAt(1));
                                        }
                                    }
                                    values.put('\n');
                                    index++;
                                }
                            }
                            TestUtils.assertEquals(sql + " pass=" + pass, expecteds[q], values);
                        }
                    }
                }
                bindVariableService.setLong(0, -10);
                try (RecordCursorFactory factory = select("select b,v from (" + input + ") where v<0 limit $1");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int i = 0; i < 10; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue(cursor.getRecord().getLong(1) < 0);
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRandomPredicatePerRowAndMatchedPair() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table six as (select x from long_sequence(6))");
            for (String sql : new String[]{
                    "select x from six where rnd_boolean()",
                    "select a.x from six a join six b on a.x = b.x and rnd_boolean()"
            }) {
                // one draw for each row, or pair, in order
                final Rnd expected = new Rnd(42, 7);
                final Rnd random = new Rnd(42, 7);
                sqlExecutionContext.setRandom(random);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (long x = 1; x <= 6; x++) {
                        if (expected.nextBoolean()) {
                            Assert.assertTrue(sql, cursor.hasNext());
                            Assert.assertEquals(sql, x, cursor.getRecord().getLong(0));
                        }
                    }
                    Assert.assertFalse(sql, cursor.hasNext());
                    Assert.assertEquals(sql, expected.getSeed0(), random.getSeed0());
                    Assert.assertEquals(sql, expected.getSeed1(), random.getSeed1());
                } finally {
                    sqlExecutionContext.setRandom(null);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testRandomSymbolKernelsAndDictionaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(4103))");
            final String sql = "select rnd_symbol(31,1,5,3) a, rnd_symbol('β',null,'猫','β') b,"
                    + "rnd_symbol_weighted('one',1.5,'two',2.5) c,rnd_symbol_zipf('zero','one','two',1.25) d,"
                    + "rnd_symbol_zipf(13,1.5) e from rng";
            final String[] listB = {"β", null, "猫", "β"};
            final String[] listC = {"one", "two"};
            final DoubleList cumC = buildWeightedCumulative(1.5, 2.5);
            final String[] listD = {"zero", "one", "two"};
            final DoubleList cumD = buildZipfCumulative(3, 1.25);
            final DoubleList cumE = buildZipfCumulative(13, 1.5);

            final Rnd r1 = new Rnd(42, 7);
            final String[] pool1 = buildRndPool(r1, 31, 1, 5);
            final StringBuilder e1 = new StringBuilder();
            for (int i = 0; i < 4_103; i++) {
                final String a = nextRndPoolSymbol(r1, pool1, 3);
                final String b = listB[r1.nextPositiveInt() % 4];
                final String c = listC[pickCumulative(cumC, r1)];
                final String d = listD[pickCumulative(cumD, r1)];
                final String e = "sym" + pickCumulative(cumE, r1);
                e1.append(a == null ? "" : a).append('\t')
                        .append(b == null ? "" : b).append('\t')
                        .append(c).append('\t').append(d).append('\t').append(e).append('\n');
            }
            assertBatchRandom(sql, 42, 7, e1.toString(), 5, r1.getSeed0(), r1.getSeed1());

            final Rnd r2 = new Rnd(42, 7);
            final String[] pool2 = buildRndPool(r2, 31, 1, 5);
            final StringBuilder e2 = new StringBuilder();
            for (int i = 0; i < 32; i++) {
                final String a = nextRndPoolSymbol(r2, pool2, 3);
                final String b = listB[r2.nextPositiveInt() % 4];
                final String c = listC[pickCumulative(cumC, r2)];
                final String d = listD[pickCumulative(cumD, r2)];
                final String e = "sym" + pickCumulative(cumE, r2);
                final long l = r2.nextLong();
                e2.append(a == null ? "" : a).append('\t').append(a == null ? "" : a).append('\t')
                        .append(b == null ? "" : b).append('\t')
                        .append(c).append('\t').append(d).append('\t').append(e).append('\t')
                        .append(fmtLong(l)).append('\n');
            }
            assertBatchRandom("select a,a,b,c,d,e,rnd_long() from (" + sql + ") limit 32",
                    42, 7, e2.toString(), 7, r2.getSeed0(), r2.getSeed1());

            final Rnd r3 = new Rnd(42, 7);
            final String[] pool3 = buildRndPool(r3, 12, 1, 4);
            final String[] list3 = {"ax", null, "β"};
            final DoubleList cum3 = buildZipfCumulative(12, 1.5);
            final StringBuilder e3 = new StringBuilder();
            for (int i = 0; i < 64; i++) {
                final String s0 = list3[r3.nextPositiveInt() % 3];
                final String s1 = nextRndPoolSymbol(r3, pool3, 1);
                final String s2 = "sym" + pickCumulative(cum3, r3);
                final long l = r3.nextLong();
                e3.append(s0 == null ? -1 : s0.length()).append('\t')
                        .append("XY".equals(s1)).append('\t')
                        .append(s2).append('\t').append(fmtLong(l)).append('\n');
            }
            assertBatchRandom("select length(rnd_symbol('ax',null,'β')),rnd_symbol(12,1,4,1)='XY',"
                            + "rnd_symbol_zipf(12,1.5)::string, rnd_long() from rng where x%2=1 limit 64",
                    42, 7, e3.toString(), 4, r3.getSeed0(), r3.getSeed1());

            final Rnd r4 = new Rnd(42, 7);
            final StringBuilder e4 = new StringBuilder();
            final String[] list4a = {"a", "b", null};
            final String[] list4b = {"b", "c", null};
            for (int i = 0; i < 5; i++) {
                final String s = list4a[r4.nextPositiveInt() % 3];
                e4.append(s == null ? "" : s).append('\n');
            }
            for (int i = 0; i < 10; i++) {
                final String s = list4b[r4.nextPositiveInt() % 3];
                e4.append(s == null ? "" : s).append('\n');
            }
            assertBatchRandom("select rnd_symbol('a','b',null) s from rng where x<=5 union all "
                            + "select rnd_symbol('b','c',null) from rng where x<=10",
                    42, 7, e4.toString(), 1, r4.getSeed0(), r4.getSeed1());

            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int run = 0; run < 2; run++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        final Record record = cursor.getRecord();
                        final SymbolTable[] tables = new SymbolTable[5];
                        for (int i = 0; i < tables.length; i++) {
                            tables[i] = cursor.getSymbolTable(i);
                            Assert.assertTrue(tables[i].supportsKeyValueAccess());
                        }
                        final SymbolTable clone = cursor.newSymbolTable(0);
                        final CharSequence held = clone.valueOf(0);
                        final String original = held.toString();
                        int rows = 0;
                        do {
                            for (int i = 0; i < tables.length; i++) {
                                final int key = record.getInt(i);
                                final CharSequence text = record.getSymA(i);
                                Assert.assertEquals(key == SymbolTable.VALUE_IS_NULL, text == null);
                                if (text != null) {
                                    TestUtils.assertEquals(text, tables[i].valueBOf(key));
                                }
                            }
                            rows++;
                        } while (cursor.hasNext());
                        TestUtils.assertEquals(original, held);
                        Assert.assertEquals(4103, rows);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRandomTextColumnGenerators() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(4103))");
            final String[] strList = {"ab", null, "猫"};
            final String[] vcList = {"β", null, "猫"};

            final Rnd r1 = new Rnd(42, 7);
            final String[] pool1 = buildRndPool(r1, 17, 2, 9);
            final StringBuilder e1 = new StringBuilder();
            for (int i = 0; i < 4_103; i++) {
                final String c0 = nextRndStr(r1, 3, 10, 0);
                final String c1 = nextRndStr(r1, 3, 3, 1);
                final String c2 = nextRndStr(r1, 0, 0, 0);
                final String c3 = nextRndStr(r1, 2, 9, 3);
                final String c4 = nextRndPoolStr(r1, pool1, 2);
                final String c5 = strList[r1.nextPositiveInt() % 3];
                final String c6 = nextRndVarchar(r1, 3, 10, 0);
                final String c7 = nextRndVarchar(r1, 4, 4, 1);
                final String c8 = nextRndVarchar(r1, 2, 9, 2);
                final String c9 = vcList[r1.nextPositiveInt() % 3];
                final long c10 = r1.nextLong();
                e1.append(c0 == null ? "" : c0).append('\t')
                        .append(c1 == null ? "" : c1).append('\t')
                        .append(c2 == null ? "" : c2).append('\t')
                        .append(c3 == null ? "" : c3).append('\t')
                        .append(c4 == null ? "" : c4).append('\t')
                        .append(c5 == null ? "" : c5).append('\t')
                        .append(c6 == null ? "" : c6).append('\t')
                        .append(c7 == null ? "" : c7).append('\t')
                        .append(c8 == null ? "" : c8).append('\t')
                        .append(c9 == null ? "" : c9).append('\t')
                        .append(fmtLong(c10)).append('\n');
            }
            assertBatchRandom("select rnd_str(),rnd_str(3,3,1),rnd_str(0,0,0),rnd_str(2,9,3),"
                            + "rnd_str(17,2,9,2),rnd_str('ab',null,'猫'),rnd_varchar(),rnd_varchar(4,4,1),"
                            + "rnd_varchar(2,9,2),rnd_varchar('β',null,'猫'),rnd_long() from rng",
                    42, 7, e1.toString(), 11, r1.getSeed0(), r1.getSeed1());

            final Rnd r2 = new Rnd(42, 7);
            final String[] pool2 = buildRndPool(r2, 4, 2, 6);
            final StringBuilder e2 = new StringBuilder();
            final IntList kept2Xs = new IntList();
            for (int x = 1; x <= 4_103; x++) {
                if (x % 3 == 0 && r2.nextBoolean()) {
                    kept2Xs.add(x);
                }
            }
            for (int i = 0, n = Math.min(51, kept2Xs.size()); i < n; i++) {
                final int x = kept2Xs.getQuick(i);
                final String c0 = x % 2 == 1 ? nextRndStr(r2, 1, 4, 0) : nextRndPoolStr(r2, pool2, 1);
                final String v1 = nextRndVarchar(r2, 2, 8, 2);
                final int c1 = v1 == null ? -1 : v1.codePointCount(0, v1.length());
                final String va = nextRndVarchar(r2, 1, 4, 1);
                final String vb = nextRndVarchar(r2, 1, 4, 1);
                final long c3 = r2.nextLong();
                e2.append(c0 == null ? "" : c0).append('\t').append(c1).append('\t')
                        .append(Objects.equals(va, vb)).append('\t').append(fmtLong(c3)).append('\n');
            }
            assertBatchRandom("select case when x%2=1 then rnd_str(1,4,0) else rnd_str(4,2,6,1) end,"
                            + "length(rnd_varchar(2,8,2)), rnd_varchar(1,4,1)=rnd_varchar(1,4,1),rnd_long() from rng "
                            + "where x%3=0 and rnd_boolean() limit 51",
                    42, 7, e2.toString(), 4, r2.getSeed0(), r2.getSeed1());

            final Rnd r3 = new Rnd(42, 7);
            final String[] pool3 = buildRndPool(r3, 7, 2, 8);
            final StringBuilder e3 = new StringBuilder();
            for (int i = 0; i < 29; i++) {
                final String s = nextRndPoolStr(r3, pool3, 0);
                final long l = r3.nextLong();
                e3.append(s == null ? "" : s).append("\ttrue\t").append(s == null ? "" : s).append('\t').append(fmtLong(l)).append('\n');
            }
            assertBatchRandom("select rnd_str(7,2,8,0) s, s=s, s, rnd_long() from rng where x%7=2 limit 29",
                    42, 7, e3.toString(), 4, r3.getSeed0(), r3.getSeed1());

            final Rnd r4 = new Rnd(42, 7);
            final StringSink e4 = new StringSink();
            for (int i = 0; i < 37; i++) {
                appendRndBinFormatted(r4, 32, 32, -1, e4);
                e4.put('\t');
                appendRndBinFormatted(r4, 3, 3, 0, e4);
                e4.put('\t');
                appendRndBinFormatted(r4, 2, 7, 3, e4);
                e4.put('\t').put(fmtLong(r4.nextLong())).put('\n');
            }
            assertBatchRandom("select rnd_bin(),rnd_bin(3,3,0),rnd_bin(2,7,3),rnd_long() from rng limit 37",
                    42, 7, e4.toString(), 4, r4.getSeed0(), r4.getSeed1());

            final Rnd r5 = new Rnd(42, 7);
            final StringBuilder e5 = new StringBuilder();
            for (int i = 0; i < 25; i++) {
                final long len = (r5.nextPositiveInt() % 2 == 1) ? -1L : 2L + r5.nextPositiveLong() % 7L;
                final byte[] b32 = new byte[32];
                for (int k = 0; k < 32; k++) {
                    b32[k] = r5.nextByte();
                }
                final long l = r5.nextLong();
                e5.append(len).append('\t').append(hexDigest("SHA-256", b32)).append('\t').append(fmtLong(l)).append('\n');
            }
            assertBatchRandom("select length(rnd_bin(2,8,1)),sha256(rnd_bin()),rnd_long() from rng where x%3=2 limit 25",
                    42, 7, e5.toString(), 3, r5.getSeed0(), r5.getSeed1());
        });
    }

    @Test
    public void testRandomWideColumnGenerators() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(2117))");
            final String[] singleValues = printBatch("select rnd_long256(1) v from rng limit 3").split("\n");
            Assert.assertEquals(4, singleValues.length);
            Assert.assertEquals(singleValues[1], singleValues[2]);
            Assert.assertEquals(singleValues[2], singleValues[3]);

            final Rnd r1 = new Rnd(42, 7);
            final StringSink e1 = new StringSink();
            for (int i = 0; i < 2_117; i++) {
                appendGeoHash(r1.nextGeoHash(5), 5, e1);
                e1.put('\t');
                appendGeoHash(r1.nextGeoHash(14), 14, e1);
                e1.put('\t');
                appendGeoHash(r1.nextGeoHash(20), 20, e1);
                e1.put('\t');
                appendGeoHash(r1.nextGeoHash(58), 58, e1);
                e1.put('\t').put(fmtLong(r1.nextLong())).put('\n');
            }
            assertBatchRandom("select rnd_geohash(5),rnd_geohash(14),rnd_geohash(20),rnd_geohash(58),rnd_long() from rng",
                    42, 7, e1.toString(), 5, r1.getSeed0(), r1.getSeed1());

            final Rnd r2 = new Rnd(42, 7);
            final long[][] pool2 = new long[5][4];
            for (int p = 0; p < 5; p++) {
                for (int w = 0; w < 4; w++) {
                    pool2[p][w] = r2.nextLong();
                }
            }
            final StringSink e2 = new StringSink();
            final Long256Impl l256 = new Long256Impl();
            for (int i = 0; i < 2_117; i++) {
                appendRndUuid(r2, -1, e2);
                e2.put('\t');
                appendRndUuid(r2, 2, e2);
                e2.put('\t');
                final long ivLo = r2.nextLong(1_999_999_000_000_000L);
                final long ivRange = r2.nextLong(199_999_000_000_000L);
                new Interval(ivLo, ivLo + ivRange).toSink(e2, ColumnType.INTERVAL_TIMESTAMP_MICRO);
                e2.put('\t');
                l256.fromRnd(r2);
                Numbers.appendLong256(l256, e2);
                e2.put('\t');
                final long[] picked = pool2[r2.nextPositiveInt() % 5];
                Numbers.appendLong256(picked[0], picked[1], picked[2], picked[3], e2);
                e2.put('\t').put(fmtLong(r2.nextLong())).put('\n');
            }
            assertBatchRandom("select rnd_uuid4(),rnd_uuid4(2),rnd_interval(),rnd_long256(),rnd_long256(5),rnd_long() from rng",
                    42, 7, e2.toString(), 6, r2.getSeed0(), r2.getSeed1());

            final Rnd r3 = new Rnd(42, 7);
            final long[][] pool3 = new long[2][4];
            for (int p = 0; p < 2; p++) {
                for (int w = 0; w < 4; w++) {
                    pool3[p][w] = r3.nextLong();
                }
            }
            final StringSink e3 = new StringSink();
            boolean u2IsNull = false;
            for (int i = 0; i < 37; i++) {
                // EqUuidFunctionFactory calls getLong128Hi before getLong128Lo on each side;
                // RndUuidCCFunctionFactory checks isNull in nextHigh and updates isNull in nextLow
                final long u1Hi = (r3.nextLong() & 0xFFFFFFFFFFFF0FFFL) | 0x0000000000004000L;
                final long u1Lo = (r3.nextLong() & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L;
                final long u2Hi = u2IsNull ? Numbers.LONG_NULL : (r3.nextLong() & 0xFFFFFFFFFFFF0FFFL) | 0x0000000000004000L;
                final long rawU2Lo = r3.nextLong();
                u2IsNull = (rawU2Lo % 3) == 1;
                final long u2Lo = u2IsNull ? Numbers.LONG_NULL : (rawU2Lo & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L;
                final boolean uEq = u1Hi == u2Hi && u1Lo == u2Lo;
                final long[] p3 = pool3[r3.nextPositiveInt() % 2];
                l256.fromRnd(r3);
                final boolean lEq = p3[0] == l256.getLong0() && p3[1] == l256.getLong1()
                        && p3[2] == l256.getLong2() && p3[3] == l256.getLong3();
                final long ivLo = r3.nextLong(1_999_999_000_000_000L);
                r3.nextLong(199_999_000_000_000L);
                final long l = r3.nextLong();
                e3.put(uEq).put('\t').put(lEq).put('\t');
                MicrosTimestampDriver.INSTANCE.append(e3, ivLo);
                e3.put('\t').put(fmtLong(l)).put('\n');
            }
            assertBatchRandom("select rnd_uuid4()=rnd_uuid4(2),rnd_long256(2)=rnd_long256(),"
                            + "interval_start(rnd_interval()),rnd_long() from rng where x%3=1 limit 37",
                    42, 7, e3.toString(), 4, r3.getSeed0(), r3.getSeed1());

            final Rnd r4 = new Rnd(42, 7);
            final StringSink e4 = new StringSink();
            for (int x = 1; x <= 71; x++) {
                appendRndUuid(r4, x % 2 == 0 ? 2 : -1, e4);
                e4.put('\t').put(fmtLong(r4.nextLong())).put('\n');
            }
            assertBatchRandom("select case when x%2=0 then rnd_uuid4(2) else rnd_uuid4() end,rnd_long() from rng limit 71",
                    42, 7, e4.toString(), 2, r4.getSeed0(), r4.getSeed1());
        });
    }

    @Test
    public void testReadParquetDecodesOnlySelectedPayload() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x::int id, lpad(x::varchar, 5, '0')::varchar payload from long_sequence(8192))");
            writeParquet(engine, "t", "sparse.parquet", 8192);
            final String sql = "select id, payload from read_parquet('sparse.parquet') where id = $1";
            bindVariableService.setInt(0, 4090);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L * 1024);
                for (int id : new int[]{4090, 31, 0}) {
                    bindVariableService.setInt(0, id);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        if (id > 0) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(id, cursor.getRecord().getInt(0));
                            TestUtils.assertEquals(id == 4090 ? "04090" : "00031", cursor.getRecord().getVarcharA(1));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReadParquetExternalSourceProperty() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(10, 0);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory external = select("SELECT a_symbol, count() FROM read_parquet('all.parquet') GROUP BY a_symbol");
                 RecordCursorFactory internal = select("SELECT a_symbol, count() FROM all_types GROUP BY a_symbol")) {
                Assert.assertTrue(external.usesExternalDataSource());
                Assert.assertFalse(internal.usesExternalDataSource());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReadParquetMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(3_000, 1_000);
            final String[] queries = {
                    "SELECT * FROM read_parquet('all.parquet')",
                    "SELECT a_symbol, a_varchar, a_int FROM read_parquet('all.parquet') WHERE a_int > 0",
                    "SELECT a_long + a_int s, upper(a_string) u FROM read_parquet('all.parquet') WHERE a_varchar IS NOT NULL",
                    "SELECT count(), sum(a_long), min(ts), max(a_double) FROM read_parquet('all.parquet')",
                    "SELECT a_symbol, count(), sum(a_int) FROM read_parquet('all.parquet') ORDER BY a_symbol",
                    "SELECT * FROM read_parquet('all.parquet') LIMIT 5",
                    "SELECT * FROM read_parquet('all.parquet') LIMIT -5",
                    "SELECT a_int, ts FROM read_parquet('all.parquet') LIMIT 995, 1_010",
                    "SELECT a_int, ts FROM read_parquet('all.parquet') ORDER BY a_int DESC, ts LIMIT 10",
                    "SELECT p.a_int, t.a_long FROM read_parquet('all.parquet') p JOIN all_types t ON p.ts = t.ts WHERE p.a_int > 990",
                    "SELECT a_int FROM read_parquet('all.parquet') WHERE a_int > 995 UNION ALL SELECT a_int FROM all_types WHERE a_int < -995",
                    "SELECT * FROM read_parquet('all.parquet') WHERE a_int = 7_777",
                    // a gate, which ends the input of its stage
                    "SELECT * FROM read_parquet('all.parquet') WHERE 1 = 2",
                    "SELECT a_int + 1 i FROM read_parquet('all.parquet') WHERE now() < '2000-01-01'"
            };
            // Ground truth computed against native all_types on QueryEngine.BATCH
            final String[] expecteds = new String[queries.length];
            for (int i = 0; i < queries.length; i++) {
                expecteds[i] = printBatch(queries[i].replace("read_parquet('all.parquet')", "all_types"));
            }
            Assert.assertEquals(3_001, occurrences(expecteds[0], "\n"));
            Assert.assertEquals(6, occurrences(expecteds[5], "\n"));
            Assert.assertEquals(6, occurrences(expecteds[6], "\n"));
            Assert.assertEquals(16, occurrences(expecteds[7], "\n"));
            Assert.assertEquals(11, occurrences(expecteds[8], "\n"));
            Assert.assertEquals(1, occurrences(expecteds[11], "\n"));
            Assert.assertEquals(1, occurrences(expecteds[12], "\n"));
            Assert.assertEquals("i\n", expecteds[13]);

            final String[] expectedTimestamps = {
                    "ts", null, null, null, null, "ts", "ts", "ts", null, null, null, "ts", "ts", null
            };
            final boolean wasParallel = sqlExecutionContext.isParallelReadParquetEnabled();
            try {
                for (boolean isParallel : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelReadParquetEnabled(isParallel);
                    for (int i = 0; i < queries.length; i++) {
                        assertBatch(queries[i], expecteds[i], expectedTimestamps[i]);
                    }
                }
            } finally {
                sqlExecutionContext.setParallelReadParquetEnabled(wasParallel);
            }
            assertBatchFails("SELECT * FROM read_parquet('missing.parquet')", "could not open");
        });
    }

    @Test
    public void testReadParquetParallel() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(20_000, "NONE"), context);
            writeParquet(engine, "all_types", "all.parquet", 1_000);
            for (String sql : new String[]{
                    "SELECT * FROM read_parquet('all.parquet')",
                    "SELECT a_symbol, a_varchar, a_long * 2 l FROM read_parquet('all.parquet') WHERE a_int % 3 = 0",
                    "SELECT count(), sum(a_long) FROM read_parquet('all.parquet') WHERE a_int > 0",
                    "SELECT a_int, ts FROM read_parquet('all.parquet') LIMIT 4_990, 5_010"
            }) {
                final String expected = printBatch(compiler, context, sql.replace("read_parquet('all.parquet')", "all_types"));
                TestUtils.assertEquals(sql, expected, printBatch(compiler, context, sql));
            }
        });
    }

    @Test
    public void testReadParquetPlan() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(10, 0);
            // the source reads only the columns of the query
            assertExplain("SELECT a_int, a_varchar FROM read_parquet('all.parquet') WHERE a_int > 0", """
                    -------------------------------------------------
                    | Id | Operation       | Table        | Workers |
                    -------------------------------------------------
                    |* 0 | Filter          |              |       1 |
                    |* 1 | └─Function Scan | read_parquet |       1 |
                    -------------------------------------------------
                    
                      0 - filter: a_int > 0
                      1 - path: 'all.parquet'
                          dictionary filter: a_int > 0
                    """);
            execute("DROP TABLE all_types");
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(10, "NONE"), context);
            writeParquet(engine, "all_types", "all.parquet", 0);
            final String expectedCount = printBatch(compiler, context, "SELECT count() FROM all_types WHERE a_int > 0");
            TestUtils.assertEquals(expectedCount, printBatch(compiler, context, "SELECT count() FROM read_parquet('all.parquet') WHERE a_int > 0"));
            final StringSink plan = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT count() FROM read_parquet('all.parquet') WHERE a_int > 0", plan);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            final String readMode = isExplicitRead()
                    ? "\n      read: " + (configuration.getBatchReadMode().isDirectIo() ? "direct_io" : "io")
                    : "";
            TestUtils.assertEquals("""
                    QUERY PLAN
                    -----------------------------------------------------------
                    | Id | Seg | Operation           | Table        | Workers |
                    -----------------------------------------------------------
                    |  0 | S0  | Group By            |              |       1 |
                    -----------------------------------------------------------
                    |  1 | S1  | └─Partial Group By  |              |       4 |
                    |* 2 | S1  |   └─Filter          |              |       4 |
                    |* 3 | S1  |     └─Function Scan | read_parquet |       4 |
                    -----------------------------------------------------------
                    
                      0 - values: [count()]
                      2 - filter: a_int > 0
                      3 - path: 'all.parquet'
                          dictionary filter: a_int > 0""" + readMode + """
                    
                    
                    Note
                      - operation 0 merges partial groups
                    """, plan);
        });
    }

    @Test
    public void testReadParquetReusedFactorySeesFileChanges() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(3_000, 1_000);
            final String[] queries = {
                    "SELECT * FROM read_parquet('all.parquet')",
                    "SELECT count(), sum(a_int) FROM read_parquet('all.parquet')"
            };
            final String expectedAll1 = printBatch("SELECT * FROM all_types");
            final String expectedAgg1 = printBatch("SELECT count(), sum(a_int) FROM all_types");
            final ObjList<RecordCursorFactory> batch = new ObjList<>();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : queries) {
                    batch.add(select(sql));
                }
                TestUtils.assertEquals(queries[0], expectedAll1, print(batch.getQuick(0)));
                TestUtils.assertEquals(queries[1], expectedAgg1, print(batch.getQuick(1)));
                // more rows of the same columns
                execute("CREATE TABLE more AS (SELECT * FROM all_types UNION ALL SELECT * FROM all_types)");
                writeParquet(engine, "more", "all.parquet", 2_500);
                final String expectedAll2 = printBatch("SELECT * FROM more");
                final String expectedAgg2 = printBatch("SELECT count(), sum(a_int) FROM more");
                TestUtils.assertEquals(queries[0], expectedAll2, print(batch.getQuick(0)));
                TestUtils.assertEquals(queries[1], expectedAgg2, print(batch.getQuick(1)));
                TestUtils.assertContains(outcome(batch.getQuick(1)), "6000\t");
                // other columns
                execute("CREATE TABLE other AS (SELECT a_long, ts FROM all_types)");
                writeParquet(engine, "other", "all.parquet", 0);
                for (int i = 0; i < queries.length; i++) {
                    // a failed open frees the file it opened, so another open finds none left over
                    final String failure1 = referenceOutOfDate(batch.getQuick(i));
                    final String failure2 = referenceOutOfDate(batch.getQuick(i));
                    TestUtils.assertContains(failure1, "all.parquet");
                    TestUtils.assertEquals(failure1, failure2);
                }
                Assert.assertTrue(Files.remove(Path.getThreadLocal(inputRoot).concat("all.parquet").$()));
                for (int i = 0; i < queries.length; i++) {
                    TestUtils.assertContains(outcome(batch.getQuick(i)), "could not open");
                }
            } finally {
                Misc.freeObjList(batch);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReadParquetUpdateExternalSourceProperty() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(10, 0);
            execute("CREATE TABLE dst (v INT, sym SYMBOL)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String template : new String[]{
                        "UPDATE dst SET v = s.a_int FROM (SELECT a_int FROM %s) s WHERE dst.v = s.a_int",
                        "UPDATE dst SET v = 1 WHERE sym IN (SELECT a_symbol FROM %s)",
                        "UPDATE dst SET v = 1 WHERE sym IN (SELECT sym FROM dst WHERE sym IN (SELECT a_symbol FROM %s))"
                }) {
                    for (String source : new String[]{"read_parquet('all.parquet')", "all_types"}) {
                        final String sql = template.formatted(source);
                        try (UpdateOperation update = compiler.compile(sql, sqlExecutionContext).getUpdateOperation()) {
                            Assert.assertEquals(sql, !source.equals("all_types"), update.getFactory().usesExternalDataSource());
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReadyGatherEvictsParkedPagesForLaterSegment() throws Exception {
        runParallel(4, (engine, compiler, context) ->
                BatchWhiteBoxVerifiers.verifyReadyGatherEvictsParkedPagesForLaterSegment(engine, context)
        );
    }

    @Test
    public void testReplaceIdentityKeepsSymbolDictionary() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table terms as (select x, case x%3 when 0 then 'z' when 1 then 'a' end::symbol s, "
                    + "rnd_uuid4() u from long_sequence(4097))");
            final String expression = "replace(s,'',u::string)";
            assertBatch("select " + expression + " v, count() n from terms group by v order by v", """
                    v\tn
                    \t1366
                    a\t1366
                    z\t1365
                    """, null);
            TestLatchedCounterFunctionFactory.reset(null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select " + expression + " v from terms "
                    + "where replace(s,'',test_latched_counter()::string) = 'a' order by x")) {
                Assert.assertEquals(ColumnType.SYMBOL, factory.getMetadata().getColumnType(0));
                for (int run = 0; run < 2; run++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final SymbolTable table = cursor.getSymbolTable(0);
                        final SymbolTable clone = cursor.newSymbolTable(0);
                        int n = 0;
                        while (cursor.hasNext()) {
                            final Record record = cursor.getRecord();
                            final int key = record.getInt(0);
                            TestUtils.assertEquals("a", record.getSymA(0));
                            TestUtils.assertEquals("a", table.valueOf(key));
                            TestUtils.assertEquals("a", clone.valueBOf(key));
                            n++;
                        }
                        Assert.assertEquals(1366, n);
                        Assert.assertEquals(0, TestLatchedCounterFunctionFactory.getCount());
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRetainedColumnKeepsQueryTrackerUntilLastRelease() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table retained as (select x from long_sequence(4096))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final ObjList<QuietCloseable> pins = new ObjList<>();
            try (RecordCursorFactory factory = select("select abs(x) from retained")) {
                final MemoryTracker first;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    first = sqlExecutionContext.getMemoryTracker();
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertEquals(ResultBatch.Status.READY, result.poll());
                    final ColumnView column = Objects.requireNonNull(result.denseColumn(0));
                    pins.add(Objects.requireNonNull(column.retainData()));
                    pins.add(Objects.requireNonNull(column.retainData()));
                }
                final long pinned = first.getUsed();
                Assert.assertTrue(pinned > 0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final MemoryTracker second = sqlExecutionContext.getMemoryTracker();
                    Assert.assertNotSame(first, second);
                    Assert.assertTrue(cursor.hasNext());
                    final long used = second.getUsed();
                    Assert.assertTrue(used > 0);
                    final QuietCloseable firstPin = pins.popLast();
                    firstPin.close();
                    firstPin.close();
                    Assert.assertEquals(pinned, first.getUsed());
                    final QuietCloseable last = pins.popLast();
                    CompletableFuture.runAsync(last::close).get();
                    Assert.assertEquals(0, first.getUsed());
                    Assert.assertEquals(used, second.getUsed());
                    try (MemoryTracker next = engine.getMemoryTrackerProvider().acquire(
                            sqlExecutionContext.getSecurityContext(), 3, MemoryTrackerWorkload.QUERY)) {
                        Assert.assertSame(first, next);
                    }
                }
            } finally {
                Misc.freeObjListAndClear(pins);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRowAccessParquetFramesPublishCopiesOfTheirRows() throws Exception {
        // each driving row joins three rows of each of 16 Parquet frames, so the drivers publish a batch per frame they
        // pass and move on while the ordered gather holds the batches: a frame's decoded storage takes the next frame
        // the reader decodes once four are decoded, so a batch reads a copy of the rows, never the storage
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT x::INT x FROM long_sequence(200))", context);
            engine.execute("CREATE TABLE r AS (SELECT x::INT y, ('value of row ' || x)::VARCHAR v, timestamp_sequence(0, 6_000_000) ts "
                    + "FROM long_sequence(10_200)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE r CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T16'", context);
            TestUtils.assertEquals("count\n16\n", printBatch(compiler, context, "SELECT count() FROM table_partitions('r') WHERE isParquet"));
            final String sql = "SELECT l.x, c.y, c.v FROM l LEFT JOIN r c ON c.y % 200 <= l.x % 200 AND c.y % 200 >= l.x % 200";
            final StringBuilder expected = new StringBuilder("x\ty\tv\n");
            for (int x = 1; x <= 200; x++) {
                for (int y = x; y <= 10_200; y += 200) {
                    expected.append(x).append('\t').append(y).append("\tvalue of row ").append(y).append('\n');
                }
            }
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                assertRowAccessBlockJoin(compiler, context, sql);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            TestUtils.assertEquals(sortedRuns(expected.toString(), 0), sortedRuns(printBatch(compiler, context, sql), 0));
        });
    }

    @Test
    public void testRunningFirstIgnoreReadsEachRowAtMostOnce() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x, ((x-1)%2)::INT k, x::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)");
            try {
                for (boolean keyed : new boolean[]{false, true}) {
                    final int partitions = keyed ? 2 : 1;
                    final String expected = keyed
                            ? "x\tresult\n1\t\n2\t\n3\t3\n4\t4\n5\t3\n6\t4\n"
                            : "x\tresult\n1\t\n2\t\n3\t3\n4\t3\n5\t3\n6\t3\n";
                    for (String frame : new String[]{"ROWS", "RANGE"}) {
                        final String window = " OVER (" + (keyed ? "PARTITION BY k " : "") + "ORDER BY ts " + frame + " UNBOUNDED PRECEDING)";
                        for (String type : new String[]{"DECIMAL(18,0)", "DECIMAL(24,0)", "DECIMAL(76,0)"}) {
                            final String value = "CASE WHEN x > 2 THEN x::" + type + " END";
                            final String template = "SELECT x,first_value($) IGNORE NULLS" + window + " result FROM w LIMIT 6";
                            assertBatch(template.replace("$", value), expected, null);
                            final String settled = template.replace("$", "CASE WHEN rnd_long(1,20,0)>0 AND test_latched_counter() THEN " + value + " END");
                            final Rnd random = new Rnd(421, 17);
                            sqlExecutionContext.setRandom(random);
                            TestLatchedCounterFunctionFactory.reset(null);
                            final StringSink ordinary = new StringSink();
                            Assert.assertEquals(settled, 0, pollFilterBatches(settled, new IntList(), ordinary));
                            TestUtils.assertEquals(settled, expected, ordinary);
                            Assert.assertTrue(settled, TestLatchedCounterFunctionFactory.getCount() <= 8);
                            for (int badRow : new int[]{5, 7}) {
                                final String text = "CASE WHEN x <= 2 THEN NULL WHEN x = " + badRow
                                        + " THEN 'bad_decimal' ELSE x::VARCHAR END";
                                final String check = template.replace("$", "(" + text + ")::" + type);
                                // no result takes the value that fails, so the running ordinal stops before reading it
                                assertBatch(check, expected, null);
                            }
                            for (int trigger : new int[]{2, 4, 5, 7}) {
                                final String guarded = "CASE WHEN test_latched_counter() AND (x <> " + trigger
                                        + " OR wait_wal_table('waiting')) THEN " + value + " END";
                                final String sql = template.replace("$", guarded);
                                execute("INSERT INTO waiting VALUES (" + trigger + ")");
                                TestLatchedCounterFunctionFactory.reset(null);
                                final StringSink actual = new StringSink();
                                final int waits = pollFilterBatches(sql, new IntList(), actual);
                                TestUtils.assertEquals(sql, expected, actual);
                                Assert.assertTrue(sql, waits == 1 || waits == 0 && trigger > 2 + partitions);
                                Assert.assertTrue(sql, TestLatchedCounterFunctionFactory.getCount() <= 8);
                                drainWalQueue();
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testScalarSubqueriesInAnyPositionRunInTheScanDrivers() throws Exception {
        // the drivers of a scan evaluate a filter that reads the value of a scalar sub-query, a DECIMAL of any width, a
        // BOOLEAN, or a value another type compares with, wherever the predicate reads it; the first of them reads the
        // sub-query, once an execution, and the others share its value
        final String[] decimals = {"d8", "d16", "d32", "d64", "d128", "d256"};
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE dq AS (SELECT x id, (x % 7)::INT k, x % 3 = 0 b, (x * 1_000_000)::TIMESTAMP t, "
                    + "CASE WHEN x % 11 != 0 THEN x % 90 END::DECIMAL(2, 0) d8, CASE WHEN x % 11 != 0 THEN (x % 900) / 10.0 END::DECIMAL(4, 1) d16, "
                    + "CASE WHEN x % 11 != 0 THEN x % 5_000 END::DECIMAL(9, 2) d32, CASE WHEN x % 11 != 0 THEN x - 3_000 END::DECIMAL(18, 3) d64, "
                    + "CASE WHEN x % 11 != 0 THEN x * 7 END::DECIMAL(38, 4) d128, CASE WHEN x % 11 != 0 THEN -x END::DECIMAL(76, 5) d256 "
                    + "FROM long_sequence(6_000))", context);
            writeParquet(engine, "dq", "dq.parquet", 512);
            context.changePageFrameSizes(512, 512);
            final ObjList<String> predicates = new ObjList<>();
            final ObjList<String> expectedOutputs = new ObjList<>();
            final BigDecimal[] decMin = new BigDecimal[decimals.length];
            final BigDecimal[] decMax = new BigDecimal[decimals.length];
            for (int d = 0; d < decimals.length; d++) {
                BigDecimal min = null;
                BigDecimal max = null;
                for (long id = 1; id < 40; id++) {
                    final BigDecimal v = dqDecimal(d, id);
                    if (v != null) {
                        min = min == null || v.compareTo(min) < 0 ? v : min;
                        max = max == null || v.compareTo(max) > 0 ? v : max;
                    }
                }
                decMin[d] = min;
                decMax[d] = max;
            }
            for (int d = 0; d < decimals.length; d++) {
                final String column = decimals[d];
                final int colIdx = d;
                final BigDecimal min = decMin[d];
                final BigDecimal max = decMax[d];
                final String value = "(SELECT max(" + column + ") FROM dq WHERE id < 40 AND test_latched_counter())";
                predicates.add("k = 3 AND " + column + " > " + value);
                expectedOutputs.add(evalDqCountSum(id -> {
                    final BigDecimal v = dqDecimal(colIdx, id);
                    return id % 7 == 3 && v != null && v.compareTo(max) > 0;
                }));
                predicates.add(value + " > " + column + " AND k = 3");
                expectedOutputs.add(evalDqCountSum(id -> {
                    final BigDecimal v = dqDecimal(colIdx, id);
                    return id % 7 == 3 && v != null && max.compareTo(v) > 0;
                }));
                predicates.add(column + " = " + value);
                expectedOutputs.add(evalDqCountSum(id -> {
                    final BigDecimal v = dqDecimal(colIdx, id);
                    return v != null && v.compareTo(max) == 0;
                }));
                predicates.add("NOT (" + column + " <= " + value + ")");
                expectedOutputs.add(evalDqCountSum(id -> {
                    final BigDecimal v = dqDecimal(colIdx, id);
                    return v == null || v.compareTo(max) > 0;
                }));
                predicates.add("k = 3 OR " + column + " != " + value);
                expectedOutputs.add(evalDqCountSum(id -> {
                    final BigDecimal v = dqDecimal(colIdx, id);
                    return id % 7 == 3 || v == null || v.compareTo(max) != 0;
                }));
                predicates.add(column + "::DECIMAL(76, 5) - " + value + " > 1");
                expectedOutputs.add(evalDqCountSum(id -> {
                    final BigDecimal v = dqDecimal(colIdx, id);
                    return v != null && v.subtract(max).compareTo(BigDecimal.ONE) > 0;
                }));
                predicates.add(column + " BETWEEN " + value.replace("max", "min") + " AND " + value);
                expectedOutputs.add(evalDqCountSum(id -> {
                    final BigDecimal v = dqDecimal(colIdx, id);
                    return v != null && v.compareTo(min) >= 0 && v.compareTo(max) <= 0;
                }));
                predicates.add("CASE WHEN k = 3 THEN " + column + " >= " + value + " ELSE b END");
                expectedOutputs.add(evalDqCountSum(id -> {
                    if (id % 7 == 3) {
                        final BigDecimal v = dqDecimal(colIdx, id);
                        return v != null && v.compareTo(max) >= 0;
                    }
                    return id % 3 == 0;
                }));
                // a sub-query whose value is NULL, and one that yields no row
                final String nullGt = evalDqCountSum(id -> false);
                final String nullGeEq = evalDqCountSum(id -> dqDecimal(colIdx, id) == null);
                final String nullNe = evalDqCountSum(id -> dqDecimal(colIdx, id) != null);
                for (String empty : new String[]{"(SELECT max(" + column + ") FROM dq WHERE id < 0 AND test_latched_counter())",
                        "(SELECT " + column + " FROM dq WHERE id = 11 AND test_latched_counter())",
                        "(SELECT " + column + " FROM dq WHERE id < 0 AND test_latched_counter())"}) {
                    predicates.add(column + " > " + empty);
                    expectedOutputs.add(nullGt);
                    predicates.add(column + " >= " + empty);
                    expectedOutputs.add(nullGeEq);
                    predicates.add(column + " = " + empty);
                    expectedOutputs.add(nullGeEq);
                    predicates.add(column + " != " + empty);
                    expectedOutputs.add(nullNe);
                }
            }
            final Object[][] boolCases = {
                    {"(SELECT b FROM dq WHERE id = 3 AND test_latched_counter())", true},
                    {"(SELECT b FROM dq WHERE id = 4 AND test_latched_counter())", false},
                    {"(SELECT b FROM dq WHERE id < 0 AND test_latched_counter())", false}
            };
            for (Object[] boolCase : boolCases) {
                final String value = (String) boolCase[0];
                final boolean bv = (boolean) boolCase[1];
                predicates.add("b = " + value);
                expectedOutputs.add(evalDqCountSum(id -> (id % 3 == 0) == bv));
                predicates.add("k = 3 AND (b OR " + value + ")");
                expectedOutputs.add(evalDqCountSum(id -> id % 7 == 3 && ((id % 3 == 0) || bv)));
                predicates.add("k = 3 AND NOT (b AND " + value + ")");
                expectedOutputs.add(evalDqCountSum(id -> id % 7 == 3 && !((id % 3 == 0) && bv)));
            }
            predicates.add("k = 3 OR id > (SELECT max(id) - 500 FROM dq WHERE test_latched_counter())");
            expectedOutputs.add(evalDqCountSum(id -> id % 7 == 3 || id > 5_500));
            predicates.add("(SELECT max(id) - 500 FROM dq WHERE test_latched_counter()) < id");
            expectedOutputs.add(evalDqCountSum(id -> id > 5_500));
            predicates.add("NOT (k + 0.5 < (SELECT 3.5 FROM long_sequence(1) WHERE test_latched_counter()))");
            expectedOutputs.add(evalDqCountSum(id -> (id % 7) + 0.5 >= 3.5));
            predicates.add("t BETWEEN (SELECT t FROM dq WHERE id = 700 AND test_latched_counter()) AND (SELECT t FROM dq WHERE id = 90 AND test_latched_counter())");
            expectedOutputs.add(evalDqCountSum(id -> id >= 90 && id <= 700));
            predicates.add("k = 3 AND t NOT BETWEEN '1970-01-01T00:00:01' AND (SELECT t FROM dq WHERE id = 90 AND test_latched_counter())");
            expectedOutputs.add(evalDqCountSum(id -> id % 7 == 3 && id > 90));
            // avg(d128) = sum(id * 7 for id % 11 != 0) / count(id % 11 != 0), rounded HALF_EVEN to scale 4
            BigDecimal d128Sum = BigDecimal.ZERO;
            long d128Count = 0;
            for (long id = 1; id <= 6_000; id++) {
                if (id % 11 != 0) {
                    d128Sum = d128Sum.add(BigDecimal.valueOf(id * 7L));
                    d128Count++;
                }
            }
            final BigDecimal d128Avg = d128Sum.divide(BigDecimal.valueOf(d128Count), 4, RoundingMode.HALF_EVEN);
            final String avgExpected = evalDqCountSum(id -> {
                final BigDecimal v = dqDecimal(4, id);
                return id % 7 == 3 && v != null && v.compareTo(d128Avg) > 0;
            });
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0)) {
                serial.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                for (String source : new String[]{"dq", "read_parquet('dq.parquet')"}) {
                    for (int i = 0, n = predicates.size(); i < n; i++) {
                        final String predicate = predicates.getQuick(i);
                        final String expected = expectedOutputs.getQuick(i);
                        final String sql = "SELECT count() c, sum(id) s FROM " + source + " WHERE " + predicate;
                        final String plan = explainBatch(compiler, context, sql).replaceAll(" +", " ");
                        final boolean isLiftedScalarJoin = predicate.contains(" - (SELECT")
                                || (predicate.contains(" BETWEEN ") && !predicate.startsWith("t ") && !predicate.contains(" t NOT BETWEEN "));
                        if (isLiftedScalarJoin) {
                            TestUtils.assertContains(sql, plan, "| 1 | S1 | └─Partial Group By | | 4 |");
                            TestUtils.assertContains(sql, plan, "└─Cross Join | | 4 |");
                            Assert.assertEquals(plan, 1, plan.split("Subquery #", -1).length);
                        } else {
                            TestUtils.assertContains(sql, plan, "| 1 | S1 | └─Partial Group By | | 4 |\n" + (source.equals("dq")
                                    ? "|* 2 | S1 | └─Table Scan | dq | 4 |" : "|* 2 | S1 | └─Filter | | 4 |"));
                            // the execution reads each sub-query once, in the first driver, and EXPLAIN shows the one read
                            Assert.assertEquals(plan, predicate.split("SELECT", -1).length, plan.split("Subquery #", -1).length);
                        }
                        TestUtils.assertNotContains(sql, plan, "serial order");
                        TestLatchedCounterFunctionFactory.reset(null);
                        Assert.assertEquals(sql, expected, printBatch(compiler, serial, sql));
                        final int reads = TestLatchedCounterFunctionFactory.getCount();
                        for (int run = 0; run < 2; run++) {
                            TestLatchedCounterFunctionFactory.reset(null);
                            Assert.assertEquals(sql, expected, printBatch(compiler, context, sql));
                            Assert.assertEquals(sql, reads, TestLatchedCounterFunctionFactory.getCount());
                        }
                    }
                    // a model of the rows a DECIMAL(9, 2) keeps against the largest of the first ones
                    long count = 0;
                    long sum = 0;
                    for (long id = 1; id <= 6_000; id++) {
                        if (id % 11 != 0 && id % 7 == 3 && id % 5_000 > 39) {
                            count++;
                            sum += id;
                        }
                    }
                    final String modeled = "SELECT count() c, sum(id) s FROM " + source + " WHERE k = 3 AND d32 > (SELECT max(d32) FROM dq WHERE id < 40)";
                    Assert.assertEquals(modeled, "c\ts\n" + count + "\t" + sum + "\n", printBatch(compiler, context, modeled));
                    // more than one row fails as the filter opens, at the sub-query, whichever drivers the execution builds first
                    for (String predicate : new String[]{"k = 3 AND d8 > (SELECT d8 FROM dq WHERE id < 3)", "(SELECT d256 FROM dq WHERE id < 3) = d256 OR k = 3",
                            "b = (SELECT b FROM dq WHERE id < 3)"}) {
                        final String failing = "SELECT count() c, sum(id) s FROM " + source + " WHERE " + predicate;
                        for (boolean isReversed : new boolean[]{false, true}) {
                            engine.getBatchTestHooks().setLaneOrderReversed(isReversed);
                            try {
                                printBatch(compiler, context, failing);
                                Assert.fail(failing);
                            } catch (SqlException | CairoException e) {
                                if (!isExplicitRead() || source.equals("dq")) {
                                    Assert.assertTrue(failing + ": " + e, e instanceof SqlException);
                                }
                                final FlyweightMessageContainer msg = (FlyweightMessageContainer) e;
                                Assert.assertEquals(failing, failing.indexOf("(SELECT") + 1, msg.getPosition());
                                TestUtils.assertEquals(failing, "scalar sub-query returned more than one row", msg.getFlyweightMessage());
                            }
                        }
                    }
                    engine.getBatchTestHooks().setLaneOrderReversed(true);
                    final String avgSql = "SELECT count() c, sum(id) s FROM " + source + " WHERE k = 3 AND d128 > (SELECT avg(d128) FROM dq)";
                    Assert.assertEquals(avgSql, avgExpected, printBatch(compiler, context, avgSql));
                    Assert.assertEquals(avgSql, avgExpected, printBatch(compiler, context, avgSql));
                    engine.getBatchTestHooks().setLaneOrderReversed(false);
                }
            } finally {
                engine.getBatchTestHooks().setLaneOrderReversed(false);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testScalarSubqueriesThatBoundIntervalsFilterInTheScanDrivers() throws Exception {
        // the scan's intervals read a sub-query that bounds a function of the timestamp, and the drivers of the scan filter
        // its rows by the value the intervals read, once an execution, whichever driver the execution builds first
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE it AS (SELECT x id, (x % 7)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(6_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            context.changePageFrameSizes(512, 512);
            final String lo = "(SELECT ts FROM it WHERE id = 903 AND test_latched_counter())";
            final String hi = "(SELECT ts FROM it WHERE id = 5_003 AND test_latched_counter())";
            // the predicate, then the first and the last id that satisfies it
            final Object[][] cases = {
                    {"dateadd('s', 3, ts) > " + lo, 901, 6_000, 1},
                    {"dateadd('s', 3, ts) >= " + lo, 900, 6_000, 1},
                    {"dateadd('s', 3, ts) < " + hi, 1, 4_999, 1},
                    {hi + " >= dateadd('s', 3, ts)", 1, 5_000, 1},
                    {"dateadd('s', 3, ts) BETWEEN " + lo + " AND " + hi, 900, 5_000, 2},
                    {"dateadd('s', 3, ts) BETWEEN " + hi + " AND " + lo, 900, 5_000, 2},
                    {"dateadd('s', 3, ts) > (SELECT ts FROM it WHERE id < 0 AND test_latched_counter())", 1, 0, 0}
            };
            try {
                for (Object[] row : cases) {
                    final String predicate = (String) row[0];
                    final int expectedReads = (int) row[3];
                    final String sql = "SELECT count() c, sum(id) s FROM it WHERE k = 3 AND " + predicate;
                    long count = 0;
                    long sum = 0;
                    for (int id = (int) row[1]; id <= (int) row[2]; id++) {
                        if (id % 7 == 3) {
                            count++;
                            sum += id;
                        }
                    }
                    final String expected = "c\ts\n" + count + "\t" + (count > 0 ? sum : "null") + "\n";
                    final String plan = explainBatch(compiler, context, sql).replaceAll(" +", " ");
                    TestUtils.assertContains(sql, plan, "|* 2 | S1 | └─Interval Scan | it | 4 |");
                    final int subqueries = predicate.split("SELECT", -1).length;
                    Assert.assertEquals(plan, subqueries, plan.split("Subquery #", -1).length);
                    for (boolean isReversed : new boolean[]{false, true}) {
                        engine.getBatchTestHooks().setLaneOrderReversed(isReversed);
                        TestLatchedCounterFunctionFactory.reset(null);
                        Assert.assertEquals(sql, expected, printBatch(compiler, context, sql));
                        Assert.assertEquals(sql, expectedReads, TestLatchedCounterFunctionFactory.getCount());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setLaneOrderReversed(false);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testScalarSubqueryConjunctionsRunInTheScanDrivers() throws Exception {
        // the drivers of a scan evaluate a filter that compares with a scalar sub-query, also as a conjunct of a larger
        // predicate and over the page frames of a table function, and read the value that one of them loads, once an
        // execution
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE sq AS (SELECT x id, (x % 7)::INT k FROM long_sequence(20_000))", context);
            writeParquet(engine, "sq", "sq.parquet", 512);
            context.changePageFrameSizes(512, 512);
            long count = 0;
            long sum = 0;
            for (long id = 9_001; id <= 20_000; id++) {
                if (id % 7 == 3) {
                    count++;
                    sum += id;
                }
            }
            final String expected = "c\ts\n" + count + "\t" + sum + "\n";
            final String subquery = "(SELECT x + 9_000 FROM long_sequence(1) WHERE test_latched_counter())";
            // the residual of a table's scan and the filter over a table function's scan
            final String[][] sources = {
                    {"sq", "|* 2 | S1  |   └─Table Scan            | sq            |       4 |"},
                    {"read_parquet('sq.parquet')", "|* 2 | S1  |   └─Filter                |               |       4 |"}
            };
            try {
                for (String[] source : sources) {
                    for (String predicate : new String[]{"k = 3 AND id > " + subquery, "id > " + subquery + " AND k = 3"}) {
                        final String sql = "SELECT count() c, sum(id) s FROM " + source[0] + " WHERE " + predicate;
                        final String plan = explainBatch(compiler, context, sql);
                        TestUtils.assertContains(sql, plan, "|  1 | S1  | └─Partial Group By        |               |       4 |\n" + source[1]);
                        // the first driver reads the sub-query, so the plan shows one read, whatever the number of drivers
                        TestUtils.assertContains(sql, plan, "Subquery #1 ");
                        TestUtils.assertNotContains(sql, plan, "Subquery #2");
                        TestUtils.assertContains(sql, plan, "2 - filter: " + predicate.replace("_", "").replace(subquery.replace("_", ""), "(subquery #1)"));
                        for (int execution = 0; execution < 2; execution++) {
                            TestLatchedCounterFunctionFactory.reset(null);
                            Assert.assertEquals(sql, expected, printBatch(compiler, context, sql));
                            Assert.assertEquals(sql, 1, TestLatchedCounterFunctionFactory.getCount());
                        }
                    }
                    // the drivers raise the error of the sub-query that one of them loads
                    final String failing = "SELECT count() c, sum(id) s FROM " + source[0] + " WHERE k = 3 AND id > (SELECT x FROM long_sequence(2))";
                    try {
                        printBatch(compiler, context, failing);
                        Assert.fail(failing);
                    } catch (SqlException | CairoException e) {
                        Assert.assertEquals(failing, "[" + (failing.indexOf("(SELECT") + 1) + "] scalar sub-query returned more than one row",
                                "[" + (e instanceof SqlException sql ? sql.getPosition() : ((CairoException) e).getPosition()) + "] " + e.getFlyweightMessage());
                    }
                    final String failingPlan = explainBatch(compiler, context, failing);
                    TestUtils.assertContains(failing, failingPlan, "2 - filter: k = 3 AND id > (subquery #1)");
                    TestUtils.assertContains(failing, failingPlan.replaceAll(" +", " "), source[1].replaceAll(" +", " "));
                }
                // the drivers of the scan find the buckets of a SAMPLE BY that aligns to its first observation too, which
                // one thread reads before they start; the filter of that read shares the sub-query's value with theirs
                engine.execute("CREATE TABLE sqt AS (SELECT x id, (x % 7)::INT k, timestamp_sequence('2024-01-01', 60_000_000L) ts"
                        + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                final String sampled = "SELECT ts, count() c, sum(id) s FROM sqt WHERE k = 3 AND id > " + subquery
                        + " SAMPLE BY 1d ALIGN TO FIRST OBSERVATION";
                final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
                final long dayMicros = 86_400_000_000L;
                final Map<Long, long[]> buckets = new TreeMap<>();
                long firstTs = Long.MIN_VALUE;
                for (long id = 9_002; id <= 20_000; id++) {
                    if (id % 7 == 3) {
                        final long ts = baseTs + (id - 1) * 60_000_000L;
                        if (firstTs == Long.MIN_VALUE) {
                            firstTs = ts;
                        }
                        final long bucket = firstTs + ((ts - firstTs) / dayMicros) * dayMicros;
                        final long[] agg = buckets.computeIfAbsent(bucket, ignored -> new long[2]);
                        agg[0]++;
                        agg[1] += id;
                    }
                }
                final StringSink sampledRows = new StringSink();
                sampledRows.put("ts\tc\ts\n");
                for (Map.Entry<Long, long[]> entry : buckets.entrySet()) {
                    MicrosTimestampDriver.INSTANCE.append(sampledRows, entry.getKey());
                    sampledRows.put('\t').put(entry.getValue()[0]).put('\t').put(entry.getValue()[1]).put('\n');
                }
                final String sampledPlan = explainBatch(compiler, context, sampled);
                TestUtils.assertContains(sampledPlan.replaceAll(" +", " "), "| 1 | S1 | └─Sample By | | 4 |\n|* 2 | S1 | └─Table Scan | sqt | 4 |");
                TestLatchedCounterFunctionFactory.reset(null);
                Assert.assertEquals(sampled, sampledRows.toString(), printBatch(compiler, context, sampled));
                Assert.assertEquals(sampled, 1, TestLatchedCounterFunctionFactory.getCount());
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testScalarSubquerySharesOuterTableSnapshot() throws Exception {
        assertTableSnapshot("SELECT a.x v FROM t a WHERE a.x != (SELECT max(b.x) FROM t b)", "v\n", "v\n1\n");
    }

    @Test
    public void testScanDirectionMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            final Object[][] cases = {
                    {"SELECT a, ts FROM t", 1, RecordCursorFactory.SCAN_DIRECTION_FORWARD},
                    {"SELECT ts, count() c FROM t SAMPLE BY 1h", 0, RecordCursorFactory.SCAN_DIRECTION_FORWARD},
                    {"SELECT ts, count() c FROM t SAMPLE BY 1h ORDER BY ts DESC", 0, RecordCursorFactory.SCAN_DIRECTION_BACKWARD},
                    {"SELECT ts, count() c FROM t SAMPLE BY 1h ORDER BY ts DESC LIMIT 2", 0, RecordCursorFactory.SCAN_DIRECTION_BACKWARD},
                    {"SELECT a FROM t ORDER BY a DESC", -1, RecordCursorFactory.SCAN_DIRECTION_OTHER},
                    {"SELECT a, count() c FROM t", -1, RecordCursorFactory.SCAN_DIRECTION_OTHER}
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (Object[] c : cases) {
                    final String sql = (String) c[0];
                    final int expectedTs = (int) c[1];
                    final int expectedDir = (int) c[2];
                    try (RecordCursorFactory factory = select(sql)) {
                        Assert.assertEquals(sql, expectedTs, factory.getMetadata().getTimestampIndex());
                        if (expectedTs >= 0) {
                            Assert.assertEquals(sql, expectedDir, factory.getScanDirection());
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testScanLocalCandidatesBoundPayloadAndRebind() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-top-k", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("create table top_scan as (select x, case when x % 9 = 0 then null else (x % 13)::int end k, "
                    + "lpad(x::varchar, 2048, 'z') v from long_sequence(20000))", context);
            context.changePageFrameSizes(64, 128);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                // explicit reads leave the candidates the windows they were read into, where mapped pages keep the payload
                // in place: rows of top_scan, which the windows of reads of all of it hold
                final long limit = explicitReadLimit(engine, "top_scan", 2L * 1024 * 1024, 4);
                final int[] filtered = new int[16_000];
                int fLen = 0;
                for (int x = 1; x <= 20_000; x++) {
                    if (x % 5 != 1) {
                        filtered[fLen++] = x;
                    }
                }
                for (String order : new String[]{"k asc", "k desc", "x desc"}) {
                    final Integer[] sorted = new Integer[fLen];
                    for (int i = 0; i < fLen; i++) {
                        sorted[i] = filtered[i];
                    }
                    Arrays.sort(sorted, topScanComparator(order));
                    final String sql = "select * from top_scan where x % 5 != 1 order by " + order + " limit $1,$2";
                    assertBatchSortRebindings(compiler, context, sql, sorted, true,
                            new long[][]{{4, 21}, {-21, -4}, {0, 0}, {21, 4}}, limit);
                }
                final Integer[] all = new Integer[20_000];
                for (int i = 0; i < 20_000; i++) {
                    all[i] = i + 1;
                }
                Arrays.sort(all, topScanComparator("k asc"));
                assertBatchSortRebindings(compiler, context, "select x,k from top_scan order by k limit $1,$2", all, false,
                        new long[][]{{17, 4100}, {2, -5}, {2045, 2048}, {-2048, -2045}, {-4100, -4080}, {7, 13}}, 0);
            } finally {
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testScanRowsPassThroughRowPreservingOperators() throws Exception {
        // the operators between a scan and the consumers that read its row ids pass the ids on through the view
        // operations they make their rows with, and code nothing of their own for them: a filter, a projection that
        // computes a column, and a LIMIT, under a sort and a Top K that rank equal keys by row id over a backward scan,
        // the latest rows of an ASOF JOIN, LATEST ON, and the first and last values of a parallel GROUP BY and SAMPLE BY
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 7)::INT k, rpad((x % 11)::VARCHAR, 12, '.')::VARCHAR v, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE m AS (
                        SELECT x id, (x % 7)::INT k, (x * 3_000_000 + 1)::TIMESTAMP ts FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String[] operators = {
                    "SELECT * FROM %s WHERE id %% 3 <> 0",
                    "SELECT id, k, v, ts, id * 2 d FROM %s",
                    "SELECT * FROM %s LIMIT 15_000"
            };
            for (int i = 0; i < operators.length; i++) {
                final String forward = String.format(operators[i], "t");
                final int maxId = i == 2 ? 15_000 : 20_000;
                final boolean skipMod3 = i == 0;
                if (i < 2) {
                    // over a LIMIT of a backward scan the tie order differs from legacy's on the base branch as well
                    final String backward = String.format(operators[i], "(SELECT * FROM t ORDER BY ts DESC)");
                    final StringBuilder sortAll = new StringBuilder("id\tk\n");
                    final StringBuilder sortTop = new StringBuilder("id\tk\n");
                    final StringBuilder sortBot = new StringBuilder("id\tk\n");
                    final IntList ordered = new IntList();
                    for (int k = 0; k < 7; k++) {
                        for (int id = 1; id <= 20_000; id++) {
                            if (id % 7 == k && (!skipMod3 || id % 3 != 0)) {
                                ordered.add(id);
                                sortAll.append(id).append('\t').append(k).append('\n');
                            }
                        }
                    }
                    for (int idx = 0; idx < 10; idx++) {
                        final int id = ordered.getQuick(idx);
                        sortTop.append(id).append('\t').append(id % 7).append('\n');
                    }
                    for (int idx = ordered.size() - 10; idx < ordered.size(); idx++) {
                        final int id = ordered.getQuick(idx);
                        sortBot.append(id).append('\t').append(id % 7).append('\n');
                    }
                    assertBatchParallelTwice(compiler, context, "SELECT id, k FROM (" + backward + ") ORDER BY k", sortAll.toString());
                    assertBatchParallelTwice(compiler, context, "SELECT id, k FROM (" + backward + ") ORDER BY k LIMIT 10", sortTop.toString());
                    assertBatchParallelTwice(compiler, context, "SELECT id, k FROM (" + backward + ") ORDER BY k LIMIT -10", sortBot.toString());
                }
                final StringBuilder asof = new StringBuilder("id\tid1\tv\n");
                for (int mid = 1; mid <= 5_000; mid++) {
                    final int mk = mid % 7;
                    int sid = Math.min(maxId, 3 * mid);
                    int rem = (sid - mk) % 7;
                    if (rem < 0) {
                        rem += 7;
                    }
                    sid -= rem;
                    while (sid >= 1 && skipMod3 && sid % 3 == 0) {
                        sid -= 7;
                    }
                    asof.append(mid).append('\t');
                    if (sid >= 1) {
                        asof.append(sid).append('\t').append(rpadMod11(sid));
                    } else {
                        asof.append("null\t");
                    }
                    asof.append('\n');
                }
                assertBatchParallelTwice(compiler, context, "SELECT m.id, s.id, s.v FROM m ASOF JOIN (" + forward + ") s ON (k)", asof.toString());

                final StringBuilder latest = new StringBuilder("id\tk\tv\n");
                final StringBuilder groupBy = new StringBuilder("k\tfirst\tlast\tfirst1\tlast1\n");
                for (int k = 0; k < 7; k++) {
                    int firstId = -1;
                    int lastId = -1;
                    for (int id = 1; id <= maxId; id++) {
                        if (id % 7 == k && (!skipMod3 || id % 3 != 0)) {
                            if (firstId < 0) {
                                firstId = id;
                            }
                            lastId = id;
                        }
                    }
                    latest.append(lastId).append('\t').append(k).append('\t').append(rpadMod11(lastId)).append('\n');
                    groupBy.append(k).append('\t').append(firstId).append('\t').append(lastId).append('\t')
                            .append(rpadMod11(firstId)).append('\t').append(rpadMod11(lastId)).append('\n');
                }
                assertBatchParallelTwice(compiler, context, "SELECT id, k, v FROM (" + forward + ") LATEST ON ts PARTITION BY k ORDER BY k", latest.toString());
                assertBatchParallelTwice(compiler, context, "SELECT k, first(id), last(id), first(v), last(v) FROM (" + forward + ") GROUP BY k ORDER BY k", groupBy.toString());

                final Map<Long, int[]> hourBounds = new TreeMap<>();
                for (int id = 1; id <= maxId; id++) {
                    if (skipMod3 && id % 3 == 0) {
                        continue;
                    }
                    final long bucket = ((id * 1_000_000L) / 3_600_000_000L) * 3_600_000_000L;
                    final int[] bounds = hourBounds.get(bucket);
                    if (bounds == null) {
                        hourBounds.put(bucket, new int[]{id, id});
                    } else {
                        bounds[1] = id;
                    }
                }
                final StringSink sampleBy = new StringSink();
                sampleBy.put("ts\tfirst\tlast\n");
                for (Map.Entry<Long, int[]> entry : hourBounds.entrySet()) {
                    MicrosTimestampDriver.INSTANCE.append(sampleBy, entry.getKey());
                    sampleBy.put('\t').put(entry.getValue()[0]).put('\t').put(rpadMod11(entry.getValue()[1])).put('\n');
                }
                assertBatchParallelTwice(compiler, context, "SELECT ts, first(id), last(v) FROM (" + forward + ") SAMPLE BY 1h", sampleBy.toString());
            }
        });
    }

    @Test
    public void testScanRowsSortPublishesNativePagesWithTheScanSnapshot() throws Exception {
        // a sort that keeps scan row ids reads the native pages of the rows it emits with the owner of the scan's
        // snapshot, as the scan's own batches carry it, and copies none of their VARCHAR values: the outer sort, whose
        // input is no scan, copies those of its 3_000 rows. Over explicit reads, which keep no pages, the inner sort copies
        // v too, whose 40-byte values a read-back would read at a cost above their bytes, see
        // IoRetainedRows.LOCATED_MIN_WIDTH, its 5_000 candidates
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, rnd_long() r, rpad(x::VARCHAR, 40, '.')::VARCHAR v FROM long_sequence(5_000))");
            final List<long[]> rows = new ArrayList<>(5_000);
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT id, r FROM t");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    while (cursor.hasNext()) {
                        rows.add(new long[]{rec.getLong(0), rec.getLong(1)});
                    }
                }
            });
            rows.sort(Comparator.comparingLong((long[] a) -> a[1]).thenComparingLong(a -> a[0]));
            final List<long[]> kept = new ArrayList<>(rows.subList(0, 3_000));
            kept.sort(Comparator.comparingLong((long[] a) -> a[0]).reversed());
            final StringBuilder expected = new StringBuilder("id\tv\n");
            for (long[] row : kept) {
                final String idStr = Long.toString(row[0]);
                expected.append(idStr).append('\t').append(idStr).append(".".repeat(40 - idStr.length())).append('\n');
            }
            final String sql = "SELECT id, v FROM (SELECT id, r, v FROM t ORDER BY r LIMIT 3_000) ORDER BY id DESC";
            assertBatch(sql, expected.toString(), null);
            Assert.assertEquals(columnBytes(engine, "t", "v") / 5_000 * (isExplicitRead() ? 8_000 : 3_000), retainedCopyBytes(sql));
        });
    }

    @Test
    public void testSelectedAndRenamedColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1, 'x'), ('2024-01-02T00:00:00.000000Z', 2, 'y')");
            assertBatch(
                    "SELECT * FROM t",
                    """
                            ts\ta\ts
                            2024-01-01T00:00:00.000000Z\t1\tx
                            2024-01-02T00:00:00.000000Z\t2\ty
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT s, a, ts FROM t",
                    """
                            s\ta\tts
                            x\t1\t2024-01-01T00:00:00.000000Z
                            y\t2\t2024-01-02T00:00:00.000000Z
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT s AS sym, a, ts AS t2, a AS b FROM t",
                    """
                            sym\ta\tt2\tb
                            x\t1\t2024-01-01T00:00:00.000000Z\t1
                            y\t2\t2024-01-02T00:00:00.000000Z\t2
                            """,
                    "t2"
            );
        });
    }

    @Test
    public void testSleepDefersNestedOpenAndRetiresCancelledTimer() throws Exception {
        assertMemoryLeak(() -> {
            final IntList calls = new IntList();
            final ObjList<Function> args = new ObjList<>();
            args.add(new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    calls.add(1);
                    return calls.size() <= 2 ? 0.02 : 0;
                }
            });
            final IntList indexes = IntList.createWithValues(0);
            final SleepFunctionFactory sleep = new SleepFunctionFactory();
            final BatchSource left = ((BatchSourceProvider) sleep.newInstance(0, args, indexes, configuration, sqlExecutionContext)
                    .getRecordCursorFactory()).newBatchSource(indexes);
            final BatchSource right = ((BatchSourceProvider) sleep.newInstance(0, args, indexes, configuration, sqlExecutionContext)
                    .getRecordCursorFactory()).newBatchSource(indexes);
            setCurrentMicros(1_000);
            try (BatchPipeline pipeline = new BatchPipeline(new BatchUnionAllSource(new ObjList<>(left, right)), new ObjList<>());
                 BatchRecord record = new BatchRecord()) {
                final BatchOpen cancelled = new BatchOpen(sqlExecutionContext);
                pipeline.beginOpen(cancelled);
                Assert.assertTrue(cancelled.isPending());
                Assert.assertEquals(1, calls.size());
                // the open holds the wait of the timer, which registers once its consumer arms it
                Assert.assertEquals(0, engine.getTimerShards().size());
                CairoException.rethrowCleanupFailure(pipeline.release(null));
                cancelled.close();
                Assert.assertFalse(cancelled.isPending());
                Assert.assertEquals(0, engine.getTimerShards().size());

                final BatchOpen reopened = new BatchOpen(sqlExecutionContext);
                pipeline.beginOpen(reopened);
                Assert.assertTrue(reopened.isPending());
                Assert.assertEquals(2, calls.size());
                setCurrentMicros(85_000);
                // without a consumer that parks, the open waits in place for the deadline, then opens the second branch
                reopened.finish();
                Assert.assertFalse(reopened.isPending());
                Assert.assertEquals(0, engine.getTimerShards().size());
                Assert.assertEquals(3, calls.size());
                setCurrentMicros(95_000);
                for (int i = 0; i < 2; i++) {
                    record.of(pipeline.next());
                    Assert.assertEquals(85_000, record.getTimestamp(0));
                }
                Assert.assertNull(pipeline.next());
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStreamedWaitingRunningOrdinalsReadEachRowAtMostOnce() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x, ((x-1)%2)::INT k, x::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)");
            for (String key : new String[]{"", "PARTITION BY k ", "PARTITION BY (x-1)%2 "}) {
                final int partitions = key.isEmpty() ? 1 : 2;
                for (String frame : new String[]{"ROWS", "RANGE"}) {
                    final String window = " OVER (" + key + "ORDER BY ts " + frame + " UNBOUNDED PRECEDING)";
                    for (String call : new String[]{"first_value($)", "nth_value($,2)"}) {
                        final boolean nth = call.startsWith("nth_value");
                        final String value = nth ? "x::DECIMAL(24,2)" : "x";
                        final String template = "SELECT x," + call + window + " result FROM w LIMIT 6";
                        final String expected;
                        if (nth) {
                            expected = partitions == 1
                                    ? "x\tresult\n1\t\n2\t2.00\n3\t2.00\n4\t2.00\n5\t2.00\n6\t2.00\n"
                                    : "x\tresult\n1\t\n2\t\n3\t3.00\n4\t4.00\n5\t3.00\n6\t4.00\n";
                        } else {
                            expected = partitions == 1
                                    ? "x\tresult\n1\t1\n2\t1\n3\t1\n4\t1\n5\t1\n6\t1\n"
                                    : "x\tresult\n1\t1\n2\t2\n3\t1\n4\t2\n5\t1\n6\t2\n";
                        }
                        assertBatch(template.replace("$", value), expected, null);
                        for (int trigger : new int[]{1, 2, 3, 4, 5, 8}) {
                            final String guarded = "CASE WHEN test_latched_counter() AND (x <> " + trigger
                                    + " OR wait_wal_table('waiting')) THEN " + value + " END";
                            final String sql = template.replace("$", guarded);
                            final boolean selected = nth ? trigger > partitions && trigger <= 2 * partitions : trigger <= partitions;
                            execute("INSERT INTO waiting VALUES (" + trigger + ")");
                            TestLatchedCounterFunctionFactory.reset(null);
                            final StringSink actual = new StringSink();
                            final int waits = pollFilterBatches(sql, new IntList(), actual);
                            Assert.assertTrue(sql, waits == 1 || waits == 0 && !selected);
                            TestUtils.assertEquals(sql, expected, actual);
                            Assert.assertTrue(sql, TestLatchedCounterFunctionFactory.getCount() <= 8);
                            drainWalQueue();
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testSubnetColumnComparisons() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table subnets (ip ipv4, s string, v varchar)");
            execute("insert into subnets values ('10.0.0.1','10.0.0.0/8','10.0.0.0/8'), "
                    + "('10.0.0.1','10.0.0.1','10.0.0.1/32'), ('128.0.0.1','0.0.0.0/0','0.0.0.0/0'), "
                    + "(null,'bad/200','bad/200'), (null,null,null)");
            assertBatchData("select ip<<s, ip<<=s, ip<<v, ip<<=v, s>>ip, v>>ip, "
                            + "s>>=ip, v>>=ip, ip<<'10.0.0.1', ip<<='10.0.0.0/8' from subnets",
                    """
                            true\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\tfalse\ttrue
                            false\ttrue\tfalse\ttrue\tfalse\tfalse\ttrue\ttrue\tfalse\ttrue
                            true\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\tfalse\tfalse
                            false\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse
                            false\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse
                            """,
                    10);
            bindVariableService.setStr(0, "0.0.0.0/0");
            assertBatchData("select ip<<=$1, $1>>ip from subnets",
                    """
                            true\ttrue
                            true\ttrue
                            true\ttrue
                            true\ttrue
                            true\ttrue
                            """,
                    2);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select ip<<=$1 cover from subnets limit 1")) {
                assertFactory("cover\ntrue\n", factory);
                bindVariableService.setStr(0, "bad/200");
                Assert.assertThrows(SqlException.class, () -> factory.getCursor(sqlExecutionContext));
                bindVariableService.setStr(0, null);
                assertFactory("cover\nfalse\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSupportArrayBindColumnsMatchLegacy() throws Exception {
        // PG defines an array bind with open dimensions at PARSE and binds its value after the compilation, which reads
        // a VARCHAR[] value, a NULL, or a value its text parses into, whatever the element type it declared
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x id, x::varchar v, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            final VarcharArrayParser varchars = new VarcharArrayParser();
            try (io.questdb.cairo.arr.DirectArray longs = new io.questdb.cairo.arr.DirectArray()) {
                longs.setType(ColumnType.encodeArrayType(ColumnType.LONG, 2, false));
                longs.setDimLen(0, 2);
                longs.setDimLen(1, 2);
                longs.applyShape();
                longs.putLong(0, Long.MAX_VALUE);
                longs.putLong(1, Numbers.LONG_NULL + 1);
                longs.putLong(2, Numbers.LONG_NULL);
                longs.putLong(3, 0);
                final int weakVarchar = ColumnType.encodeArrayTypeWithWeakDims(ColumnType.VARCHAR, false);
                final int strongVarchar = ColumnType.encodeArrayType(ColumnType.VARCHAR, 1, false);
                final int strongLong2d = ColumnType.encodeArrayType(ColumnType.LONG, 2, false);
                final String parsedDouble2d = "[[1.0,-2.5],[" + fmtDouble(1e308) + ",0.0]]";
                final ObjList<TestUtils.LeakProneCode> beforeCompile = new ObjList<>();
                final ObjList<TestUtils.LeakProneCode> afterCompile = new ObjList<>();
                final IntList arrTypes = new IntList();
                final ObjList<String> arrPrinted = new ObjList<>();
                final String[][] varcharBindCases = {
                        {"{x,NULL,\"\",\"a,b\",❤️,多字节,𝄞z}", "[x,null,,a,b,❤️,多字节,𝄞z]"},
                        {"{}", "[]"},
                        {null, "null"}
                };
                for (String[] vc : varcharBindCases) {
                    final String value = vc[0];
                    beforeCompile.add(() -> bindVariableService.define(0, weakVarchar, 0));
                    afterCompile.add(() -> {
                        if (value != null) {
                            varchars.of(value);
                            bindVariableService.setArray(0, varchars);
                        }
                    });
                    arrTypes.add(weakVarchar);
                    arrPrinted.add(vc[1]);
                }
                beforeCompile.add(() -> {
                    varchars.of("{β,NULL,\"\"}");
                    bindVariableService.setArray(0, varchars);
                });
                afterCompile.add(() -> {
                });
                arrTypes.add(strongVarchar);
                arrPrinted.add("[β,null,]");
                beforeCompile.add(() -> bindVariableService.setArray(0, longs));
                afterCompile.add(() -> {
                });
                arrTypes.add(strongLong2d);
                arrPrinted.add("[[9223372036854775807,-9223372036854775807],[null,0]]");
                for (short elementType : new short[]{ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT,
                        ColumnType.FLOAT, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.UUID}) {
                    final int weakType = ColumnType.encodeArrayTypeWithWeakDims(elementType, false);
                    beforeCompile.add(() -> bindVariableService.define(0, weakType, 0));
                    afterCompile.add(() -> {
                    });
                    arrTypes.add(weakType);
                    arrPrinted.add("null");
                    // the text of the bind parses into a DOUBLE[] value
                    beforeCompile.add(() -> bindVariableService.define(0, weakType, 0));
                    afterCompile.add(() -> bindVariableService.setStr(0, "{{1,-2.5},{1e308,0}}"));
                    arrTypes.add(weakType);
                    arrPrinted.add(parsedDouble2d);
                }
                final String[] sqls = {
                        "SELECT $1 arr FROM a",
                        "SELECT $1 arr",
                        "SELECT $1 arr, count() c FROM a",
                        "SELECT id % 2 k, $1 arr, count() c FROM a GROUP BY k, arr ORDER BY k",
                        "SELECT DISTINCT $1 arr FROM a",
                        "SELECT first($1) f FROM a",
                        "SELECT id, $1 arr FROM a ORDER BY id DESC",
                        "SELECT id, $1 arr FROM a ORDER BY id DESC LIMIT 2",
                        "SELECT id, $1 arr FROM a LIMIT -2",
                        "SELECT id, $1 arr, row_number() OVER (ORDER BY id DESC) rn FROM a",
                        "SELECT id, $1 arr, sum(id) OVER (PARTITION BY id % 2) s FROM a",
                        "SELECT $1 arr FROM a UNION ALL SELECT $1 FROM a",
                        "SELECT * FROM (SELECT id, $1 arr FROM a) WHERE id > 1",
                        "WITH x AS (SELECT id, $1 arr FROM a) SELECT * FROM x WHERE id < 3",
                        "SELECT * FROM (SELECT id, $1 arr FROM a ORDER BY id DESC LIMIT 2) ORDER BY id",
                        "SELECT x.id, x.arr, y.v FROM (SELECT id, $1 arr FROM a) x JOIN a y ON x.id = y.id",
                        "SELECT y.id, x.arr FROM a y JOIN (SELECT id, $1 arr FROM a) x ON x.id = y.id",
                        "SELECT x.arr, y.id FROM (SELECT id, $1 arr FROM a) x CROSS JOIN a y WHERE y.id = 1",
                        "SELECT x.arr, y.ts FROM (SELECT ts, $1 arr FROM a) x ASOF JOIN a y",
                        "SELECT ts, count() c, $1 arr FROM a SAMPLE BY 2s",
                        "SELECT * FROM (SELECT ts, v, $1 arr FROM a) LATEST ON ts PARTITION BY v",
                        "SELECT id, CASE WHEN id > 1 THEN $1 END arr FROM a ORDER BY id DESC",
                };
                final String[] templates = {
                        "arr\n%1$s\n%1$s\n%1$s\n",
                        "arr\n%1$s\n",
                        "arr\tc\n%1$s\t3\n",
                        "k\tarr\tc\n0\t%1$s\t1\n1\t%1$s\t2\n",
                        "arr\n%1$s\n",
                        null,
                        "id\tarr\n3\t%1$s\n2\t%1$s\n1\t%1$s\n",
                        "id\tarr\n3\t%1$s\n2\t%1$s\n",
                        "id\tarr\n2\t%1$s\n3\t%1$s\n",
                        "id\tarr\trn\n1\t%1$s\t3\n2\t%1$s\t2\n3\t%1$s\t1\n",
                        "id\tarr\ts\n1\t%1$s\t4.0\n2\t%1$s\t2.0\n3\t%1$s\t4.0\n",
                        "arr\n%1$s\n%1$s\n%1$s\n%1$s\n%1$s\n%1$s\n",
                        "id\tarr\n2\t%1$s\n3\t%1$s\n",
                        "id\tarr\n1\t%1$s\n2\t%1$s\n",
                        "id\tarr\n2\t%1$s\n3\t%1$s\n",
                        "id\tarr\tv\n1\t%1$s\t1\n2\t%1$s\t2\n3\t%1$s\t3\n",
                        "id\tarr\n1\t%1$s\n2\t%1$s\n3\t%1$s\n",
                        "arr\tid\n%1$s\t1\n%1$s\t1\n%1$s\t1\n",
                        "arr\tts\n%1$s\t1970-01-01T00:00:00.000000Z\n%1$s\t1970-01-01T00:00:01.000000Z\n%1$s\t1970-01-01T00:00:02.000000Z\n",
                        "ts\tc\tarr\n1970-01-01T00:00:00.000000Z\t2\t%1$s\n1970-01-01T00:00:02.000000Z\t1\t%1$s\n",
                        "ts\tv\tarr\n1970-01-01T00:00:00.000000Z\t1\t%1$s\n1970-01-01T00:00:01.000000Z\t2\t%1$s\n1970-01-01T00:00:02.000000Z\t3\t%1$s\n",
                        "id\tarr\n3\t%1$s\n2\t%1$s\n1\tnull\n"
                };
                final int[][] typeTemplates = {
                        {-1},
                        {-1},
                        {-1, ColumnType.LONG},
                        {ColumnType.LONG, -1, ColumnType.LONG},
                        {-1},
                        null,
                        {ColumnType.LONG, -1},
                        {ColumnType.LONG, -1},
                        {ColumnType.LONG, -1},
                        {ColumnType.LONG, -1, ColumnType.LONG},
                        {ColumnType.LONG, -1, ColumnType.DOUBLE},
                        {-1},
                        {ColumnType.LONG, -1},
                        {ColumnType.LONG, -1},
                        {ColumnType.LONG, -1},
                        {ColumnType.LONG, -1, ColumnType.VARCHAR},
                        {ColumnType.LONG, -1},
                        {-1, ColumnType.LONG},
                        {-1, ColumnType.TIMESTAMP},
                        {ColumnType.TIMESTAMP, ColumnType.LONG, -1},
                        {ColumnType.TIMESTAMP, ColumnType.VARCHAR, -1},
                        {ColumnType.LONG, -1}
                };
                for (int q = 0; q < sqls.length; q++) {
                    final String sql = sqls[q];
                    for (int i = 0, n = beforeCompile.size(); i < n; i++) {
                        final int declaredType = arrTypes.getQuick(i);
                        final String printed = arrPrinted.getQuick(i);
                        String expectedError = null;
                        if (q == 5) {
                            expectedError = "[7] there is no matching function `first` with the argument types: (" + ColumnType.nameOf(declaredType) + ")";
                        } else if (q == 21 && ColumnType.isArrayWithWeakDims(declaredType)) {
                            expectedError = "[" + sql.indexOf("$1") + "] CASE values cannot be bind variables";
                        }
                        if (expectedError != null) {
                            assertBatchSupportArrayBindFails(sql, beforeCompile.getQuick(i), expectedError);
                        } else {
                            final StringSink expectedTypes = new StringSink();
                            final int[] cols = typeTemplates[q];
                            for (int c = 0; c < cols.length; c++) {
                                expectedTypes.put(cols[c] == -1 ? declaredType : cols[c]).put(c < cols.length - 1 ? '\t' : '\n');
                            }
                            assertBatchSupportArrayBind(sql, expectedTypes.toString(), String.format(templates[q], printed),
                                    beforeCompile.getQuick(i), afterCompile.getQuick(i));
                        }
                    }
                }
                // multi-branch UNION ALL and LEFT JOIN over array binds of any element type or weak dimensions
                for (String[] query : new String[][]{
                        {"SELECT id, arr FROM (SELECT id, $1 arr FROM a UNION ALL SELECT id + 10, $1 FROM a) ORDER BY id DESC",
                                "id\tarr\n13\t%1$s\n12\t%1$s\n11\t%1$s\n3\t%1$s\n2\t%1$s\n1\t%1$s\n"},
                        {"SELECT id, arr FROM (SELECT id, $1 arr FROM a UNION ALL SELECT id + 10, $1 FROM a) ORDER BY id LIMIT 4",
                                "id\tarr\n1\t%1$s\n2\t%1$s\n3\t%1$s\n11\t%1$s\n"},
                        {"SELECT id, arr, lag(id) OVER (ORDER BY id) l FROM (SELECT id, $1 arr FROM a UNION ALL SELECT id + 10, $1 FROM a)",
                                "id\tarr\tl\n1\t%1$s\tnull\n2\t%1$s\t1\n3\t%1$s\t2\n11\t%1$s\t3\n12\t%1$s\t11\n13\t%1$s\t12\n"},
                        {"SELECT y.id, x.arr FROM a y LEFT JOIN (SELECT id + 1 id, $1 arr FROM a) x ON x.id = y.id",
                                "id\tarr\n1\tnull\n2\t%1$s\n3\t%1$s\n"}
                }) {
                    for (int i = 0, n = beforeCompile.size(); i < n; i++) {
                        assertBatchSupportArrayBind(query[0], null, String.format(query[1], arrPrinted.getQuick(i)),
                                beforeCompile.getQuick(i), afterCompile.getQuick(i));
                    }
                }
            } finally {
                varchars.close();
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testSupportSourceDynamicSymbolMatchesLegacy() throws Exception {
        // a SYMBOL function with a dictionary of its own and no key access keys a GROUP BY, a DISTINCT and a join on its
        // text, and sorts, aggregates and samples serially and on four workers
        final Map<String, Long> countAll = new HashMap<>();
        final Map<String, Long> sumAll = new HashMap<>();
        final Map<String, Long> countGt5 = new HashMap<>();
        final String[] firstByMod3 = new String[3];
        final String[] lastByMod3 = new String[3];
        final boolean[] hasFirstByMod3 = new boolean[3];
        final String[] maxByMod3 = new String[3];
        final long[] countByMod3 = new long[3];
        final List<Map<String, long[]>> modeStats = List.of(new HashMap<>(), new HashMap<>(), new HashMap<>());
        final Map<Long, Map<String, Long>> sampleByHour = new TreeMap<>();
        for (int x = 1; x <= 20_000; x++) {
            final String s = dsSym(x);
            countAll.merge(s, 1L, Long::sum);
            sumAll.merge(s, (long) x, Long::sum);
            if (x > 5) {
                countGt5.merge(s, 1L, Long::sum);
            }
            final int m = x % 3;
            countByMod3[m]++;
            if (!hasFirstByMod3[m]) {
                hasFirstByMod3[m] = true;
                firstByMod3[m] = s;
            }
            lastByMod3[m] = s;
            if (s != null) {
                if (maxByMod3[m] == null || compareCodePoints(s, maxByMod3[m]) > 0) {
                    maxByMod3[m] = s;
                }
                final long firstRow = x;
                final long[] st = modeStats.get(m).computeIfAbsent(s, ignored -> new long[]{0L, firstRow});
                st[0]++;
            }
            final long bucket = (((x - 1L) * 1_000_000L) / 3_600_000_000L) * 3_600_000_000L;
            sampleByHour.computeIfAbsent(bucket, ignored -> new HashMap<>()).merge(s, 1L, Long::sum);
        }
        final List<String> allKeys = new ArrayList<>(countAll.keySet());
        allKeys.sort(BatchEngineScanAndParquetTest::compareSymbolAsc);

        final StringBuilder q1 = new StringBuilder("k\tc\n");
        final StringBuilder q4 = new StringBuilder("k\n");
        for (String k : allKeys) {
            q1.append(k == null ? "" : k).append('\t').append(countAll.get(k)).append('\n');
            q4.append(k == null ? "" : k).append('\n');
        }
        final StringBuilder q3Rollup = new StringBuilder("k\tc\n");
        q3Rollup.append('\t').append(19_995).append('\n');
        for (String k : allKeys) {
            q3Rollup.append(k == null ? "" : k).append('\t').append(countGt5.get(k)).append('\n');
        }
        final List<String> keysBySumDesc = new ArrayList<>(allKeys);
        keysBySumDesc.sort(Comparator.comparingLong((String k) -> sumAll.get(k)).reversed()
                .thenComparing(BatchEngineScanAndParquetTest::compareSymbolAsc));
        final StringBuilder q6 = new StringBuilder("k\ts\n");
        for (String k : keysBySumDesc) {
            q6.append(k == null ? "" : k).append('\t').append(sumAll.get(k)).append('\n');
        }
        final StringBuilder q7 = new StringBuilder("x\tk\n");
        for (int i = 1; i <= 20; i++) {
            q7.append(i * 7).append("\t\n");
        }
        final StringBuilder q8 = new StringBuilder("x\tx1\n");
        final StringBuilder q9 = new StringBuilder("x\tk\n");
        for (int ax = 1; ax < 30; ax++) {
            final String as = dsSym(ax);
            for (int bx = 1; bx < 30; bx++) {
                if (Objects.equals(as, dsSym(bx))) {
                    q8.append(ax).append('\t').append(bx).append('\n');
                    q9.append(ax).append('\t').append(as == null ? "" : as).append('\n');
                }
            }
        }
        final StringBuilder q10 = new StringBuilder("k\tf\tl\n");
        final StringBuilder q12 = new StringBuilder("k\tf\tc\n");
        final StringBuilder q13 = new StringBuilder("k\tm\n");
        for (int m = 0; m < 3; m++) {
            q10.append(m).append('\t').append(firstByMod3[m] == null ? "" : firstByMod3[m])
                    .append('\t').append(lastByMod3[m] == null ? "" : lastByMod3[m]).append('\n');
            q12.append(m).append('\t').append(maxByMod3[m]).append('\t').append(countByMod3[m]).append('\n');
            String bestSym = null;
            long bestCnt = -1;
            long bestFirst = Long.MAX_VALUE;
            for (Map.Entry<String, long[]> e : modeStats.get(m).entrySet()) {
                final long cnt = e.getValue()[0];
                final long first = e.getValue()[1];
                if (cnt > bestCnt || (cnt == bestCnt && first < bestFirst)) {
                    bestCnt = cnt;
                    bestFirst = first;
                    bestSym = e.getKey();
                }
            }
            q13.append(m).append('\t').append(bestSym).append('\n');
        }
        final StringSink q11 = new StringSink();
        q11.put("ts\tk\tc\n");
        for (Map.Entry<Long, Map<String, Long>> entry : sampleByHour.entrySet()) {
            final List<String> bKeys = new ArrayList<>(entry.getValue().keySet());
            bKeys.sort(BatchEngineScanAndParquetTest::compareSymbolAsc);
            for (String k : bKeys) {
                MicrosTimestampDriver.INSTANCE.append(q11, entry.getKey());
                q11.put('\t').put(k == null ? "" : k).put('\t').put(entry.getValue().get(k)).put('\n');
            }
        }
        final String[][] orderedQueries = {
                {"SELECT support_dynamic_symbol(s) k, count() c FROM ds GROUP BY k ORDER BY k", q1.toString()},
                {"SELECT k, count() c FROM (SELECT support_dynamic_symbol(s) k FROM ds) GROUP BY k ORDER BY k", q1.toString()},
                {"SELECT DISTINCT support_dynamic_symbol(s) k FROM ds ORDER BY k", q4.toString()},
                {"SELECT count(DISTINCT support_dynamic_symbol(s)) c FROM ds", "c\n23\n"},
                {"SELECT support_dynamic_symbol(s) k, sum(x) s FROM ds GROUP BY k ORDER BY s DESC, k", q6.toString()},
                {"SELECT x, support_dynamic_symbol(s) k FROM ds ORDER BY k, x LIMIT 20", q7.toString()},
                {"SELECT a.x, b.x FROM ds a JOIN ds b ON support_dynamic_symbol(a.s) = support_dynamic_symbol(b.s) WHERE a.x < 30 AND b.x < 30 ORDER BY a.x, b.x", q8.toString()},
                {"SELECT a.x, b.k FROM ds a JOIN (SELECT support_dynamic_symbol(s) k, x FROM ds) b ON a.s = b.k WHERE a.x < 30 AND b.x < 30 ORDER BY a.x, b.k", q9.toString()},
                {"SELECT x % 3 k, first(support_dynamic_symbol(s)) f, last(support_dynamic_symbol(s)) l FROM ds GROUP BY k ORDER BY k", q10.toString()},
                {"SELECT ts, support_dynamic_symbol(s) k, count() c FROM ds SAMPLE BY 1h ORDER BY ts, k", q11.toString()},
                {"SELECT x % 3 k, support_dynamic_symbol(max(s)) f, count() c FROM ds GROUP BY k ORDER BY k", q12.toString()},
                // of the texts with the most rows mode() takes the one whose first row comes first
                {"SELECT x % 3 k, mode(support_dynamic_symbol(s)) m FROM ds GROUP BY k ORDER BY k", q13.toString()}
        };
        final String rollupSql = "SELECT k, count() c FROM (SELECT support_dynamic_symbol(s) k FROM ds WHERE x > 5) GROUP BY ROLLUP(k) ORDER BY k";
        final String expectedRollupSorted = sortedRows(q3Rollup.toString());
        for (int workers : new int[]{1, 4}) {
            final TestWorkerPool pool = new TestWorkerPool("support-dynamic-symbol", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(SUPPORT_SOURCE_SYMBOLS_TABLE, context);
                registerSupportSourceFunctions(engine, new SupportSourceHooks());
                try {
                    for (String[] pair : orderedQueries) {
                        assertBatchParallelTwice(compiler, context, pair[0], pair[1]);
                    }
                    // ROLLUP(k) has two k = NULL rows (data null group and grand total); verify key order and exact multiset
                    for (int run = 0; run < 2; run++) {
                        final String actual = printBatch(compiler, context, rollupSql);
                        TestUtils.assertEquals(rollupSql, expectedRollupSorted, sortedRows(actual));
                        final String[] lines = actual.split("\n");
                        for (int i = 2; i < lines.length; i++) {
                            final String prevK = lines[i - 1].substring(0, lines[i - 1].indexOf('\t'));
                            final String curK = lines[i].substring(0, lines[i].indexOf('\t'));
                            Assert.assertTrue(rollupSql, compareSymbolAsc(prevK.isEmpty() ? null : prevK, curK.isEmpty() ? null : curK) <= 0);
                        }
                    }
                } finally {
                    unregisterSupportSourceFunctions(engine);
                    engine.execute("DROP TABLE ds", context);
                }
            }, configuration, LOG));
        }
    }

    @Test
    public void testSupportSourceDynamicSymbolReachesOtherDrivers() throws Exception {
        // the dictionary of a SYMBOL function serves one thread, so the rows that hold its keys get those of a dictionary
        // that the drivers of the stages above read while the rows still come
        final String windowJoin = " FROM ds m WINDOW JOIN ds z RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW";
        final long[] fullX = new long[20_000];
        final String[] fullF = new String[20_000];
        final String[] windowFirstF = new String[20_000];
        final String[] lagF = new String[20_000];
        final String[] windowModeF = new String[20_000];
        for (int i = 0; i < 20_000; i++) {
            final int x = i + 1;
            fullX[i] = x;
            fullF[i] = dsSym(x);
            windowFirstF[i] = i == 0 ? dsSym(1) : dsSym(x - 1);
            lagF[i] = i == 0 ? null : dsSym(x - 1);
            windowModeF[i] = i == 0 ? dsSym(1) : (dsSym(x - 1) != null ? dsSym(x - 1) : dsSym(x));
        }
        final long[] limitX = Arrays.copyOf(fullX, 15_000);
        final String[] limitF = Arrays.copyOf(fullF, 15_000);
        final long[] mod500X = new long[500];
        final String[] mod500F = new String[500];
        for (int r = 0; r < 500; r++) {
            mod500X[r] = r;
            mod500F[r] = dsSym(r == 0 ? 20_000 : 19_500 + r);
        }
        final Object[][] sources = {
                {"SELECT x, first(support_dynamic_symbol(s)) f FROM ds GROUP BY x", fullX, fullF},
                {"SELECT x % 500 x, last(support_dynamic_symbol(s)) f FROM ds GROUP BY x % 500", mod500X, mod500F},
                {"SELECT x, mode(support_dynamic_symbol(s)) f FROM ds GROUP BY x", fullX, fullF},
                {"SELECT x, first(support_dynamic_symbol(s)) f FROM ds SAMPLE BY 1m", fullX, fullF},
                {"SELECT m.x, first(support_dynamic_symbol(z.s)) f" + windowJoin, fullX, windowFirstF},
                {"SELECT x, support_dynamic_symbol(s) f FROM ds LIMIT 15_000", limitX, limitF},
                {"SELECT x, support_dynamic_symbol(s) f, f || 'a' g FROM ds LIMIT 15_000", limitX, limitF},
                {"SELECT x, lag(support_dynamic_symbol(s)) OVER (ORDER BY ts) f FROM ds", fullX, lagF},
                {"SELECT x, s f FROM support_rows('SELECT x, support_dynamic_symbol(s) s FROM ds')", fullX, fullF},
                {"SELECT x, sy f FROM support_rows('SELECT x, sy FROM ds')", fullX, fullF},
                // a window has up to two rows, whose texts differ; mode() takes the first non-null text
                {"SELECT m.x, mode(support_dynamic_symbol(z.s)) f" + windowJoin, fullX, windowModeF}
        };
        for (int workers : new int[]{1, 4}) {
            final TestWorkerPool pool = new TestWorkerPool("support-dynamic-symbol", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(SUPPORT_SOURCE_SYMBOLS_TABLE, context);
                registerSupportSourceFunctions(engine, new SupportSourceHooks());
                try {
                    for (Object[] src : sources) {
                        assertBatchSymbolReaders(compiler, context, workers, (String) src[0], (long[]) src[1], (String[]) src[2]);
                    }
                } finally {
                    unregisterSupportSourceFunctions(engine);
                    engine.execute("DROP TABLE ds", context);
                }
            }, configuration, LOG));
        }
    }

    @Test
    public void testSupportSourceRowIdRequestsComeFromScansOnly() throws Exception {
        // the column purge job is the only caller of the request for a table's row ids, and it reads its log through a
        // filter over a forward scan, whose rows keep their row ids; an UPDATE reads its target's row ids
        // through its own scan, also behind a join, and a WAL table refuses an UPDATE that reads another table
        assertMemoryLeak(() -> {
            execute("CREATE TABLE purge_log (ts TIMESTAMP, table_name SYMBOL, completed TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY MONTH BYPASS WAL");
            execute("INSERT INTO purge_log SELECT (x * 777_600_000_000L)::TIMESTAMP, 't' || (x % 3), CASE WHEN x % 2 = 0 THEN x::TIMESTAMP END, x"
                    + " FROM long_sequence(50)");
            final StringSink expectedRowIds = new StringSink();
            try (TableReader reader = getReader("purge_log")) {
                long x = 1;
                for (int p = 0, pn = reader.getPartitionCount(); p < pn; p++) {
                    final long rowsInPartition = reader.openPartition(p);
                    for (long r = 0; r < rowsInPartition; r++) {
                        if (x % 2 != 0) {
                            expectedRowIds.put(Rows.toRowID(p, r)).put(':').put(x).put(',');
                        }
                        x++;
                    }
                }
            }
            Assert.assertEquals(25, expectedRowIds.toString().split(",").length);
            final TableToken log = engine.verifyTableName("purge_log");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.query().$("SELECT * FROM \"purge_log\" WHERE completed = null")
                        .compile(sqlExecutionContext, log).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(factory.supportsUpdateRowId(log));
                    final StringSink sink = new StringSink();
                    while (cursor.hasNext()) {
                        sink.put(cursor.getRecord().getUpdateRowId()).put(':').put(cursor.getRecord().getLong(3)).put(',');
                    }
                    TestUtils.assertEquals(expectedRowIds, sink);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }

            execute("CREATE TABLE t AS (SELECT x id, (x % 5)::INT k, 0::LONG v, (x * 60_000_000L)::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE TABLE s AS (SELECT (x % 5)::INT k, x v FROM long_sequence(13))");
            final long expectedUpdated = 5_000 / 3;
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                Assert.assertEquals(expectedUpdated, update("UPDATE t SET v = s.v FROM s WHERE t.k = s.k AND s.v > 3 AND t.id % 3 = 0"));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            // each updated row takes the value of one of the rows it matches, which have distinct values, and no other changes
            assertBatch("SELECT count() FROM t JOIN s ON t.k = s.k AND t.v = s.v WHERE s.v > 3 AND t.id % 3 = 0",
                    "count\n" + expectedUpdated + "\n", null);
            assertBatch("SELECT count() FROM t WHERE v = 0", "count\n" + (5_000 - expectedUpdated) + "\n", null);

            execute("CREATE TABLE w (id LONG, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            final String[][] walFailures = {
                    {"UPDATE w SET v = s.v FROM s WHERE w.k = s.k", "UPDATE statements with join are not supported yet for WAL tables"},
                    {"UPDATE w SET v = 1 WHERE k IN (SELECT k FROM s)", "UPDATE statements that reference another table are not supported for WAL tables [table=s]"}
            };
            for (String[] walFailure : walFailures) {
                final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    final SqlException e = Assert.assertThrows(walFailure[0], SqlException.class, () -> update(walFailure[0]));
                    TestUtils.assertContains(walFailure[0], e.getFlyweightMessage(), walFailure[1]);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine3);
                }
            }
        });
    }

    @Test
    public void testSupportSourceRowsReadFailingFieldOnlyWhenSelected() throws Exception {
        assertMemoryLeak(() -> {
            final SupportSourceHooks hooks = new SupportSourceHooks();
            hooks.recordDepth = 1;
            hooks.recordWrapper = base -> new Record() {
                private final Record fields = new Record() {
                    @Override
                    public int getInt(int col) {
                        return 7;
                    }

                    @Override
                    public CharSequence getSymA(int col) {
                        throw CairoException.nonCritical().put("failed nested symbol");
                    }
                };

                @Override
                public Record getRecord(int col) {
                    return fields;
                }
            };
            registerSupportSourceFunctions(engine, hooks);
            final String rows = "support_rows('SELECT x::INT i, NULL::SYMBOL s FROM long_sequence(1)')";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                assertBatch("SELECT (r).i i FROM " + rows, "i\n7\n", null);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT r FROM " + rows);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    final Record row = cursor.getRecord().getRecord(0);
                    Assert.assertEquals(7, row.getInt(0));
                    TestUtils.assertContains(Assert.assertThrows(CairoException.class, () -> row.getSymA(1)).getFlyweightMessage(), "failed nested symbol");
                }
                hooks.recordWrapper = base -> new Record() {
                    @Override
                    public Record getRecord(int col) {
                        throw CairoException.nonCritical().put("failed record");
                    }
                };
                try (RecordCursorFactory factory = select("SELECT r FROM " + rows);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    TestUtils.assertContains(Assert.assertThrows(CairoException.class, () -> cursor.getRecord().getRecord(0)).getFlyweightMessage(), "failed record");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSymbolCastForTableWriterMintsNoKey() throws Exception {
        // the batch projection that feeds a table writer writes the text of a cast to SYMBOL directly without building
        // a dictionary, so a 256 KiB query memory limit holds even with 30,000 distinct values
        assertMemoryLeak(() -> {
            final String[] casts = {
                    "('k' || x)::symbol", "x::symbol", "(x::double / 7)::symbol", "CAST(x AS FLOAT)::symbol", "x::char::symbol",
                    "x::timestamp::symbol", "x::date::symbol", "('v' || x)::varchar::symbol", "(CASE WHEN x % 3 = 0 THEN NULL ELSE 'n' || x END)::symbol",
                    "(x % 2 = 0)::symbol"
            };
            for (int c = 0; c < casts.length; c++) {
                final String cast = casts[c];
                execute("CREATE TABLE batch_insert (k SYMBOL, n LONG)");
                execute("CREATE TABLE batch_random (k SYMBOL, r LONG)");
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 10);
                try {
                    execute("INSERT INTO batch_insert SELECT " + cast + ", x FROM long_sequence(30_000)");
                    execute("INSERT INTO batch_insert SELECT " + cast + ", x FROM long_sequence(30_000) WHERE x % 7 = 0 LIMIT 100");
                    execute("CREATE TABLE batch_ctas AS (SELECT " + cast + " k, x n FROM long_sequence(30_000))");
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    // a random value makes the projection memoize its values, which reads the cast's keys
                    execute("INSERT INTO batch_random SELECT " + cast + ", rnd_long() FROM long_sequence(3_000)");
                    // consumers of the keys below the writer: the cast keeps its dictionary
                    execute("INSERT INTO batch_insert SELECT k, n FROM (SELECT " + cast + " k, x n FROM long_sequence(3_000)) ORDER BY k, n");
                    execute("INSERT INTO batch_insert SELECT k, count() FROM (SELECT " + cast + " k FROM long_sequence(3_000)) ORDER BY k");
                    execute("INSERT INTO batch_insert SELECT " + cast + ", x FROM long_sequence(10) UNION ALL SELECT " + cast + ", -x FROM long_sequence(5)");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }

                final StringBuilder expRandom = new StringBuilder("k\n");
                final StringBuilder expCtas = new StringBuilder("k\tn\n");
                final String[] first3000 = new String[3_000];
                for (int x = 1; x <= 30_000; x++) {
                    final String sym = castSym(c, x);
                    final String text = sym == null ? "" : sym;
                    expCtas.append(text).append('\t').append(x).append('\n');
                    if (x <= 3_000) {
                        first3000[x - 1] = sym;
                        expRandom.append(text).append('\n');
                    }
                }
                final StringBuilder expInsert = new StringBuilder(expCtas);
                for (int x = 7; x <= 700; x += 7) {
                    final String sym = first3000[x - 1];
                    expInsert.append(sym == null ? "" : sym).append('\t').append(x).append('\n');
                }
                final Integer[] order3000 = new Integer[3_000];
                final Map<String, Long> counts3000 = new HashMap<>();
                for (int x = 1; x <= 3_000; x++) {
                    order3000[x - 1] = x;
                    counts3000.merge(first3000[x - 1], 1L, Long::sum);
                }
                Arrays.sort(order3000, (a, b) -> {
                    final int cmp = compareSymbolAsc(first3000[a - 1], first3000[b - 1]);
                    return cmp != 0 ? cmp : Integer.compare(a, b);
                });
                for (int x : order3000) {
                    final String sym = first3000[x - 1];
                    expInsert.append(sym == null ? "" : sym).append('\t').append(x).append('\n');
                }
                final List<String> distinct3000 = new ArrayList<>(counts3000.keySet());
                distinct3000.sort(BatchEngineScanAndParquetTest::compareSymbolAsc);
                for (String sym : distinct3000) {
                    expInsert.append(sym == null ? "" : sym).append('\t').append(counts3000.get(sym)).append('\n');
                }
                for (int x = 1; x <= 10; x++) {
                    final String sym = first3000[x - 1];
                    expInsert.append(sym == null ? "" : sym).append('\t').append(x).append('\n');
                }
                for (int x = 1; x <= 5; x++) {
                    final String sym = first3000[x - 1];
                    expInsert.append(sym == null ? "" : sym).append('\t').append(-x).append('\n');
                }
                final int distinctCount = c == 8 ? 20_000 : (c == 9 ? 2 : 30_000);

                assertBatch("SELECT type FROM table_columns('batch_ctas') WHERE \"column\" = 'k'", "type\nSYMBOL\n", null);
                assertBatch("SELECT k FROM batch_random", expRandom.toString(), null);
                assertBatch("SELECT k, n FROM batch_ctas", expCtas.toString(), null);
                assertBatch("SELECT count_distinct(k) c FROM batch_ctas", "c\n" + distinctCount + "\n", null);
                assertBatch("SELECT k, n FROM batch_insert", expInsert.toString(), null);
                assertBatch("SELECT count_distinct(k) c FROM batch_insert", "c\n" + distinctCount + "\n", null);
                execute("DROP TABLE batch_random");
                execute("DROP TABLE batch_insert");
                execute("DROP TABLE batch_ctas");
            }
        });
    }

    @Test
    public void testSymbolComparisonRebindsAfterSameCardinalityReplacement() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table symbols (id int, a symbol, b symbol)");
            execute("insert into symbols values (1,'a','b'), (2,'b','a'), (3,'a','a'), (4,null,null)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select id, a = b eq, a != b ne, a in ('c', 'missing') hit from symbols")) {
                assertFactory("id\teq\tne\thit\n1\tfalse\ttrue\tfalse\n2\tfalse\ttrue\tfalse\n3\ttrue\tfalse\tfalse\n4\ttrue\tfalse\tfalse\n", factory);
                execute("truncate table symbols");
                execute("insert into symbols values (1,'c','a'), (2,'a','c'), (3,'c','c'), (4,null,null)");
                assertFactory("id\teq\tne\thit\n1\tfalse\ttrue\ttrue\n2\tfalse\ttrue\tfalse\n3\ttrue\tfalse\ttrue\n4\ttrue\tfalse\tfalse\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSymbolCursorAndGeohashMembership() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE membership (k SYMBOL INDEX, v VARCHAR, g GEOHASH(4c), p GEOHASH(1c))");
            execute("INSERT INTO membership VALUES ('猫','x',#dr72,#d),('x','猫',#sp96,#d),(null,null,null,null)");
            final String[][] lists = {
                    {"SELECT v FROM membership", "true\ttrue\ntrue\ttrue\ntrue\ttrue\n"},
                    {"SELECT k FROM membership", "true\ttrue\ntrue\ttrue\ntrue\ttrue\n"},
                    {"SELECT null", "false\tfalse\nfalse\tfalse\ntrue\ttrue\n"},
                    {"SELECT v FROM membership WHERE 1=2", "false\tfalse\nfalse\tfalse\nfalse\tfalse\n"}
            };
            for (String[] list : lists) {
                assertBatchData("SELECT k IN (" + list[0] + "),cast(v as symbol) IN (" + list[0] + ") FROM membership", list[1], 2);
            }
            assertBatchData("SELECT g WITHIN (#dr,#sp),g WITHIN (p,#dr),#dr72 WITHIN (p) FROM membership",
                    "true\ttrue\ttrue\ntrue\tfalse\ttrue\nfalse\ttrue\tfalse\n", 3);
            final String query = "SELECT k IN ('new','猫'),k IN (SELECT v FROM membership) FROM membership";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(query)) {
                Assert.assertEquals(2, batch.getMetadata().getColumnCount());
                final StringSink header = new StringSink();
                CursorPrinter.println(batch.getMetadata(), header);
                assertFactory(header + "true\ttrue\nfalse\ttrue\nfalse\ttrue\n", batch);
                execute("INSERT INTO membership VALUES ('new','new',#dr72,#d)");
                assertFactory(header + "true\ttrue\nfalse\ttrue\nfalse\ttrue\ntrue\ttrue\n", batch);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSymbolOwnedCopyKeepsItsKeysWhenTranslationFails() throws Exception {
        assertMemoryLeak(() -> {
            // 50 stored values of 16 KiB each: a copy that keeps their keys fits the limit, translating them does not
            execute("CREATE TABLE wide AS (SELECT lpad((x % 50)::string, 8_000, 'z')::symbol s FROM long_sequence(3_000))");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 10);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory stored = select("SELECT s FROM wide");
                 RecordCursorFactory computed = select("SELECT ('c' || x)::symbol s FROM long_sequence(3)");
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                 BatchView owned = new BatchView(1);
                 BatchRecord record = new BatchRecord()) {
                owned.open(tracker);
                final BatchCopier copier = new BatchCopier(stored.getMetadata());
                try (RecordCursor cursor = stored.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    while (batch.ensureRows()) {
                        batch.copyTo(copier, 0, batch.remaining(), owned);
                        batch.skip(batch.remaining());
                    }
                }
                final SymbolTable kept = owned.getColumn(0).getSymbolTable();
                final long used = tracker.getUsed();
                for (int attempt = 0; attempt < 2; attempt++) {
                    try (RecordCursor cursor = computed.getCursor(sqlExecutionContext)) {
                        final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(batch.ensureRows());
                        Assert.assertTrue(Assert.assertThrows(CairoException.class, () -> batch.copyTo(copier, 0, batch.remaining(), owned)).isOutOfMemory());
                    }
                    // the copy keeps its rows, their keys and the dictionary it kept, and frees what the translation took
                    Assert.assertEquals(3_000, owned.getRowCount());
                    Assert.assertSame(kept, owned.getColumn(0).getSymbolTable());
                    Assert.assertEquals(used, tracker.getUsed());
                }
                record.of(owned);
                for (int row = 0; row < 3_000; row++) {
                    record.setRow(row);
                    final String value = Long.toString((row + 1) % 50);
                    TestUtils.assertEquals("z".repeat(8_000 - value.length()) + value, record.getSymA(0));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSymbolOwnedCopyKeepsTheStoredDictionary() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE stored AS (SELECT CASE WHEN x % 4 = 0 THEN NULL ELSE 's' || (x % 50) END::symbol s FROM long_sequence(5_000))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT s FROM stored");
                 RecordCursorFactory computed = select("SELECT ('c' || x)::symbol s FROM long_sequence(3)");
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                 BatchView owned = new BatchView(1);
                 BatchRecord record = new BatchRecord();
                 TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                owned.open(tracker);
                final BatchCopier copier = new BatchCopier(factory.getMetadata());
                SymbolTable dictionary = null;
                int batches = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    while (batch.ensureRows()) {
                        final int count = batch.remaining();
                        if (dictionary == null) {
                            dictionary = batch.getSymbolTable(0);
                            // the keys pass through without a translation: copying a batch allocates nothing once warm
                            for (int i = 0; i < 10; i++) {
                                batch.copyTo(copier, 0, count, owned);
                            }
                            final long threadId = Thread.currentThread().threadId();
                            // the VM allocates a String of its own in one of many calls, so the round with the least counts
                            long allocated = Long.MAX_VALUE;
                            for (int round = 0; round < 5; round++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                for (int i = 0; i < 200; i++) {
                                    batch.copyTo(copier, 0, count, owned);
                                }
                                allocated = Math.min(allocated, scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                            Assert.assertEquals(0, allocated);
                            copier.clear(owned);
                        }
                        Assert.assertSame(dictionary, batch.getSymbolTable(0));
                        batch.copyTo(copier, 0, count, owned);
                        batch.skip(count);
                        batches++;
                    }
                }
                Assert.assertTrue(batches > 1);
                // the copy keeps the keys and the table's dictionary, which outlives the cursor; it charges only the keys
                Assert.assertSame(dictionary, owned.getColumn(0).getSymbolTable());
                Assert.assertEquals(owned.getOwnedSize(), tracker.getUsed());
                execute("INSERT INTO stored SELECT 'late' || x FROM long_sequence(10)");
                record.of(owned);
                for (int row = 0; row < 5_000; row++) {
                    record.setRow(row);
                    final long x = row + 1;
                    TestUtils.assertEquals(x % 4 == 0 ? null : "s" + (x % 50), record.getSymA(0));
                }
                // rows of another dictionary make the copy translate every row into a dictionary of its own
                try (RecordCursor cursor = computed.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(batch.ensureRows());
                    batch.copyTo(copier, 0, batch.remaining(), owned);
                }
                Assert.assertNotSame(dictionary, owned.getColumn(0).getSymbolTable());
                Assert.assertEquals(owned.getOwnedSize(), tracker.getUsed());
                record.of(owned);
                for (int row = 0; row < 5_003; row++) {
                    record.setRow(row);
                    final long x = row + 1;
                    TestUtils.assertEquals(row >= 5_000 ? "c" + (row - 4_999) : x % 4 == 0 ? null : "s" + (x % 50), record.getSymA(0));
                }
                // 50 distinct stored values and three computed ones, NULL keyed apart
                final SymbolTable translated = owned.getColumn(0).getSymbolTable();
                Assert.assertNotNull(translated.valueOf(52));
                Assert.assertNull(translated.valueOf(53));
                copier.clear(owned);
                Assert.assertEquals(owned.getOwnedSize(), tracker.getUsed());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSymbolOwnedCopyTranslatesEachKeyOncePerAppend() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
            final BatchCopier copier = new BatchCopier(metadata);
            final int[] lookups = {0};
            // a dictionary that lives only as long as its execution, which an owned copy translates
            final SymbolTable source = new SymbolTable() {
                @Override
                public CharSequence valueBOf(int key) {
                    return valueOf(key);
                }

                @Override
                public CharSequence valueOf(int key) {
                    lookups[0]++;
                    return "v" + key;
                }
            };
            final IntConstant[] keys = {new IntConstant(2), new IntConstant(1), new IntConstant(0), new IntConstant(Numbers.INT_NULL)};
            try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                 BatchView input = new BatchView(1);
                 BatchView owned = new BatchView(1);
                 BatchRecord record = new BatchRecord()) {
                final ColumnBuffer buffer = input.getBuffer(0, ColumnType.SYMBOL);
                for (int row = 0; row < 10_000; row++) {
                    buffer.append(keys[row % 4], null);
                }
                buffer.publish(input.getColumn(0), source);
                input.setRowCount(10_000);
                owned.open(tracker);
                copier.append(input, 0, 10_000, owned);
                Assert.assertEquals(3, lookups[0]);
                // a cached cursor can reuse its dictionary object with other keys, so each append translates anew
                copier.append(input, 0, 10_000, owned);
                Assert.assertEquals(6, lookups[0]);
                Assert.assertEquals(owned.getOwnedSize(), tracker.getUsed());
                record.of(owned);
                for (int row = 0; row < 20_000; row++) {
                    record.setRow(row);
                    TestUtils.assertEquals(row % 4 == 3 ? null : "v" + (2 - row % 4), record.getSymA(0));
                }
                // the copy's dictionary holds the three values in the order the rows bring them
                final SymbolTable translated = owned.getColumn(0).getSymbolTable();
                TestUtils.assertEquals("v2", translated.valueOf(0));
                TestUtils.assertEquals("v0", translated.valueOf(2));
                Assert.assertNull(translated.valueOf(3));
            }
            Assert.assertEquals(6, lookups[0]);
        });
    }

    @Test
    public void testSymbolRowsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sa AS (SELECT CASE WHEN x % 5 = 0 THEN NULL ELSE 'a' || (x % 300) END::symbol s, "
                    + "CASE WHEN x % 7 = 0 THEN NULL ELSE 'b' || (x % 11) END::symbol t, x v, (x * 1_000_000)::timestamp ts "
                    + "FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE sb AS (SELECT CASE WHEN x % 3 = 0 THEN NULL ELSE 'a' || (x % 17) END::symbol s, x w FROM long_sequence(400))");
            execute("CREATE TABLE gaps (ts TIMESTAMP, s SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO gaps SELECT (x * 7_200_000_000)::timestamp, CASE WHEN x % 6 = 0 THEN NULL ELSE 'g' || (x % 400) END, x FROM long_sequence(3_000)");

            final Map<String, Long> unionAllCounts = new HashMap<>();
            final StringBuilder unionAll = new StringBuilder("s\n");
            final StringBuilder caseSt = new StringBuilder("k\n");
            final Map<String, Long> coalesceCounts = new HashMap<>();
            final Map<String, Long> concatCounts = new HashMap<>();
            final Map<String, Long> sSumV = new HashMap<>();
            final Map<String, Long> mod13MaxV = new HashMap<>();
            for (int x = 1; x <= 6_000; x++) {
                final String s = saSym(x);
                final String t = saT(x);
                unionAllCounts.merge(s, 1L, Long::sum);
                unionAll.append(s == null ? "" : s).append('\n');
                final String chosen = (x % 2 == 0) ? s : t;
                caseSt.append(chosen == null ? "" : chosen).append('\n');
                coalesceCounts.merge(s != null ? s : t, 1L, Long::sum);
                concatCounts.merge((s == null ? "" : s) + "-" + (t == null ? "" : t), 1L, Long::sum);
                sSumV.merge(s, (long) x, Long::sum);
                mod13MaxV.merge(Integer.toString(x % 13), (long) x, Math::max);
            }
            final Map<String, IntList> sbByS = new HashMap<>();
            for (int w = 1; w <= 400; w++) {
                final String s = sbSym(w);
                unionAllCounts.merge(s, 1L, Long::sum);
                unionAll.append(s == null ? "" : s).append('\n');
                sbByS.computeIfAbsent(s, ignored -> new IntList()).add(w);
            }

            final StringBuilder unionDistinct = new StringBuilder("s\n");
            final StringBuilder unionCounts = new StringBuilder("s\tc\n");
            final List<String> unionKeys = new ArrayList<>(unionAllCounts.keySet());
            unionKeys.sort(BatchEngineScanAndParquetTest::compareSymbolAsc);
            for (String k : unionKeys) {
                final String text = k == null ? "" : k;
                unionDistinct.append(text).append('\n');
                unionCounts.append(text).append('\t').append(unionAllCounts.get(k)).append('\n');
            }
            assertBatchUnordered("SELECT s FROM sa UNION SELECT s FROM sb", unionDistinct.toString());
            assertBatchUnordered("SELECT s FROM sa UNION ALL SELECT s FROM sb", unionAll.toString());
            assertBatch("SELECT s, count() c FROM (SELECT s FROM sa UNION ALL SELECT s FROM sb) ORDER BY s", unionCounts.toString(), null);
            assertBatch("SELECT CASE WHEN v % 2 = 0 THEN s ELSE t END k FROM sa", caseSt.toString(), null);

            final StringBuilder expCoalesce = new StringBuilder("k\tc\n");
            final List<String> coalKeys = new ArrayList<>(coalesceCounts.keySet());
            coalKeys.sort(BatchEngineScanAndParquetTest::compareSymbolAsc);
            for (String k : coalKeys) {
                expCoalesce.append(k == null ? "" : k).append('\t').append(coalesceCounts.get(k)).append('\n');
            }
            assertBatch("SELECT coalesce(s, t) k, count() c FROM sa ORDER BY k", expCoalesce.toString(), null);

            final StringBuilder expConcat = new StringBuilder("k\tc\n");
            final List<String> concatKeys = new ArrayList<>(concatCounts.keySet());
            concatKeys.sort(BatchEngineScanAndParquetTest::compareSymbolAsc);
            for (String k : concatKeys) {
                expConcat.append(k).append('\t').append(concatCounts.get(k)).append('\n');
            }
            assertBatch("SELECT (s || '-' || t)::symbol k, count() c FROM sa ORDER BY k", expConcat.toString(), null);

            final StringBuilder expSSum = new StringBuilder();
            final List<String> sKeys = new ArrayList<>(sSumV.keySet());
            sKeys.sort(BatchEngineScanAndParquetTest::compareSymbolAsc);
            for (String k : sKeys) {
                expSSum.append(k == null ? "" : k).append('\t').append(sSumV.get(k)).append('\n');
            }
            assertBatchData("SELECT s::string::symbol k, sum(v) FROM sa ORDER BY k", expSSum.toString(), 2);

            final StringBuilder expMod13 = new StringBuilder();
            final List<String> mKeys = new ArrayList<>(mod13MaxV.keySet());
            mKeys.sort(BatchEngineScanAndParquetTest::compareSymbolAsc);
            for (String k : mKeys) {
                expMod13.append(k).append('\t').append(mod13MaxV.get(k)).append('\n');
            }
            assertBatchData("SELECT (v % 13)::symbol k, max(v) FROM sa ORDER BY k", expMod13.toString(), 2);

            final long hourMicros = 3_600_000_000L;
            final StringSink fillNone = new StringSink();
            fillNone.put("ts\ts\n");
            final StringSink fillNonePrev = new StringSink();
            fillNonePrev.put("ts\ts\tv\n");
            final StringSink fillPrev = new StringSink();
            fillPrev.put("ts\ts\n");
            final StringSink fillNull = new StringSink();
            fillNull.put("ts\ts\n");
            final StringSink fillConcat = new StringSink();
            fillConcat.put("ts\ts\n");
            for (int h = 2; h <= 6_000; h++) {
                final long ts = h * hourMicros;
                final boolean isObserved = (h % 2 == 0);
                final int x = h / 2;
                final String obs = gapsSym(x);
                final String obsText = obs == null ? "" : obs;
                MicrosTimestampDriver.INSTANCE.append(fillNone, ts);
                fillNone.put('\t').put(isObserved ? obsText : "none").put('\n');
                MicrosTimestampDriver.INSTANCE.append(fillNonePrev, ts);
                fillNonePrev.put('\t').put(isObserved ? obsText : "none").put('\t').put(x).put('\n');
                MicrosTimestampDriver.INSTANCE.append(fillPrev, ts);
                fillPrev.put('\t').put(obsText).put('\n');
                MicrosTimestampDriver.INSTANCE.append(fillNull, ts);
                fillNull.put('\t').put(isObserved ? obsText : "").put('\n');
                MicrosTimestampDriver.INSTANCE.append(fillConcat, ts);
                fillConcat.put('\t').put(isObserved ? obsText + "x" : "none").put('\n');
            }
            assertBatch("SELECT ts, first(s) s FROM gaps SAMPLE BY 1h FILL('none')", fillNone.toString(), "ts");
            assertBatch("SELECT ts, first(s) s, sum(v) v FROM gaps SAMPLE BY 1h FILL('none', PREV)", fillNonePrev.toString(), "ts");
            assertBatch("SELECT ts, first(s) s FROM gaps SAMPLE BY 1h FILL(PREV)", fillPrev.toString(), "ts");
            assertBatch("SELECT ts, first(s) s FROM gaps SAMPLE BY 1h FILL(NULL)", fillNull.toString(), "ts");
            assertBatch("SELECT ts, first((s || 'x')::symbol) s FROM gaps SAMPLE BY 1h FILL('none')", fillConcat.toString(), "ts");

            // keyed SAMPLE BY 1h FILL(PREV) for ts < '1970-01-10' (x = 1..107, buckets h = 2..214)
            final List<String> keyedSyms = new ArrayList<>();
            keyedSyms.add(null);
            for (int x = 1; x <= 107; x++) {
                if (x % 6 != 0) {
                    keyedSyms.add("g" + x);
                }
            }
            final StringSink keyedFill = new StringSink();
            keyedFill.put("ts\ts\tv\n");
            for (int h = 2; h <= 214; h++) {
                final long ts = h * hourMicros;
                final int xBound = h / 2;
                for (String sym : keyedSyms) {
                    MicrosTimestampDriver.INSTANCE.append(keyedFill, ts);
                    keyedFill.put('\t');
                    final int prevV;
                    if (sym == null) {
                        prevV = (xBound / 6) * 6;
                    } else {
                        keyedFill.put(sym);
                        final int obsX = Integer.parseInt(sym.substring(1));
                        prevV = xBound >= obsX ? obsX : 0;
                    }
                    keyedFill.put('\t').put(prevV > 0 ? Integer.toString(prevV) : "null").put('\n');
                }
            }
            assertBatchUnordered("SELECT ts, s, first(v) v FROM gaps WHERE ts < '1970-01-10' SAMPLE BY 1h FILL(PREV)", keyedFill.toString(), "ts");

            final StringBuilder joinS = new StringBuilder("s\tw\n");
            final StringBuilder leftJoinS = new StringBuilder("v\ts\n");
            final StringBuilder joinTS = new StringBuilder("v\tw\n");
            final StringBuilder inSubquery = new StringBuilder("v\n");
            for (int v = 1; v <= 6_000; v++) {
                final String s = saSym(v);
                final IntList matchesS = sbByS.get(s);
                if (matchesS != null) {
                    inSubquery.append(v).append('\n');
                    final String text = s == null ? "" : s;
                    for (int j = 0, m = matchesS.size(); j < m; j++) {
                        joinS.append(text).append('\t').append(matchesS.getQuick(j)).append('\n');
                        leftJoinS.append(v).append('\t').append(text).append('\n');
                    }
                } else {
                    leftJoinS.append(v).append("\t\n");
                }
                final IntList matchesT = sbByS.get(saT(v));
                if (matchesT != null) {
                    for (int j = 0, m = matchesT.size(); j < m; j++) {
                        joinTS.append(v).append('\t').append(matchesT.getQuick(j)).append('\n');
                    }
                }
            }
            assertBatch("SELECT sa.s, sb.w FROM sa JOIN sb ON sa.s = sb.s ORDER BY sa.v, sb.w", joinS.toString(), null);
            assertBatch("SELECT sa.v, sb.s FROM sa LEFT JOIN sb ON sa.s = sb.s ORDER BY sa.v, sb.w", leftJoinS.toString(), null);
            assertBatch("SELECT sa.v, sb.w FROM sa JOIN sb ON sa.t = sb.s ORDER BY sa.v, sb.w", joinTS.toString(), null);
            assertBatch("SELECT sa.v FROM sa WHERE s IN (SELECT s FROM sb) ORDER BY v", inSubquery.toString(), null);
        });
    }

    @Test
    public void testSymbolsReadAsStrings() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, v VARCHAR, i INT, b BINARY, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('abc', 'x', 1, NULL, '2024-01-01'), (NULL, NULL, 2, NULL, '2024-01-02')");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (
                        RecordCursorFactory factory = select("SELECT s, v, i, b FROM t");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    TestUtils.assertEquals("abc", record.getStrA(0));
                    TestUtils.assertEquals("abc", record.getStrB(0));
                    Assert.assertEquals(3, record.getStrLen(0));
                    TestUtils.assertEquals("x", record.getStrA(1));
                    Assert.assertEquals(1, record.getStrLen(1));
                    TestUtils.assertEquals("abc", record.getVarcharB(0));
                    assertUnreadable(() -> record.getStrA(3), "column cannot be read as STRING [index=3]");
                    assertUnreadable(() -> record.getStrLen(2), "column cannot be read as STRING [index=2]");
                    assertUnreadable(() -> record.getVarcharA(2), "column cannot be read as VARCHAR [index=2]");
                    assertUnreadable(() -> record.getVarcharB(3), "column cannot be read as VARCHAR [index=3]");
                    assertUnreadable(() -> record.getBin(1), "column cannot be read as BINARY [index=1]");
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertNull(record.getStrA(0));
                    Assert.assertNull(record.getStrB(0));
                    Assert.assertEquals(TableUtils.NULL_LEN, record.getStrLen(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                try (
                        RecordCursorFactory factory = select("SELECT s, count() c FROM t ORDER BY s");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertNull(record.getStrA(0));
                    Assert.assertTrue(cursor.hasNext());
                    TestUtils.assertEquals("abc", record.getStrA(0));
                    Assert.assertEquals(3, record.getStrLen(0));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTableAliasOpenFailureReleasesSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, y INT)");
            execute("INSERT INTO t VALUES (1, 10)");
            final AtomicBoolean deny = new AtomicBoolean();
            final RuntimeException failure = new RuntimeException("denied second alias");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)) {
                context.with(new AllowAllSecurityContext() {
                    @Override
                    public void authorizeSelect(TableToken tableToken, ObjList<CharSequence> columns) {
                        if (deny.get() && columns.contains("y")) {
                            Assert.assertTrue(engine.getBusyReaderCount() > 0);
                            throw failure;
                        }
                    }
                });
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT a.x v FROM t a UNION ALL SELECT b.y v FROM t b", context)) {
                    deny.set(true);
                    Assert.assertSame(failure, Assert.assertThrows(RuntimeException.class, () -> factory.getCursor(context)));
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    deny.set(false);
                    execute("INSERT INTO t VALUES (2, 20)");
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final StringSink rows = new StringSink();
                        println(factory.getMetadata(), cursor, rows);
                        TestUtils.assertEquals("v\n1\n2\n10\n20\n", rows);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
            }
        });
    }

    @Test
    public void testTableAliasSnapshotSymbolDictionary() throws Exception {
        assertTableSnapshot(
                "SELECT a.s v FROM t a UNION ALL SELECT b.s v FROM t b",
                "v\nold\nold\n",
                "v\nold\nnew\nold\nnew\n"
        );
    }

    @Test
    public void testTableAliasesRetainCallerSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1)");
            try (
                    TableReader pinned = engine.getReader("t");
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0) {
                        @Override
                        public TableReader getReader(TableToken tableToken, long version) {
                            return engine.getReaderAtTxn(pinned, this);
                        }
                    }
            ) {
                engine.detachReader(pinned);
                try {
                    context.with(sqlExecutionContext.getSecurityContext());
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select("SELECT a.x FROM t a UNION ALL SELECT b.x FROM t b", context)) {
                        execute("INSERT INTO t VALUES (2)");
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final StringSink rows = new StringSink();
                            println(factory.getMetadata(), cursor, rows);
                            TestUtils.assertEquals("x\n1\n1\n", rows);
                        }
                        Assert.assertEquals(1, engine.getBusyReaderCount());
                        try (TableReader reuse = engine.getReaderAtTxn(pinned, context)) {
                            Assert.assertSame(pinned, reuse);
                        }
                    }
                } finally {
                    engine.attachReader(pinned);
                }
            }
        });
    }

    @Test
    public void testTableAliasesSharePartitionMappings() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x long, y long) timestamp(ts) partition by day bypass wal");
            execute("insert into t values ('2026-01-01', 1, 11), ('2026-01-02', 2, 22), ('2026-01-03', 3, 33)");
            execute("alter table t convert partition to parquet list '2026-01-02'");
            final IntList opened = new IntList();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("select a.x from t a union all select b.y from t b", context)) {
                    engine.releaseInactive();
                    engine.setReaderListener((token, partition) -> opened.add(partition));
                    for (int pass = 0; pass < 2; pass++) {
                        opened.clear();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertEquals(1, engine.getBusyReaderCount());
                            final StringSink rows = new StringSink();
                            println(factory.getMetadata(), cursor, rows);
                            TestUtils.assertEquals("x\n1\n2\n3\n11\n22\n33\n", rows);
                            // explicit reads open no partition of the reader; warm pooled readers keep partitions open across passes
                            TestUtils.assertEquals(isExplicitRead() || pass > 0 ? "[]" : "[0,1,2]", opened.toString());
                        }
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }
                } finally {
                    engine.setReaderListener(null);
                }
            }
        });
    }

    @Test
    public void testTableParquetPruningWithParallelDrivers() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO t SELECT x::INT, timestamp_sequence(0, 1) FROM long_sequence(20000)", context);
            engine.execute("INSERT INTO t VALUES (42, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String sql = "SELECT v, ts FROM t WHERE v BETWEEN 41 AND 12000 ORDER BY ts DESC";
            final StringSink expected = new StringSink();
            expected.put("v\tts\n");
            expected.put("42\t1970-01-02T00:00:00.000000Z\n");
            for (int v = 12_000; v >= 41; v--) {
                expected.put(v).put('\t');
                MicrosTimestampDriver.INSTANCE.append(expected, v - 1L);
                expected.put('\n');
            }
            assertBatchParallelTwice(compiler, context, sql, expected.toString());
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                ParquetRowGroupFilter.resetRowGroupsSkipped();
                Assert.assertEquals(11961, count(factory, context));
                Assert.assertEquals(8, ParquetRowGroupFilter.getRowGroupsSkipped());
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTableParquetPushdownReleasesReaderAfterBindFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('1970-01-01', 1), ('1970-01-02', 2)");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            bindVariableService.setInt(0, 1);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT v FROM t WHERE v = $1")) {
                bindVariableService.clear();
                Assert.assertThrows(SqlException.class, () -> factory.getCursor(sqlExecutionContext));
                Assert.assertEquals(0, engine.getBusyReaderCount());
                bindVariableService.setInt(0, 1);
                Assert.assertEquals(1, count(factory, sqlExecutionContext));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTableSourceSubqueryBelongsToThePlan() throws Exception {
        // the plan holds the plan of a sub-query that an argument of a table function reads, which EXPLAIN shows and each
        // execution builds, also one that runs while another is open
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d (v LONG)");
            execute("INSERT INTO d VALUES (3), (4)");
            final String sql = "SELECT x FROM long_sequence(CASE WHEN (SELECT max(v) > 5 FROM d) THEN 3 ELSE 4 END)";
            assertExplain(sql, """
                    -----------------------------------------------------
                    | Id | Operation          | Table         | Workers |
                    -----------------------------------------------------
                    |  0 | Function Scan      | long_sequence |       1 |
                    |  1 | └─Subquery #1      |               |       1 |
                    |  2 |   └─Projection     |               |       1 |
                    |  3 |     └─Group By     |               |       1 |
                    |  4 |       └─Table Scan | d             |       1 |
                    -----------------------------------------------------
                    
                      0 - count: case((subquery #1), 3, 4)
                      2 - columns: [max > 5 AS column]
                      3 - values: [max(v)]
                    """);
            assertBatch(sql, "x\n1\n2\n3\n4\n", null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    assertFactory("x\n1\n2\n3\n4\n", factory);
                }
                execute("INSERT INTO d VALUES (6)");
                assertFactory("x\n1\n2\n3\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTableSourceSubqueryRebindsAfterCardinalityFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table bounds (x long)");
            execute("insert into bounds values(1)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select x from long_sequence("
                    + "case when not (select x = 1 from bounds) then 3 else 4 end)")) {
                Assert.assertEquals(4, count(factory, sqlExecutionContext));
                Assert.assertEquals(0, engine.getBusyReaderCount());
                execute("insert into bounds values(2)");
                final SqlException failure = Assert.assertThrows(SqlException.class, () -> factory.getCursor(sqlExecutionContext));
                TestUtils.assertContains(failure.getFlyweightMessage(), "scalar sub-query returned more than one row");
                Assert.assertEquals(0, engine.getBusyReaderCount());
                execute("truncate table bounds");
                execute("insert into bounds values(2)");
                Assert.assertEquals(3, count(factory, sqlExecutionContext));
                Assert.assertEquals(0, engine.getBusyReaderCount());
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testTextArrayColumns() throws Exception {
        assertMemoryLeak(() -> {
            assertBatch("SELECT current_schemas(true) s, x FROM long_sequence(3)",
                    "s\tx\n{public}\t1\n{public}\t2\n{public}\t3\n", null);
            assertBatch("SELECT current_schemas(false) s, x FROM long_sequence(5_000) WHERE x % 1_000 = 0",
                    "s\tx\n{public}\t1000\n{public}\t2000\n{public}\t3000\n{public}\t4000\n{public}\t5000\n", null);
            assertBatch("SELECT current_schemas(true) s FROM long_sequence(3) LIMIT 2",
                    "s\n{public}\n{public}\n", null);
            assertBatch("SELECT current_schemas(true) s, x FROM long_sequence(3) ORDER BY x DESC",
                    "s\tx\n{public}\t3\n{public}\t2\n{public}\t1\n", null);
            assertBatch("SELECT current_schemas(true) s, x FROM long_sequence(3) UNION ALL SELECT current_schemas(false), x FROM long_sequence(2)",
                    "s\tx\n{public}\t1\n{public}\t2\n{public}\t3\n{public}\t1\n{public}\t2\n", null);
        });
    }

    @Test
    public void testTimestampMembershipColumnLists() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE membership_ts (t TIMESTAMP, n TIMESTAMP_NS, l TIMESTAMP, h TIMESTAMP, s STRING, v VARCHAR)");
            execute("INSERT INTO membership_ts VALUES (0,1,-1,1,'1970-01-01','1970-01-01'),"
                    + "(1,1000,0,1,'bad','bad'),(null,null,null,null,null,null)");
            final String[][] cases = {
                    {"l,h,n", "false\tfalse\ntrue\tfalse\ntrue\tfalse\n"},
                    {"s", "true\tfalse\nfalse\ttrue\ntrue\tfalse\n"},
                    {"v", "true\tfalse\nfalse\ttrue\ntrue\tfalse\n"},
                    {"'1970-01-01'", "true\tfalse\ntrue\tfalse\nfalse\ttrue\n"},
                    {"'1970-01-01','1970-01-02'", "true\ttrue\nfalse\ttrue\nfalse\ttrue\n"},
                    {"interval(l,h)", "true\tfalse\ntrue\tfalse\nfalse\ttrue\n"},
                    {"today()", "false\ttrue\nfalse\ttrue\nfalse\ttrue\n"},
                    {"$1,'1970-01-02'", "true\ttrue\nfalse\ttrue\nfalse\ttrue\n"}
            };
            for (String[] entry : cases) {
                bindVariableService.setStr(0, "1970-01-01");
                assertBatchData("SELECT t IN (" + entry[0] + "),n NOT IN (" + entry[0] + ") FROM membership_ts", entry[1], 2);
            }
        });
    }

    @Test
    public void testTimestampPartColumnInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (id int, us timestamp, ns timestamp_ns, dt date, s string, v varchar, k symbol)");
            execute("insert into t values (1,'2024-02-29T03:04:05.123456Z','2024-02-29T03:04:05.123456789Z',"
                    + "'2024-02-29','1969-12-31T23:59:59.123456789Z','2001-02-28','2024-02-29'),"
                    + "(2,null,null,null,null,null,null)");
            assertBatch("select day(us) d, month(ns) m, year(dt) y, hour(us) h, minute(ns) mi, second(us) sec, "
                            + "millis(ns) ms, micros(ns) us, nanos(ns) ns, is_leap_year(us) leap, is_end_of_month(ns) eom "
                            + "from t where id = 1",
                    "d\tm\ty\th\tmi\tsec\tms\tus\tns\tleap\teom\n29\t2\t2024\t3\t4\t5\t123\t456\t789\ttrue\ttrue\n", null);
            assertBatch("select year(s) y, nanos(s) ns, day(v) d, is_end_of_month(k) eom from t where id=1",
                    "y\tns\td\teom\n1969\t789\t28\ttrue\n", null);
            assertBatchData("select day_of_week(us), day_of_week_sunday_first(ns), days_in_month(us), "
                            + "week_of_year(ns), nanos(us), is_leap_year(dt), is_end_of_month(us) from t",
                    "4\t5\t29\t9\t0\ttrue\ttrue\nnull\tnull\tnull\tnull\tnull\tfalse\tfalse\n", 7);
            execute("create table parts as (select x, (x*1_000_000_001L)::timestamp_ns ts from long_sequence(4103))");
            long sumNanos = 0;
            int maxSecond = Integer.MIN_VALUE;
            int minWeek = Integer.MAX_VALUE;
            for (long x = 7; x <= 4_103; x += 7) {
                final long ts = x * 1_000_000_001L;
                sumNanos += NanosTimestampDriver.INSTANCE.getNanosOfMicros(ts);
                maxSecond = Math.max(maxSecond, NanosTimestampDriver.INSTANCE.getSecondOfMinute(ts));
                minWeek = Math.min(minWeek, NanosTimestampDriver.INSTANCE.getWeek(ts));
            }
            assertBatchData("select sum(nanos(ts)), max(second(ts)), min(week_of_year(ts)) from parts where x % 7 = 0",
                    sumNanos + "\t" + maxSecond + "\t" + minWeek + "\n", 3);
        });
    }

    @Test
    public void testTouchFaultsInScanFrames() throws Exception {
        assertMemoryLeak(() -> {
            // each column of each partition holds less than a page
            execute("CREATE TABLE u (ts TIMESTAMP, a INT, v STRING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO u VALUES ('2024-01-01T01:00:00.000000Z', 1, 'x'), ('2024-01-02T01:00:00.000000Z', NULL, NULL), ('2024-01-03T01:00:00.000000Z', 3, 'zz')");
            assertBatch("SELECT touch(SELECT * FROM u)", "touch\n{\"data_pages\": 9, \"index_key_pages\":0, \"index_values_pages\": 0}\n", null);
            assertBatch("SELECT touch(SELECT a FROM u)", "touch\n{\"data_pages\": 3, \"index_key_pages\":0, \"index_values_pages\": 0}\n", null);
            assertBatch("SELECT touch(SELECT * FROM u WHERE ts IN '2024-01-02')", "touch\n{\"data_pages\": 3, \"index_key_pages\":0, \"index_values_pages\": 0}\n", null);
            assertBatch("SELECT touch(SELECT * FROM u WHERE ts > '2024-02-01')", "touch\n{\"data_pages\": 0, \"index_key_pages\":0, \"index_values_pages\": 0}\n", null);
            // an index adds its key and value pages
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T01:00:00.000000Z', 'a'), ('2024-01-02T01:00:00.000000Z', 'b')");
            final long[] keyPages = new long[2];
            final long[] valuePages = new long[2];
            try (TableReader reader = getReader("t")) {
                final long pageSize = Files.PAGE_SIZE;
                for (int p = 0; p < 2; p++) {
                    reader.openPartition(p);
                    final IndexReader indexReader = reader.getIndexReader(p, 1, IndexReader.DIR_BACKWARD);
                    keyPages[p] = indexReader.getKeyBaseAddress() == 0 ? 0 : (indexReader.getKeyMemorySize() + pageSize - 1) / pageSize;
                    valuePages[p] = indexReader.getValueBaseAddress() == 0 ? 0 : (indexReader.getValueMemorySize() + pageSize - 1) / pageSize;
                }
            }
            assertBatch("SELECT touch(SELECT * FROM t)",
                    "touch\n{\"data_pages\": 4, \"index_key_pages\":" + (keyPages[0] + keyPages[1])
                            + ", \"index_values_pages\": " + (valuePages[0] + valuePages[1]) + "}\n", null);
            final String p0Touch = "{\"data_pages\": 1, \"index_key_pages\":" + keyPages[0] + ", \"index_values_pages\": " + valuePages[0] + "}";
            assertBatch("SELECT a, touch(SELECT s FROM t WHERE ts IN '2024-01-01') FROM u",
                    "a\ttouch\n1\t" + p0Touch + "\nnull\t" + p0Touch + "\n3\t" + p0Touch + "\n", null);
            // rows a filter or a computed column makes are not those of frames
            assertBatchFails("SELECT touch(SELECT * FROM u WHERE a > 1)", "query does not support framing execution and cannot be pre-touched");
            assertBatchFails("SELECT touch(SELECT a + 1 FROM u)", "query does not support framing execution and cannot be pre-touched");
            assertBatchFails("SELECT touch(SELECT * FROM u ORDER BY a)", "query does not support framing execution and cannot be pre-touched");
            assertBatchFails("SELECT touch(SELECT * FROM long_sequence(3))", "query does not support framing execution and cannot be pre-touched");
            // the table changes between executions of one factory
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT touch(SELECT * FROM u)")) {
                assertFactory("touch\n{\"data_pages\": 9, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                execute("INSERT INTO u VALUES ('2024-01-04T01:00:00.000000Z', 4, 'w')");
                assertFactory("touch\n{\"data_pages\": 12, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTouchReadsItsBoundsAgain() throws Exception {
        // both bounds read one sub-query, whose value the execution shares: it ends with the frames
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u (ts TIMESTAMP)");
            execute("INSERT INTO u VALUES ('2024-01-01')");
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T01:00:00.000000Z', 1), ('2024-01-02T01:00:00.000000Z', 2), ('2024-01-05T01:00:00.000000Z', 3)");
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT touch(SELECT * FROM t WHERE ts >= (SELECT max(ts) FROM u) AND ts < (SELECT dateadd('d', 2, max(ts)) FROM u))")) {
                    assertFactory("touch\n{\"data_pages\": 4, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                    execute("INSERT INTO u VALUES ('2024-01-04')");
                    assertFactory("touch\n{\"data_pages\": 2, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                    execute("INSERT INTO u VALUES ('2024-01-07')");
                    assertFactory("touch\n{\"data_pages\": 0, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                }
                // both lower and upper bounds share one scalar sub-query via CSE
                execute("TRUNCATE TABLE u");
                execute("INSERT INTO u VALUES ('2024-01-02T01:00:00.000000Z')");
                try (RecordCursorFactory factory = select("SELECT touch(SELECT * FROM t WHERE ts >= (SELECT max(ts) FROM u) AND ts <= (SELECT max(ts) FROM u))")) {
                    assertFactory("touch\n{\"data_pages\": 2, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                    execute("INSERT INTO u VALUES ('2024-01-07T01:00:00.000000Z')");
                    assertFactory("touch\n{\"data_pages\": 0, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                }
            });
        });
    }

    @Test
    public void testTypedColumnEqualities() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table typed_eq (g geohash(10b), h geohash(10b), gs string, u uuid, us string, n long256, "
                    + "k symbol, ks symbol, t timestamp, x long)");
            execute("insert into typed_eq values (#sp,#sp,'sp','123e4567-e89b-12d3-a456-426614174000',"
                    + "'123e4567-e89b-12d3-a456-426614174000',cast('0x0102' as long256),'42','2024-01-01','2024-01-01',42), "
                    + "(#u4,#sp,'!',null,'bad',null,'042','2024-01-02','2024-01-01',42), "
                    + "(null,null,null,null,null,null,null,null,null,null)");
            final boolean[][] eqRows = {
                    {true, true, true, true, true, true, true, true, true, true, true, false, false, false, true},
                    {false, false, false, false, false, false, false, false, false, false, false, false, false, false, true},
                    {true, true, true, true, false, true, false, true, true, true, true, true, true, true, true}
            };
            for (String op : new String[]{"=", "!=", "<>"}) {
                final boolean isEq = "=".equals(op);
                final StringBuilder expected = new StringBuilder();
                for (boolean[] row : eqRows) {
                    for (int col = 0; col < row.length; col++) {
                        if (col > 0) {
                            expected.append('\t');
                        }
                        expected.append(isEq == row[col]);
                    }
                    expected.append('\n');
                }
                assertBatchData("select g" + op + "h,g" + op + "gs,u" + op + "us,us" + op + "u,n" + op + "'0x0102',"
                        + "gs" + op + "g,'0x0102'" + op + "n,k" + op + "x,x" + op + "k,ks" + op + "t,t" + op + "ks,"
                        + "gs" + op + "x::char,k" + op + "x::char,x::char" + op + "k,"
                        + "interval(t,t)" + op + "interval(t,'2024-01-01') from typed_eq", expected.toString(), 15);
            }
            bindVariableService.setStr(0, "bad");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select u=$1 same from typed_eq")) {
                assertFactory("same\nfalse\nfalse\nfalse\n", factory);
                bindVariableService.setStr(0, null);
                assertFactory("same\nfalse\ntrue\ntrue\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testUnnestUnusedJsonColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r (j VARCHAR)");
            execute("INSERT INTO r VALUES ('[{\"x\":1,\"s\":\"first\"},{\"x\":2,\"s\":\"" + "x".repeat(5000) + "\"},{\"x\":3,\"s\":\"last\"}]')");
            final String from = " FROM r, UNNEST(r.j COLUMNS(x INT, s VARCHAR)) u";
            assertBatch("SELECT u.x" + from, "x\n1\n2\n3\n", null);
            assertBatch("SELECT count()" + from, "count\n3\n", null);
            assertBatch("SELECT u.s" + from + " WHERE u.x <> 2", "s\nfirst\nlast\n", null);
            assertBatch("SELECT u.s" + from + " LIMIT 1", "s\nfirst\n", null);
            assertBatchData("SELECT CASE WHEN u.x <> 2 THEN u.s END" + from, "first\n\nlast\n", 1);
        });
    }

    @Test
    public void testUpdateRandomPredicateAndAssignments() throws Exception {
        final int rows = 2_057;
        for (int workers : new int[]{1, 4}) {
            final TestWorkerPool pool = new TestWorkerPool("update-random", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                context.setQueryEngine(QueryEngine.BATCH);
                for (boolean parallelFilter : new boolean[]{false, true}) {
                    context.setParallelFilterEnabled(parallelFilter);
                    engine.execute("CREATE TABLE t AS (SELECT x id, 0 a, 0.0 b, timestamp_sequence(0, 60_000_000L) ts "
                            + "FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
                    try {
                        final Rnd expected = new Rnd(9_123_432, 12_170_139);
                        context.setRandom(new Rnd(9_123_432, 12_170_139));
                        final long updated = engine.update("UPDATE t SET a = rnd_int(), b = rnd_double() WHERE rnd_boolean()", context);
                        // the predicate draws for all rows of a partition before the assignments do in the batch engine
                        final int drawnRows = 60;
                        final boolean[] isMatched = new boolean[drawnRows];
                        long matches = 0;
                        try (RecordCursorFactory factory = engine.select("SELECT id, a, b FROM t", context);
                             RecordCursor cursor = factory.getCursor(context)) {
                            final Record record = cursor.getRecord();
                            for (int id = 1; id <= rows; id++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(id, record.getLong(0));
                                final int drawn = (id - 1) % drawnRows;
                                for (int i = 0; drawn == 0 && i < Math.min(drawnRows, rows - id + 1); i++) {
                                    isMatched[i] = expected.nextBoolean();
                                }
                                if (isMatched[drawn]) {
                                    Assert.assertEquals(expected.nextInt(), record.getInt(1));
                                    Assert.assertEquals(expected.nextDouble(), record.getDouble(2), 0);
                                    matches++;
                                } else {
                                    Assert.assertEquals(0, record.getInt(1));
                                    Assert.assertEquals(0.0, record.getDouble(2), 0);
                                }
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals(matches, updated);
                    } finally {
                        context.setRandom(null);
                        engine.execute("DROP TABLE t", context);
                    }
                }
            }, configuration, LOG));
        }
    }

    @Test
    public void testUpdateRejectsRowIdsFromAnOlderPartitionLayout() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v int) timestamp(ts) partition by day bypass wal");
            execute("insert into t values ('2024-01-02', 22)");
            try (
                    TableReader pinned = engine.getReader("t");
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0) {
                        @Override
                        public TableReader getReader(TableToken tableToken, long version) {
                            return engine.getReaderAtTxn(pinned, this);
                        }
                    }
            ) {
                engine.detachReader(pinned);
                try {
                    execute("insert into t values ('2024-01-01', 11)");
                    context.with(sqlExecutionContext.getSecurityContext());
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        final CompiledQuery query = compiler.compile("update t set v = 99 where v = 22", context);
                        try (UpdateOperation op = query.getUpdateOperation(); OperationFuture future = query.execute(null)) {
                            future.await();
                            Assert.fail("updated rows from a stale snapshot");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "update target snapshot changed");
                        }
                    }
                } finally {
                    engine.attachReader(pinned);
                }
            }
            assertBatch("select v from t", "v\n11\n22\n", null);
        });
    }

    @Test
    public void testUpdateWithParallelScanAndIndex() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x % 3)::STRING::SYMBOL s, x v, "
                    + "timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(150_000)), INDEX(s) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                Assert.assertEquals(25_000, engine.update("UPDATE t SET v = -id WHERE s = '1' AND id % 2 = 0", context));
                Assert.assertEquals(0, count(compiler, context,
                        "SELECT id FROM t WHERE v != CASE WHEN id % 3 = 1 AND id % 2 = 0 THEN -id ELSE id END"));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWideCastColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table wide_cast (s string, v varchar, k symbol, l long, b boolean, y byte, h short, c char, i int, f float, d double,"
                    + " dt date, t timestamp, u uuid, w long256, g geohash(8c), ip ipv4)");
            execute("insert into wide_cast values ('0x1','0x21','0xff',17,true,-2,3,'7',7,2.25,-3.5,1,100,"
                    + "'12345678-1234-5678-9abc-123456789abc','0x10000000000000005','u4pruydq','128.0.0.1'),"
                    + "(null,null,null,null,false,0,0,null,null,null,null,null,null,null,null,null,null)");
            final String u1 = "12345678-1234-5678-9abc-123456789abc";
            final Long256Impl w1 = new Long256Impl();
            w1.setAll(5, 1, 0, 0);
            final String w1Str = fmtLong256(5, 1, 0, 0);
            final String w0Str = fmtLong256(0, 0, 0, 0);
            assertBatchData("select b::long256,y::long256,h::long256,i::long256,l::long256,f::long256,d::long256,"
                            + "dt::long256,t::long256,s::long256,v::long256,k::long256 from wide_cast",
                    fmtLong256(1, 0, 0, 0) + "\t" + fmtLong256(-2L, 0, 0, 0) + "\t" + fmtLong256(3, 0, 0, 0) + "\t"
                            + fmtLong256(7, 0, 0, 0) + "\t" + fmtLong256(17, 0, 0, 0) + "\t" + fmtLong256(2, 0, 0, 0) + "\t"
                            + fmtLong256(-3L, 0, 0, 0) + "\t" + fmtLong256(1, 0, 0, 0) + "\t" + fmtLong256(100, 0, 0, 0)
                            + "\t\t" + fmtLong256(0x21, 0, 0, 0) + "\t" + fmtLong256(0xff, 0, 0, 0) + "\n"
                            + w0Str + "\t" + w0Str + "\t" + w0Str + "\t\t\t\t\t\t\t\t\t\n", 12);
            assertBatchData("select w::boolean,w::byte,w::short,w::char,w::int,w::long,w::float4,w::double,w::date,w::timestamp,"
                            + "w::string,w::varchar,ip::int,i::ipv4 from wide_cast",
                    "true\t5\t5\t\u0005\t5\t5\t" + fmtFloat(Long256Util.toFloat(w1)) + "\t" + fmtDouble(Long256Util.toDouble(w1))
                            + "\t1970-01-01T00:00:00.005Z\t1970-01-01T00:00:00.000005Z\t" + w1Str + "\t" + w1Str
                            + "\t-2147483647\t0.0.0.7\n"
                            + "false\t0\t0\t\tnull\tnull\tnull\tnull\t\t\t\t\tnull\t\n", 14);
            assertBatchData("select u::string,u::varchar,(u::varchar)::uuid,(u::string)::uuid,((l::long256)::string)::long256 from wide_cast",
                    u1 + "\t" + u1 + "\t" + u1 + "\t" + u1 + "\t" + fmtLong256(17, 0, 0, 0) + "\n\t\t\t\t\n", 5);
            final long g1 = GeoHashes.fromString("u4pruydq");
            assertBatchData("select l::geohash(2b),l::geohash(15b),l::geohash(25b),l::geohash(40b),"
                            + "g::geohash(6b),g::geohash(2c),g::geohash(5c),g::geohash(7c),g::string,g::varchar,"
                            + "(g::varchar)::geohash(3c),(g::string)::geohash(3c),s::geohash(2c) from wide_cast",
                    fmtGeoHash(17, 2) + "\t" + fmtGeoHash(17, 15) + "\t" + fmtGeoHash(17, 25) + "\t" + fmtGeoHash(17, 40)
                            + "\t" + fmtGeoHash(g1 >>> 34, 6) + "\tu4\tu4pru\tu4pruyd\tu4pruydq\tu4pruydq\tu4p\tu4p\t0x\n"
                            + "\t\t\t\t\t\t\t\t\t\t\t\t\n", 13);
            assertBatch("select u from wide_cast where (u::varchar)::uuid=u and w::long=5", "u\n" + u1 + "\n", null);
            assertBatchData("select s::uuid,v::uuid from wide_cast", "\t\n\t\n", 2);
            assertBatchFails("select g::geohash(9c) from wide_cast", "cannot narrow");
            execute("insert into wide_cast (s,v,w) values ('12345678-1234-5678-9abc-123456789abZ','z2345678-1234-5678-9abc-123456789abc','0x10000000000000001')");
            final String w3Str = fmtLong256(1, 1, 0, 0);
            assertBatchData("select s::uuid,v::uuid,w::string,length(w::varchar) from wide_cast",
                    "\t\t" + w1Str + "\t" + w1Str.length() + "\n"
                            + "\t\t\t-1\n"
                            + fmtUuid(Numbers.LONG_NULL, 0x1234567812345678L) + "\t"
                            + fmtUuid(0x9abc123456789abcL, Numbers.LONG_NULL) + "\t"
                            + w3Str + "\t" + w3Str.length() + "\n", 4);
            final Long256Impl w3 = new Long256Impl();
            w3.setAll(1, 1, 0, 0);
            final Long256Impl r1Add = new Long256Impl();
            r1Add.setAll(7, 17, 3, -2);
            final Long256Impl r2Add = new Long256Impl();
            r2Add.setAll(Numbers.LONG_NULL, Numbers.LONG_NULL, 0, 0);
            final Long256Impl sum1 = Long256Impl.add(new Long256Impl(), w1, r1Add);
            final Long256Impl sum3 = Long256Impl.add(new Long256Impl(), w3, r2Add);
            final String r2AddStr = fmtLong256(Numbers.LONG_NULL, Numbers.LONG_NULL, 0, 0);
            assertBatchData("select to_uuid(l,i),to_long128(i,l),to_long256(i,l,h,y),w+to_long256(i,l,h,y) from wide_cast",
                    fmtUuid(17, 7) + "\t" + fmtUuid(7, 17) + "\t" + fmtLong256(7, 17, 3, -2) + "\t"
                            + fmtLong256(sum1.getLong0(), sum1.getLong1(), sum1.getLong2(), sum1.getLong3()) + "\n"
                            + "\t\t" + r2AddStr + "\t\n"
                            + "\t\t" + r2AddStr + "\t"
                            + fmtLong256(sum3.getLong0(), sum3.getLong1(), sum3.getLong2(), sum3.getLong3()) + "\n", 4);
            assertBatchData("select to_uuid(i,l)::varchar,(w+w)::long,to_long256(l,l,l,l)=w from wide_cast",
                    fmtUuid(7, 17) + "\t10\tfalse\n\tnull\ttrue\n\t2\tfalse\n", 3);
            final String mgRow1 = fmtGeoHash(GeoHashes.fromCoordinatesDeg(2.25, -3.5, 5), 5) + "\t"
                    + fmtGeoHash(GeoHashes.fromCoordinatesDeg(2.25, -3.5, 13), 13) + "\t"
                    + fmtGeoHash(GeoHashes.fromCoordinatesDeg(2.25, -3.5, 25), 25) + "\t"
                    + fmtGeoHash(GeoHashes.fromCoordinatesDeg(2.25, -3.5, 53), 53) + "\n";
            final String mgNullRow = fmtGeoHash(GeoHashes.fromCoordinatesDeg(Double.NaN, Double.NaN, 5), 5) + "\t"
                    + fmtGeoHash(GeoHashes.fromCoordinatesDeg(Double.NaN, Double.NaN, 13), 13) + "\t"
                    + fmtGeoHash(GeoHashes.fromCoordinatesDeg(Double.NaN, Double.NaN, 25), 25) + "\t"
                    + fmtGeoHash(GeoHashes.fromCoordinatesDeg(Double.NaN, Double.NaN, 53), 53) + "\n";
            assertBatchData("select make_geohash(d,f,5),make_geohash(d,f,13),make_geohash(d,f,25),make_geohash(d,f,53) from wide_cast",
                    mgRow1 + mgNullRow + mgNullRow, 4);
            assertBatchData("select make_geohash(180.01,f,8),make_geohash(d,91,12) from wide_cast", "\t\n\t\n\t\n", 2);
            assertBatchData("select interval(t,t)::string,interval(t::timestamp_ns,t::timestamp_ns)::string from wide_cast",
                    fmtInterval(100, 100, ColumnType.INTERVAL_TIMESTAMP_MICRO) + "\t"
                            + fmtInterval(100_000, 100_000, ColumnType.INTERVAL_TIMESTAMP_NANO) + "\n\t\n\t\n", 2);
            assertBatchData("select b::symbol,y::symbol,h::symbol,c::symbol,i::symbol,l::symbol,f::symbol,d::symbol,"
                            + "dt::symbol,t::symbol,w::symbol,s::symbol,v::symbol from wide_cast",
                    "true\t-2\t3\t7\t7\t17\t" + fmtFloat(2.25f) + "\t" + fmtDouble(-3.5) + "\t1\t100\t5\t0x1\t0x21\n"
                            + "false\t0\t0\t\t\t\t\t\t\t\t\t\t\n"
                            + "false\t0\t0\t\t\t\t\t\t\t\t1\t12345678-1234-5678-9abc-123456789abZ\tz2345678-1234-5678-9abc-123456789abc\n", 13);
            assertBatch("select count() from wide_cast where (i::symbol)::string='7' and length(s::symbol)>0", "count\n1\n", null);
            assertBatch("select s::symbol k, count() n from wide_cast group by k order by k",
                    "k\tn\n\t1\n0x1\t1\n12345678-1234-5678-9abc-123456789abZ\t1\n", null);
            bindVariableService.setStr(0, "東京");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("select concat($1,s)::symbol n from wide_cast limit 1")) {
                assertFactory("n\n東京0x1\n", f);
                bindVariableService.setStr(0, "ø");
                assertFactory("n\nø0x1\n", f);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchData("select s::regclass, s::regprocedure, varchar(i), null::uuid, null::long256, null::binary from wide_cast",
                    "null\t289208840\t\t\t\t\nnull\t289208840\t\t\t\t\nnull\t289208840\t\t\t\t\n", 6);
            final String pgRow = PGOids.PG_CLASS_OID + "\t\t" + PGOids.PG_NAMESPACE_OID + "\n";
            assertBatchData("select ('pg_' || 'class')::regclass, (null::string)::binary, 'pg_namespace'::regclass from wide_cast",
                    pgRow + pgRow + pgRow, 3);
            assertBatchFails("select s::binary from wide_cast", "unsupported cast");
            assertBatchFails("select 'unsupported'::regclass from wide_cast", "unsupported class");
            execute("insert into wide_cast (s,v) values ('pg_namespace','pg_class'),('pg_class','unrecognized')");
            assertBatchData("select s::regclass,v::regclass,v::regprocedure from wide_cast",
                    "null\tnull\t289208840\nnull\tnull\t289208840\nnull\tnull\t289208840\n"
                            + PGOids.PG_NAMESPACE_OID + "\t" + PGOids.PG_CLASS_OID + "\t289208840\n"
                            + PGOids.PG_CLASS_OID + "\tnull\t289208840\n", 3);
            final String charCast = "select (i+48)::char::long256 w from wide_cast limit 1";
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("create table stored_batch (w long256)");
                execute("insert into stored_batch " + charCast);
                for (String query : new String[]{charCast, "select w from stored_batch"}) {
                    try (RecordCursorFactory factory = select(query); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        final Record rec = cursor.getRecord();
                        Assert.assertEquals(7, rec.getLong256A(0).getLong0());
                        Assert.assertEquals(7, rec.getLong256B(0).getLong0());
                        final StringSink text = new StringSink();
                        rec.getLong256(0, text);
                        TestUtils.assertEquals("0x07", text);
                    }
                }
                assertException("insert into stored_batch select (i+58)::char::long256 from wide_cast limit 1", 0,
                        "inconvertible value: A [CHAR -> LONG]");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            bindVariableService.setStr(0, "0x0123456789abcdef");
            final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("select ($1::long256)::long n from wide_cast limit 1")) {
                assertFactory("n\n81985529216486895\n", f);
                bindVariableService.setStr(0, "0x12");
                assertFactory("n\n18\n", f);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine3);
            }
        });
    }

    @Test
    public void testWideComparisonBindAndColumnTop() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table pairs (i int)");
            execute("insert into pairs values (1)");
            execute("alter table pairs add column v long256");
            execute("insert into pairs values (2,9::long256),(3,12::long256)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                bindVariableService.setLong256(0, 9, 0, 0, 0);
                try (RecordCursorFactory factory = select("select i,v=$1 eq,v<$1 lt,v>=$1 ge from pairs")) {
                    assertFactory("i\teq\tlt\tge\n1\tfalse\tfalse\tfalse\n2\ttrue\tfalse\ttrue\n3\tfalse\tfalse\ttrue\n", factory);
                    bindVariableService.setLong256(0, 12, 0, 0, 0);
                    assertFactory("i\teq\tlt\tge\n1\tfalse\tfalse\tfalse\n2\tfalse\ttrue\tfalse\n3\ttrue\tfalse\ttrue\n", factory);
                    bindVariableService.setLong256(0);
                    assertFactory("i\teq\tlt\tge\n1\ttrue\tfalse\tfalse\n2\tfalse\tfalse\tfalse\n3\tfalse\tfalse\tfalse\n", factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWideComparisonColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table pairs (ts timestamp, a uuid, b uuid, c long128, d long128, v long256, w long256) "
                    + "timestamp(ts) partition by day bypass wal");
            try (TableWriter writer = getWriter("pairs")) {
                for (int i = 0; i < 4103; i++) {
                    final TableWriter.Row row = writer.newRow(i * 60_000_000L);
                    final int k = i % 10;
                    final long p = Long.MIN_VALUE + i;
                    final long q = 17L - i;
                    if (k != 8 && k != 9) {
                        row.putLong128(1, p, q);
                        row.putLong128(3, p, q);
                        row.putLong256(5, p, q, ~p, ~q);
                    }
                    if (k != 7 && k != 9) {
                        row.putLong128(2, k == 1 ? ~p : p, k == 2 ? ~q : q);
                        row.putLong128(4, k == 1 ? ~p : p, k == 2 ? ~q : q);
                        row.putLong256(6, k == 1 ? ~p : p, k == 2 ? ~q : q, k == 3 ? p : ~p, k == 4 ? q : ~q);
                    }
                    row.append();
                }
                writer.commit();
            }
            final String projections = "select a=b,a<>b,a!=b,c=d,c<>d,c!=d,v=w,v<>w,v!=w,v<w,v<=w,v>w,v>=w,"
                    + "not(v<w),not(v>=w),v=null,a=null from pairs";
            final StringBuilder expAll = new StringBuilder();
            final StringBuilder expDesc = new StringBuilder();
            final StringSink expTs = new StringSink();
            expTs.put("ts\n");
            final Long256Impl vVal = new Long256Impl();
            final Long256Impl wVal = new Long256Impl();
            for (int i = 0; i < 4_103; i++) {
                final String row = evalWideComparisonRow(i, vVal, wVal);
                expAll.append(row);
                final int k = i % 10;
                final boolean isANull = (k == 8 || k == 9);
                final boolean isBNull = (k == 7 || k == 9);
                final boolean abEq = (isANull && isBNull) || (!isANull && !isBNull && k != 1 && k != 2);
                if (abEq && !isANull && !isBNull && Long256Util.compare(vVal, wVal) < 0) {
                    MicrosTimestampDriver.INSTANCE.append(expTs, i * 60_000_000L);
                    expTs.put('\n');
                }
            }
            for (int i = 4_102; i >= 0; i--) {
                if ((i * 60_000_000L) % 7 != 0) {
                    expDesc.append(evalWideComparisonRow(i, vVal, wVal));
                }
            }
            assertBatchData(projections, expAll.toString(), 17);
            assertBatchData(projections + " where cast(ts as long) % 7 != 0 order by ts desc", expDesc.toString(), 17);
            assertBatch("select ts from pairs where a=b and v<w", expTs.toString(), "ts");

            final Rnd r1 = new Rnd(42, 7);
            final StringBuilder expR1 = new StringBuilder();
            for (int i = 0; i < 12; i++) {
                final long[] u = drawRndUuid(r1, -1);
                final int k = i % 10;
                final long aLo = (k == 8 || k == 9) ? Numbers.LONG_NULL : Long.MIN_VALUE + i;
                final long aHi = (k == 8 || k == 9) ? Numbers.LONG_NULL : 17L - i;
                final boolean eq = (u[0] == aLo && u[1] == aHi);
                expR1.append(eq).append('\t').append(fmtLong(r1.nextLong())).append('\n');
            }
            assertBatchRandom("select rnd_uuid4() = a, rnd_long() from pairs limit 12",
                    42, 7, expR1.toString(), 2, r1.getSeed0(), r1.getSeed1());

            final Rnd r2 = new Rnd(42, 7);
            final StringSink expR2 = new StringSink();
            for (int i = 0; i < 20; i++) {
                appendRndUuid(r2, -1, expR2);
                expR2.put('\t');
                appendRndUuid(r2, 2, expR2);
                expR2.put('\t').put(fmtLong(r2.nextLong())).put('\n');
            }
            assertBatchRandom("select rnd_uuid4(), rnd_uuid4(2), rnd_long() from pairs limit 20",
                    42, 7, expR2.toString(), 3, r2.getSeed0(), r2.getSeed1());
        });
    }

    @Test
    public void testWideNativeSortReadsPayloadFromPages() throws Exception {
        assertMemoryLeak(() -> {
            final String payload = "z".repeat(2048);
            execute("create table wide as (select x::int id, '" + payload + "'::varchar payload from long_sequence(32768))");
            if (isExplicitRead()) {
                // Without a memory limit, Top-K keeps the 2 KiB payload by locator (64 B threshold), while an
                // unbounded sort copies moderate-width (< 4 KiB) values sequentially to avoid scattered read-back I/O.
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    for (String limit : new String[]{"", " limit 6000", " limit -6000"}) {
                        final String sql = "select id, payload from wide order by id desc" + limit;
                        final int first = limit.contains("-") ? 6_000 : 32_768;
                        final int count = limit.isEmpty() ? 32_768 : 6_000;
                        final StringBuilder expected = new StringBuilder(count * 2060);
                        expected.append("id\tpayload\n");
                        for (int i = 0; i < count; i++) {
                            expected.append(first - i).append('\t').append(payload).append('\n');
                        }
                        final PlanAnalysis evidence = decodeEvidence(compiler, sqlExecutionContext, sql, expected.toString());
                        Assert.assertEquals(sql, limit.isEmpty() ? 0 : 6_000, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    }
                }
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String limit : new String[]{"", " limit 6000", " limit -6000"}) {
                    // Under a tight query memory limit, even unbounded sort falls back to locating >= 64 B payloads:
                    // explicit reads keep a locator of each row the sort keeps, and a copy of its id and of a NULL VARCHAR
                    // entry: all 32,768, or the candidates of the LIMIT up to the batch that reaches a compaction at 12,000.
                    final long kept = limit.isEmpty() ? 32_768 : 11_999 + BATCH_ROW_COUNT;
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, locatorReadLimit(engine, "wide", limit.isEmpty() ? 640L << 10 : 2L << 20,
                            kept, true, limit.isEmpty() ? 1 : 2, new String[]{"payload"}, Integer.BYTES, 16, 0));
                    final int first = limit.contains("-") ? 6000 : 32768;
                    final int count = limit.isEmpty() ? 32768 : 6000;
                    final PlanAnalysis evidence;
                    try (RecordCursorFactory factory = select("select id, payload from wide order by id desc" + limit);
                         BatchMetrics metrics = BatchMetrics.open();
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int i = 0; i < count; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(first - i, cursor.getRecord().getInt(0));
                            Assert.assertEquals(2048, cursor.getRecord().getVarcharA(1).size());
                        }
                        Assert.assertFalse(cursor.hasNext());
                        evidence = metrics.metrics();
                    }
                    if (isExplicitRead()) {
                        Assert.assertEquals("memory-limited sort should locate payload: limit=" + limit,
                                count, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    private static void appendArray1d(StringSink sink, double... elems) {
        sink.put('[');
        for (int i = 0; i < elems.length; i++) {
            if (i > 0) {
                sink.put(',');
            }
            if (Numbers.isFinite(elems[i])) {
                sink.put(elems[i]);
            } else {
                sink.put("null");
            }
        }
        sink.put(']');
    }

    private static boolean compareText(@Nullable String a, @Nullable String b, String op) {
        final boolean isInclusive = op.equals("<=") || op.equals(">=");
        if (a == null || b == null) {
            return isInclusive && a == null && b == null;
        }
        final int cmp = compareCodePoints(a, b);
        return switch (op) {
            case "<" -> cmp < 0;
            case ">" -> cmp > 0;
            case "<=" -> cmp <= 0;
            case ">=" -> cmp >= 0;
            default -> throw new IllegalArgumentException(op);
        };
    }

    private static boolean compareChar(@Nullable String a, @Nullable String b, String op) {
        final char ca = (a == null || a.isEmpty()) ? 0 : a.charAt(0);
        final char cb = (b == null || b.isEmpty()) ? 0 : b.charAt(0);
        if (ca == 0 || cb == 0) {
            return false;
        }
        return switch (op) {
            case "<" -> ca < cb;
            case ">" -> ca > cb;
            case "<=" -> ca <= cb;
            case ">=" -> ca >= cb;
            default -> throw new IllegalArgumentException(op);
        };
    }

    private static int compareCodePoints(String a, String b) {
        int ia = 0, ib = 0;
        final int na = a.length(), nb = b.length();
        while (ia < na && ib < nb) {
            final int ca = a.codePointAt(ia);
            final int cb = b.codePointAt(ib);
            if (ca != cb) {
                return Integer.compare(ca, cb);
            }
            ia += Character.charCount(ca);
            ib += Character.charCount(cb);
        }
        return Integer.compare(na - ia, nb - ib);
    }

    private static String hexDigest(String algorithm, byte[] data) throws Exception {
        final byte[] digest = MessageDigest.getInstance(algorithm).digest(data);
        final StringSink sink = new StringSink();
        for (byte b : digest) {
            final int v = b & 0xFF;
            sink.put(Character.forDigit(v >>> 4, 16));
            sink.put(Character.forDigit(v & 0xF, 16));
        }
        return sink.toString();
    }

    private static boolean likeMatch(@Nullable String text, String pattern, boolean isCaseInsensitive) {
        if (text == null || pattern.isEmpty()) {
            return false;
        }
        final String s = isCaseInsensitive ? toLowerUnit(text) : text;
        final String p = isCaseInsensitive ? toLowerUnit(pattern) : pattern;
        final int[] sCp = s.codePoints().toArray();
        // Parse pattern code points with backslash escapes
        final IntList pCp = new IntList();
        final IntList pKind = new IntList(); // 0=literal, 1=%, 2=_
        for (int i = 0; i < p.length(); ) {
            final int cp = p.codePointAt(i);
            i += Character.charCount(cp);
            if (cp == '\\' && i < p.length()) {
                final int next = p.codePointAt(i);
                i += Character.charCount(next);
                pCp.add(next);
                pKind.add(0);
            } else if (cp == '%') {
                pCp.add(cp);
                pKind.add(1);
            } else if (cp == '_') {
                pCp.add(cp);
                pKind.add(2);
            } else {
                pCp.add(cp);
                pKind.add(0);
            }
        }
        final int sn = sCp.length;
        final int pn = pCp.size();
        final boolean[][] dp = new boolean[sn + 1][pn + 1];
        dp[0][0] = true;
        for (int j = 1; j <= pn; j++) {
            if (pKind.getQuick(j - 1) == 1) {
                dp[0][j] = dp[0][j - 1];
            }
        }
        for (int i = 1; i <= sn; i++) {
            for (int j = 1; j <= pn; j++) {
                final int kind = pKind.getQuick(j - 1);
                if (kind == 1) {
                    dp[i][j] = dp[i][j - 1] || dp[i - 1][j];
                } else if (kind == 2 || sCp[i - 1] == pCp.getQuick(j - 1)) {
                    dp[i][j] = dp[i - 1][j - 1];
                }
            }
        }
        return dp[sn][pn];
    }

    private static int nextRndInt(Rnd rnd, int lo, int hi, int nanRate) {
        if ((rnd.nextInt() % (nanRate + 1)) == 1) {
            return Numbers.INT_NULL;
        }
        return lo + rnd.nextPositiveInt() % (hi - lo + 1);
    }

    private static @Nullable String nextRndStr(Rnd rnd, int lo, int hi, int nullRate) {
        if ((rnd.nextInt() % (nullRate + 1)) == 1) {
            return null;
        }
        final int len = lo == hi ? lo : lo + rnd.nextPositiveInt() % (hi - lo + 1);
        return rnd.nextChars(len).toString();
    }

    private static @Nullable String nextRndVarchar(Rnd rnd, int lo, int hi, int nullRate) {
        if ((rnd.nextInt() % (nullRate + 1)) == 1) {
            return null;
        }
        final int len = lo == hi ? lo : lo + rnd.nextPositiveInt() % (hi - lo + 1);
        final Utf8StringSink sink = new Utf8StringSink();
        if (lo != hi && rnd.nextBoolean()) {
            rnd.nextUtf8AsciiStr(len, sink);
        } else {
            rnd.nextUtf8Str(len, sink);
        }
        return sink.toString();
    }

    private static @Nullable String padCodePoints(@Nullable String str, int len, @Nullable String fill, boolean isLeft) {
        if (str == null || len < 0 || fill == null || fill.isEmpty()) {
            return null;
        }
        final int[] strCp = str.codePoints().toArray();
        final int strLen = strCp.length;
        if (len <= strLen) {
            final int from = isLeft ? 0 : strLen - len;
            return new String(strCp, from, len);
        }
        final int[] fillCp = fill.codePoints().toArray();
        final int padLen = len - strLen;
        final int[] out = new int[len];
        if (isLeft) {
            for (int i = 0; i < padLen; i++) {
                out[i] = fillCp[i % fillCp.length];
            }
            System.arraycopy(strCp, 0, out, padLen, strLen);
        } else {
            System.arraycopy(strCp, 0, out, 0, strLen);
            for (int i = 0; i < padLen; i++) {
                out[strLen + i] = fillCp[i % fillCp.length];
            }
        }
        return new String(out, 0, len);
    }

    private static @Nullable String padUtf16(@Nullable String str, int len, @Nullable String fill, boolean isLeft) {
        if (str == null || len < 0 || fill == null || fill.isEmpty()) {
            return null;
        }
        final int strLen = str.length();
        if (len <= strLen) {
            return isLeft ? str.substring(0, len) : str.substring(strLen - len);
        }
        final int padLen = len - strLen;
        final StringBuilder sb = new StringBuilder(len);
        if (!isLeft) {
            sb.append(str);
        }
        for (int i = 0; i < padLen; i++) {
            sb.append(fill.charAt(i % fill.length()));
        }
        if (isLeft) {
            sb.append(str);
        }
        return sb.toString();
    }

    private static @Nullable String renderBar(double value, double min, double max, int maxWidth) {
        if (Double.isNaN(value) || Double.isNaN(min) || Double.isNaN(max) || maxWidth <= 0 || min >= max) {
            return null;
        }
        final double clamped = Math.max(min, Math.min(max, value));
        final double filled = ((clamped - min) / (max - min)) * maxWidth;
        final int wholeChars = (int) filled;
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < wholeChars; i++) {
            sb.append('█');
        }
        if (wholeChars < maxWidth) {
            final int fracIndex = (int) ((filled - wholeChars) * 8);
            if (fracIndex > 0) {
                sb.append("▏▎▍▌▋▊▉█".charAt(fracIndex - 1));
            }
        }
        return sb.toString();
    }

    private static void appendArrayReductionRow(StringBuilder sb, long x) {
        final double[] vals = {(double) x, (double) (x + 1)};
        final double sum = x + (x + 1.0);
        final double avg = sum / 2.0;
        final double stdSamp = welfordStdDev(vals, false);
        final double stdPop = welfordStdDev(vals, true);
        final double dotB = x * 0.5 + (x + 1.0) * 2.5;
        final double dotScalar = x * (double) x + (x + 1.0) * (double) x;
        sb.append(x).append("\t2\t")
                .append(fmtDouble(avg)).append('\t')
                .append(fmtDouble(sum)).append('\t')
                .append(fmtDouble(x)).append('\t')
                .append(fmtDouble(x + 1)).append('\t')
                .append(fmtDouble(stdSamp)).append('\t')
                .append(fmtDouble(stdPop)).append('\t')
                .append(fmtDouble(stdSamp)).append("\t3\t")
                .append(fmtDouble(dotB)).append('\t')
                .append(fmtDouble(dotScalar)).append('\n');
    }

    private static void appendDecCmp(StringBuilder sb, @Nullable BigDecimal a, @Nullable BigDecimal b) {
        final boolean eq = (a == null && b == null) || (a != null && b != null && a.compareTo(b) == 0);
        final boolean lt = a != null && b != null && a.compareTo(b) < 0;
        final boolean le = (a == null && b == null) || (a != null && b != null && a.compareTo(b) <= 0);
        final boolean gt = a != null && b != null && a.compareTo(b) > 0;
        final boolean ge = (a == null && b == null) || (a != null && b != null && a.compareTo(b) >= 0);
        sb.append(eq).append('\t')
                .append(!eq).append('\t')
                .append(!eq).append('\t')
                .append(lt).append('\t')
                .append(le).append('\t')
                .append(gt).append('\t')
                .append(ge).append('\t')
                .append(!lt).append('\t')
                .append(!ge).append('\n');
    }

    private static void assertBatchRowIdsDropped(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            TableToken table,
            String expected
    ) throws Exception {
        withQueryEngine(QueryEngine.BATCH, context, () -> {
            try (RecordCursorFactory factory = compiler.compile(sql, context, table).getRecordCursorFactory()) {
                Assert.assertFalse(sql, factory.supportsUpdateRowId(table));
                TestUtils.assertEquals(sql, expected, print(factory, context));
                TestUtils.assertEquals(sql, expected, print(factory, context));
            }
        });
    }

    private static int compareSymbolAsc(@Nullable String a, @Nullable String b) {
        if (a == null && b == null) {
            return 0;
        }
        if (a == null) {
            return -1;
        }
        if (b == null) {
            return 1;
        }
        return compareCodePoints(a, b);
    }

    private static String decFmt(@Nullable BigDecimal v) {
        return v == null ? "" : v.toPlainString();
    }

    private static @Nullable BigDecimal decRound(
            @Nullable BigDecimal a,
            int scaleA,
            @Nullable Integer k,
            boolean isConstScale,
            RoundingMode mode
    ) {
        if (a == null || k == null) {
            return null;
        }
        final int outScale = isConstScale ? (k >= scaleA ? scaleA : Math.max(k, 0)) : scaleA;
        if (k >= scaleA) {
            return a.setScale(outScale);
        }
        return a.setScale(k, mode).setScale(outScale);
    }

    private static String fmtDouble(double v) {
        if (!Numbers.isFinite(v)) {
            return "null";
        }
        final StringSink sink = new StringSink();
        sink.put(v);
        return sink.toString();
    }

    private static String fmtFloat(float v) {
        if (!Numbers.isFinite(v)) {
            return "null";
        }
        final StringSink sink = new StringSink();
        sink.put(v);
        return sink.toString();
    }

    private static String[] buildSegmentFrameLookupExpected() {
        final StringBuilder asof = new StringBuilder("id\tid1\n");
        final StringBuilder horizon = new StringBuilder("id\toffset\tid1\n");
        for (int mx = 1; mx <= 100_000; mx++) {
            final int key = (mx * 7) % 5_000;
            final int maxQ0 = Math.min(1_000_000, 51 + 10 * (mx - 1));
            int rem0 = (maxQ0 - key) % 5_000;
            if (rem0 < 0) {
                rem0 += 5_000;
            }
            final int q0 = maxQ0 - rem0;
            final String q0s = q0 >= 1 ? Integer.toString(q0) : "null";
            asof.append(mx).append('\t').append(q0s).append('\n');

            final int maxQm1 = Math.min(1_000_000, 41 + 10 * (mx - 1));
            int remM1 = (maxQm1 - key) % 5_000;
            if (remM1 < 0) {
                remM1 += 5_000;
            }
            final int qm1 = maxQm1 - remM1;
            horizon.append(mx).append("\t-1000000\t").append(qm1 >= 1 ? Integer.toString(qm1) : "null").append('\n');
            horizon.append(mx).append("\t0\t").append(q0s).append('\n');
        }
        return new String[]{asof.toString(), horizon.toString()};
    }

    private static String fmtIPv4(int v) {
        if (v == Numbers.IPv4_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        Numbers.intToIPv4Sink(sink, v);
        return sink.toString();
    }

    private static void hashSplitAssertBatchOpenFailuresReleaseSharedObjects(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String[][] sqlAndExpected
    ) throws Exception {
        final AtomicInteger steps = new AtomicInteger();
        final AtomicInteger failedStep = new AtomicInteger();
        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
            if (stage == BatchTestHooks.OPEN_STEP && steps.incrementAndGet() == failedStep.get()) {
                throw CairoException.nonCritical().put("injected open failure");
            }
        });
        try {
            for (String[] entry : sqlAndExpected) {
                final String sql = entry[0];
                final String expected = entry[1];
                final boolean isUnordered = "unordered".equals(entry[2]);
                final String expectedNorm = isUnordered ? sortedRows(expected) : expected;
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    int failures = 0;
                    for (int step = 1; ; step++) {
                        steps.set(0);
                        failedStep.set(step);
                        try {
                            final String rows = printFactoryRows(factory, context);
                            Assert.assertTrue(sql + ": step " + step + " failed nothing", steps.get() < step);
                            TestUtils.assertEquals(sql, expectedNorm, isUnordered ? sortedRows(rows) : rows);
                            break;
                        } catch (CairoException e) {
                            TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected open failure");
                            failures++;
                        } finally {
                            failedStep.set(0);
                        }
                        Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                        final String afterRows = printFactoryRows(factory, context);
                        TestUtils.assertEquals(sql, expectedNorm, isUnordered ? sortedRows(afterRows) : afterRows);
                    }
                    Assert.assertTrue(sql, failures > 2);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        } finally {
            engine.getBatchTestHooks().setPendingInjection(null);
        }
    }

    private static String fmtInt(int v) {
        return v == Numbers.INT_NULL ? "null" : Integer.toString(v);
    }

    private static String fmtLong(long v) {
        return v == Numbers.LONG_NULL ? "null" : Long.toString(v);
    }

    private static String nullCellForType(int colType) {
        return switch (ColumnType.tagOf(colType)) {
            case ColumnType.BOOLEAN -> "false";
            case ColumnType.BYTE, ColumnType.SHORT -> "0";
            case ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.ARRAY,
                 ColumnType.NULL -> "null";
            default -> "";
        };
    }

    private static double welfordStdDev(double[] vals, boolean isPop) {
        int count = 0;
        double mean = 0;
        double m2 = 0;
        for (double v : vals) {
            if (Numbers.isFinite(v)) {
                final double oldMean = mean;
                mean += (v - mean) / ++count;
                m2 += (v - mean) * (v - oldMean);
            }
        }
        if (isPop) {
            return count == 0 ? Double.NaN : Math.sqrt(m2 / count);
        }
        return count < 2 ? Double.NaN : Math.sqrt(m2 / (count - 1));
    }

    private static @Nullable String rightCodePoints(@Nullable String str, int count) {
        if (str == null || count == Numbers.INT_NULL) {
            return null;
        }
        final int[] cp = str.codePoints().toArray();
        final int keep = Chars.sliceLength(cp.length, count);
        return new String(cp, cp.length - keep, keep);
    }

    private static String toLowerUnit(String s) {
        final StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            sb.append(Character.toLowerCase(s.charAt(i)));
        }
        return sb.toString();
    }

    private static String toUpperUnit(String s) {
        final StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            sb.append(Character.toUpperCase(s.charAt(i)));
        }
        return sb.toString();
    }

    private void assertBatchData(String sql, String expectedData, int expectedColumns) throws Exception {
        assertBatchData(sql, expectedData, expectedColumns, null, false);
    }

    private void assertBatchData(
            String sql,
            String expectedData,
            int expectedColumns,
            @Nullable String timestamp,
            boolean isDescending
    ) throws Exception {
        final StringSink expected = new StringSink();
        withQueryEngine(QueryEngine.BATCH, () -> {
            try (RecordCursorFactory factory = select(sql)) {
                final RecordMetadata metadata = factory.getMetadata();
                Assert.assertEquals(sql, expectedColumns, metadata.getColumnCount());
                CursorPrinter.println(metadata, expected);
            }
        });
        expected.put(expectedData);
        assertBatch(sql, expected.toString(), timestamp, isDescending);
    }

    private void assertBatchDataUnordered(String sql, String expectedData, int expectedColumns) throws Exception {
        final StringSink expected = new StringSink();
        final String[] timestamp = new String[1];
        final boolean[] isDescending = new boolean[1];
        withQueryEngine(QueryEngine.BATCH, () -> {
            try (RecordCursorFactory factory = select(sql)) {
                final RecordMetadata metadata = factory.getMetadata();
                Assert.assertEquals(sql, expectedColumns, metadata.getColumnCount());
                CursorPrinter.println(metadata, expected);
                final int tsIndex = metadata.getTimestampIndex();
                if (tsIndex >= 0) {
                    timestamp[0] = metadata.getColumnName(tsIndex);
                    isDescending[0] = factory.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
                }
            }
        });
        expected.put(expectedData);
        assertBatchUnordered(sql, expected.toString(), timestamp[0], isDescending[0]);
    }

    private static double refGeoDistance(double lat1, double lon1, double lat2, double lon2, double metersPerDegLon) {
        final double dx = (lon2 - lon1) * metersPerDegLon;
        final double dy = (lat2 - lat1) * 111_320.0;
        return Math.sqrt(dx * dx + dy * dy);
    }

    private static double refGeoMetersPerDegLon(double latitude) {
        return 111_320.0 * Math.cos(Math.toRadians(latitude));
    }

    private static boolean refGeoWithinRadius(double lat, double lon, double centerLat, double centerLon, double metersPerDegLon, double radiusSq) {
        final double dx = (lon - centerLon) * metersPerDegLon;
        final double dy = (lat - centerLat) * 111_320.0;
        final double diff = radiusSq - (dx * dx + dy * dy);
        return !Double.isNaN(diff) && diff >= 0.0;
    }

    private static boolean refWithinBox(double x, double y, double minX, double minY, double maxX, double maxY) {
        return x >= minX && x <= maxX && y >= minY && y <= maxY;
    }

    private static boolean refWithinRadius(double x, double y, double centerX, double centerY, double radiusSq) {
        final double dx = x - centerX;
        final double dy = y - centerY;
        final double diff = radiusSq - (dx * dx + dy * dy);
        return !Double.isNaN(diff) && diff >= 0.0;
    }

    private void assertBatchDoesNotSort(String sql, String expected, @Nullable String timestamp, boolean isDescending) throws Exception {
        assertBatch(sql, expected, timestamp, isDescending);
        final String plan = explainBatch(sql);
        Assert.assertFalse(sql + "\n" + plan, plan.contains("Sort") || plan.contains("Top K"));
    }

    private void assertBatchOperandFixedRebinds(String sql, OperandFixedBinding[] bindings, String[] expected) throws Exception {
        Assert.assertEquals(bindings.length, expected.length);
        bindVariableService.clear();
        bindings[0].bind(bindVariableService);
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory batch = select(sql)) {
            for (int i = 0; i < bindings.length; i++) {
                bindVariableService.clear();
                bindings[i].bind(bindVariableService);
                TestUtils.assertEquals(sql + " binding=" + i, expected[i], print(batch));
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
            bindVariableService.clear();
        }
    }

    private static void assertBatchJitFilterBindsFoldedOperandColumns(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        engine.execute("""
                CREATE TABLE jf AS (
                    SELECT (x % 5)::BYTE b, CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 11 - 5)::INT END i, x % 4 l,
                        (x % 9 - 4) / 2.0 d, CASE WHEN x % 17 = 0 THEN NULL ELSE CAST(x % 7 - 3 AS FLOAT) END f, x k,
                        (x * 28_800_000L)::TIMESTAMP ts
                    FROM long_sequence(9_000)
                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
        engine.execute("ALTER TABLE jf CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-02'", context);
        engine.execute("ALTER TABLE jf ADD COLUMN t BYTE", context);
        engine.execute("""
                INSERT INTO jf (b, i, l, d, f, k, ts, t)
                SELECT (x % 5)::BYTE, x::INT, x % 4, x / 4.0, CAST(x % 7 - 3 AS FLOAT), 9_000 + x,
                    '1970-01-04T00:00:01'::TIMESTAMP + x * 1_000_000L, (x % 3)::BYTE
                FROM long_sequence(100)""", context);
        TestUtils.assertEquals("""
                name\tisParquet
                1970-01-01\ttrue
                1970-01-02\tfalse
                1970-01-03\tfalse
                1970-01-04\tfalse
                """, printBatch(compiler, context, "SELECT name, isParquet FROM table_partitions('jf')"));

        final StringBuilder q1 = new StringBuilder("b\tk\n");
        final StringBuilder q2 = new StringBuilder("i\tk\n");
        final StringBuilder q3 = new StringBuilder("l\tk\n");
        final StringBuilder q4 = new StringBuilder("d\tk\n");
        final StringBuilder q5 = new StringBuilder("t\tk\n");
        final long[] q6Counts = new long[5];
        final long[][] q7Counts = new long[4][5];
        final StringBuilder q8 = new StringBuilder("k\n");
        for (int r = 1; r <= 9_100; r++) {
            final boolean isFirst = r <= 9_000;
            final int x = isFirst ? r : r - 9_000;
            final byte b = (byte) (x % 5);
            final int i = isFirst ? (x % 13 == 0 ? Numbers.INT_NULL : x % 11 - 5) : x;
            final long l = x % 4;
            final double d = isFirst ? (x % 9 - 4) / 2.0 : x / 4.0;
            final boolean isFNull = isFirst && x % 17 == 0;
            final long k = r;
            final byte t = isFirst ? 0 : (byte) (x % 3);
            if (isFNull || k > 8_000) {
                q1.append(b).append('\t').append(k).append('\n');
                q8.append(k).append('\n');
            }
            if (k > 8_000) {
                q2.append(fmtInt(i)).append('\t').append(k).append('\n');
            }
            if (k < 100) {
                q3.append(l).append('\t').append(k).append('\n');
            }
            if (k < 50) {
                q4.append(fmtDouble(d)).append('\t').append(k).append('\n');
            }
            if (isFNull || k > 9_050 || k < 10) {
                q5.append(t).append('\t').append(k).append('\n');
            }
            if (isFNull || k > 8_500) {
                q6Counts[b]++;
            }
            if (isFNull || k > 8_900) {
                q7Counts[(int) l][b]++;
            }
        }
        final StringBuilder q6 = new StringBuilder("b\tc\n");
        for (int b = 0; b < 5; b++) {
            if (q6Counts[b] > 0) {
                q6.append(b).append('\t').append(q6Counts[b]).append('\n');
            }
        }
        final StringBuilder q7 = new StringBuilder("e0\te1\tg0\ta0\n");
        long totalQ7 = 0;
        final long[] lTotals = new long[4];
        for (int l = 0; l < 4; l++) {
            for (int b = 0; b < 5; b++) {
                if (q7Counts[l][b] > 0) {
                    q7.append(l).append('\t').append(b).append("\t0\t").append(q7Counts[l][b]).append('\n');
                    lTotals[l] += q7Counts[l][b];
                    totalQ7 += q7Counts[l][b];
                }
            }
        }
        if (totalQ7 > 0) {
            q7.append("null\t0\t1\t").append(totalQ7).append('\n');
        }
        for (int l = 0; l < 4; l++) {
            if (lTotals[l] > 0) {
                q7.append(l).append("\t0\t1\t").append(lTotals[l]).append('\n');
            }
        }

        final String[] sqls = {
                "SELECT b, k FROM jf WHERE (b - null) >= f OR k > 8_000",
                "SELECT i, k FROM jf WHERE (i - null) >= d OR k > 8_000",
                "SELECT l, k FROM jf WHERE (l + null) < f OR k < 100",
                "SELECT d, k FROM jf WHERE (d * null) > f OR k < 50",
                "SELECT t, k FROM jf WHERE (t - null) >= f OR k > 9_050 OR k < 10",
                "SELECT b, count() c FROM jf WHERE (b - null) >= f OR k > 8_500 GROUP BY b ORDER BY b",
                "SELECT l e0, b e1, grouping_id(b) g0, count() a0 FROM jf WHERE (b - null) >= f OR k > 8_900 GROUP BY ROLLUP(l, b) ORDER BY g0, e0, e1",
                "SELECT k FROM jf WHERE (b - null) >= f OR k > 8_000"
        };
        final String[] expecteds = {
                q1.toString(), q2.toString(), q3.toString(), q4.toString(),
                q5.toString(), q6.toString(), q7.toString(), q8.toString()
        };
        final int jitMode = context.getJitMode();
        final QueryEngine previousEngine = context.getQueryEngine();
        final StringSink actual = new StringSink();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            for (int q = 0; q < sqls.length; q++) {
                final String sql = sqls[q];
                for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    context.setJitMode(mode);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        Assert.assertFalse(sql, factory.usesCompiledFilter());
                        for (int execution = 0; execution < 2; execution++) {
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                actual.clear();
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                TestUtils.assertEquals(sql, expecteds[q], actual);
                            }
                        }
                    }
                }
            }
        } finally {
            context.setJitMode(jitMode);
            context.setQueryEngine(previousEngine);
        }
    }

    private static String[] buildKeyOrderedLimitExpected(boolean isParquet) {
        final List<Integer> k2Asc = new ArrayList<>();
        final List<Integer> k7Asc = new ArrayList<>();
        for (int x = 28_801; x <= 57_600; x++) {
            final int rem = x % 10;
            if (rem == 2) {
                k2Asc.add(x);
            } else if (rem == 7) {
                k7Asc.add(x);
            }
        }
        final List<Integer> sAscTsAsc = new ArrayList<>(k2Asc.size() + k7Asc.size());
        sAscTsAsc.addAll(k2Asc);
        sAscTsAsc.addAll(k7Asc);

        final List<Integer> sAscTsAscMod7 = new ArrayList<>();
        for (int x : sAscTsAsc) {
            if (x % 7 == 3) {
                sAscTsAscMod7.add(x);
            }
        }

        final List<Integer> sDescTsDesc = new ArrayList<>(k2Asc.size() + k7Asc.size());
        for (int i = k7Asc.size() - 1; i >= 0; i--) {
            sDescTsDesc.add(k7Asc.get(i));
        }
        for (int i = k2Asc.size() - 1; i >= 0; i--) {
            sDescTsDesc.add(k2Asc.get(i));
        }

        final List<Integer> sDescTsAscMod7 = new ArrayList<>();
        for (int x : k7Asc) {
            if (x % 7 == 3) {
                sDescTsAscMod7.add(x);
            }
        }
        for (int x : k2Asc) {
            if (x % 7 == 3) {
                sDescTsAscMod7.add(x);
            }
        }

        final Comparator<Integer> byV = Comparator.comparingLong(x -> ((long) x * 7_919L) % 90_001L);
        final Comparator<Integer> bySDescThenId = (a, b) -> {
            final int cmp = Integer.compare(b % 10, a % 10);
            return cmp != 0 ? cmp : Integer.compare(a, b);
        };
        final Comparator<Integer> byWThenId = (a, b) -> {
            final int cmp = Integer.compare(a % 37, b % 37);
            return cmp != 0 ? cmp : Integer.compare(a, b);
        };
        final Comparator<Integer> byWDescThenSThenId = (a, b) -> {
            int cmp = Integer.compare(b % 37, a % 37);
            if (cmp != 0) {
                return cmp;
            }
            cmp = Integer.compare(a % 10, b % 10);
            return cmp != 0 ? cmp : Integer.compare(a, b);
        };
        final Comparator<Integer> byWDescThenSThenParquetBwdTie = (a, b) -> {
            int cmp = Integer.compare(b % 37, a % 37);
            if (cmp != 0) {
                return cmp;
            }
            cmp = Integer.compare(a % 10, b % 10);
            if (cmp != 0) {
                return cmp;
            }
            cmp = Integer.compare((b - 28_801) / 1_000, (a - 28_801) / 1_000);
            return cmp != 0 ? cmp : Integer.compare(a, b);
        };

        return new String[]{
                formatKeyOrderedRows(sortSlice(sAscTsAsc, 100, byV), 0, 100),
                formatKeyOrderedRows(sortSlice(sAscTsAscMod7, 500, byV.reversed()), 0, 500),
                formatKeyOrderedRows(sortSlice(sAscTsAsc, 5_000, byV), 10, 40),
                formatKeyOrderedRows(sortSlice(sDescTsDesc, 5_000, byV), 4_990, 5_000),
                formatKeyOrderedRows(sortSlice(sAscTsAsc, 100, bySDescThenId), 0, 100),
                formatKeyOrderedRows(sortSlice(sAscTsAsc, 5_000, bySDescThenId), 0, 5_000),
                formatKeyOrderedRows(sortSlice(sAscTsAsc, 5_000, byWThenId), 0, 5_000),
                formatKeyOrderedRows(sortSlice(sDescTsAscMod7, 5_000, byWDescThenSThenId), 0, 5_000),
                formatKeyOrderedRows(sortSlice(sDescTsDesc, 5_000, isParquet ? byWDescThenSThenParquetBwdTie : byWDescThenSThenId), 0, 5_000),
        };
    }

    private static List<Integer> sortSlice(List<Integer> src, int limit, Comparator<Integer> cmp) {
        final List<Integer> list = new ArrayList<>(src.subList(0, Math.min(limit, src.size())));
        list.sort(cmp);
        return list;
    }

    private static String formatKeyOrderedRows(List<Integer> ids, int lo, int hi) {
        final StringBuilder sb = new StringBuilder("id\ts\tv\tw\tn\n");
        final int end = Math.min(hi, ids.size());
        for (int i = Math.min(lo, end); i < end; i++) {
            final int x = ids.get(i);
            sb.append(x).append("\tk").append(x % 10).append('\t')
                    .append(((long) x * 7_919L) % 90_001L).append('\t')
                    .append(x % 37).append("\ttext of ").append(x).append('\n');
        }
        return sb.toString();
    }

    private static String fmtInterval(long lo, long hi, int intervalType) {
        final StringSink sink = new StringSink();
        new Interval(lo, hi).toSink(sink, intervalType);
        return sink.toString();
    }

    private static String fmtSlice1d(int pgLo, int pgHi) {
        final int lo = Math.max(0, pgLo - 1);
        final int hi = Math.min(4, pgHi - 1);
        final StringBuilder sb = new StringBuilder("[");
        for (int i = lo; i < hi; i++) {
            if (i > lo) {
                sb.append(',');
            }
            sb.append(i + 1).append(".0");
        }
        sb.append(']');
        return sb.toString();
    }

    private record IndexTableSnapshot(
            boolean isSymSecond,
            long[] ts,
            @Nullable String[] sym,
            long[] v,
            int[] w,
            LinkedHashMap<String, Integer> symKeyOrder
    ) {
        String starHeader() {
            return isSymSecond ? "ts\tsym\tv\tw\n" : "ts\tv\tw\tsym\n";
        }

        void appendStarRow(StringSink sink, int r) {
            MicrosTimestampDriver.INSTANCE.append(sink, ts[r]);
            if (isSymSecond) {
                sink.put('\t');
                if (sym[r] != null) {
                    sink.put(sym[r]);
                }
                sink.put('\t').put(v[r]).put('\t').put(fmtInt(w[r])).put('\n');
            } else {
                sink.put('\t').put(v[r]).put('\t').put(fmtInt(w[r])).put('\t');
                if (sym[r] != null) {
                    sink.put(sym[r]);
                }
                sink.put('\n');
            }
        }
    }

    private static IndexTableSnapshot snapshotIndexTable(RecordCursorFactory factory, SqlExecutionContext context, boolean isSymSecond) throws SqlException {
        final LongList tsList = new LongList();
        final List<String> symList = new ArrayList<>();
        final LongList vList = new LongList();
        final IntList wList = new IntList();
        final LinkedHashMap<String, Integer> symKeyOrder = new LinkedHashMap<>();
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                tsList.add(rec.getTimestamp(0));
                final CharSequence cs = rec.getSymA(1);
                final String s = cs == null ? null : cs.toString();
                symList.add(s);
                if (s != null && !symKeyOrder.containsKey(s)) {
                    symKeyOrder.put(s, symKeyOrder.size());
                }
                vList.add(rec.getLong(2));
                wList.add(rec.getInt(3));
            }
        }
        final int n = symList.size();
        final long[] ts = new long[n];
        final String[] sym = symList.toArray(new String[0]);
        final long[] v = new long[n];
        final int[] w = new int[n];
        for (int i = 0; i < n; i++) {
            ts[i] = tsList.getQuick(i);
            v[i] = vList.getQuick(i);
            w[i] = wList.getQuick(i);
        }
        return new IndexTableSnapshot(isSymSecond, ts, sym, v, w, symKeyOrder);
    }

    private static boolean matchesIndexPredicate(@Nullable String sym, int keyIdx, @Nullable String bindParam) {
        return switch (keyIdx) {
            case 0 -> "AB".equals(sym);
            case 1 -> Objects.equals(bindParam, sym);
            case 2 -> "AA".equals(sym) || "C".equals(sym);
            case 3 -> !"AB".equals(sym);
            case 4 -> sym != null && !"AB".equals(sym);
            case 5 -> sym == null || "C".equals(sym) || "Z".equals(sym) || "AA".equals(sym);
            case 6 -> sym != null && sym.startsWith("A");
            case 7, 8 -> sym == null || !sym.startsWith("A");
            case 9 -> sym == null;
            case 10 -> "Q".equals(sym);
            case 11 -> "Q".equals(sym) || "AA".equals(sym);
            default -> throw new AssertionError(keyIdx);
        };
    }

    private static @Nullable String indexQueryTimestamp(int queryIdx) {
        if (queryIdx >= 12 * 13) {
            return null;
        }
        final int shape = queryIdx % 13;
        return switch (shape) {
            case 0, 1, 2, 3, 8, 9, 10 -> "ts";
            default -> null;
        };
    }

    private static boolean indexQueryIsDesc(int queryIdx) {
        return queryIdx < 12 * 13 && (queryIdx % 13) == 8;
    }

    private static String evalIndexQuery(IndexTableSnapshot data, int queryIdx, @Nullable String bindParam) throws NumericException {
        final long d01 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
        final long d02 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-02");
        final long d02_12 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-02T12");
        final long d04 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-04");
        final long d05 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-05");
        final long d07_12 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-07T12");
        final long d08 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-08");
        final long d09 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-09");

        final StringSink sink = new StringSink();
        if (queryIdx == 12 * 13 || queryIdx == 12 * 13 + 1) {
            final boolean isDesc = queryIdx == 12 * 13 + 1;
            final long lo = isDesc ? d01 : d04;
            final long hi = isDesc ? d02 : d05;
            final List<Integer> rows = new ArrayList<>();
            for (int r = 0; r < data.ts.length; r++) {
                if (data.ts[r] >= lo && data.ts[r] < hi) {
                    rows.add(r);
                }
            }
            rows.sort((a, b) -> {
                final int cmp = isDesc ? compareSymbolAsc(data.sym[b], data.sym[a]) : compareSymbolAsc(data.sym[a], data.sym[b]);
                return cmp != 0 ? cmp : (isDesc ? Long.compare(data.ts[b], data.ts[a]) : Long.compare(data.ts[a], data.ts[b]));
            });
            sink.put(data.starHeader());
            for (int r : rows) {
                data.appendStarRow(sink, r);
            }
            return sink.toString();
        }

        final int keyIdx = queryIdx / 13;
        final int shape = queryIdx % 13;
        final List<Integer> rows = new ArrayList<>();
        for (int r = 0; r < data.ts.length; r++) {
            if (!matchesIndexPredicate(data.sym[r], keyIdx, bindParam)) {
                continue;
            }
            final long ts = data.ts[r];
            final boolean ok = switch (shape) {
                case 1 -> data.v[r] % 3 == 0;
                case 2, 6 -> ts >= d04 && ts < d05;
                case 3 -> ts > d02_12 && ts < d07_12;
                case 7 -> ts >= d08 && ts < d09;
                case 12 -> data.v[r] > 1_000;
                default -> true;
            };
            if (ok) {
                rows.add(r);
            }
        }
        switch (shape) {
            case 4, 6 -> rows.sort((a, b) -> {
                final int cmp = compareSymbolAsc(data.sym[a], data.sym[b]);
                return cmp != 0 ? cmp : Long.compare(data.ts[a], data.ts[b]);
            });
            case 5 -> rows.sort((a, b) -> {
                final int cmp = compareSymbolAsc(data.sym[b], data.sym[a]);
                return cmp != 0 ? cmp : Long.compare(data.ts[a], data.ts[b]);
            });
            case 7 -> rows.sort((a, b) -> {
                final int cmp = compareSymbolAsc(data.sym[b], data.sym[a]);
                return cmp != 0 ? cmp : Long.compare(data.ts[b], data.ts[a]);
            });
            case 8 -> rows.sort((a, b) -> Long.compare(data.ts[b], data.ts[a]));
            default -> {
            }
        }
        if (shape == 11) {
            sink.put("sym\tv\n");
            for (int r : rows) {
                if (data.sym[r] != null) {
                    sink.put(data.sym[r]);
                }
                sink.put('\t').put(data.v[r]).put('\n');
            }
            return sink.toString();
        }
        if (shape == 12) {
            sink.put("v\tw\n");
            for (int r : rows) {
                sink.put(data.v[r]).put('\t').put(fmtInt(data.w[r])).put('\n');
            }
            return sink.toString();
        }
        final int start = shape == 10 ? Math.max(0, rows.size() - 5) : 0;
        final int end = shape == 9 ? Math.min(5, rows.size()) : rows.size();
        sink.put(data.starHeader());
        for (int i = start; i < end; i++) {
            data.appendStarRow(sink, rows.get(i));
        }
        return sink.toString();
    }

    private static String evalIndexSampleByDay(IndexTableSnapshot data, String symVal) {
        final long dayMicros = 86_400_000_000L;
        final TreeMap<Long, long[]> buckets = new TreeMap<>();
        for (int r = 0; r < data.ts.length; r++) {
            if (symVal.equals(data.sym[r])) {
                final long day = Math.floorDiv(data.ts[r], dayMicros) * dayMicros;
                final long[] fl = buckets.get(day);
                if (fl == null) {
                    buckets.put(day, new long[]{data.v[r], data.v[r]});
                } else {
                    fl[1] = data.v[r];
                }
            }
        }
        final StringSink sink = new StringSink();
        sink.put("ts\tfirst\tlast\n");
        for (Map.Entry<Long, long[]> e : buckets.entrySet()) {
            MicrosTimestampDriver.INSTANCE.append(sink, e.getKey());
            sink.put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
        }
        return sink.toString();
    }

    private static List<String> distinctSymList(IndexTableSnapshot data, long tsLo, long tsHi) {
        final Set<String> present = new HashSet<>();
        boolean hasNull = false;
        for (int r = 0; r < data.ts.length; r++) {
            final long ts = data.ts[r];
            if (ts >= tsLo && ts < tsHi) {
                if (data.sym[r] == null) {
                    hasNull = true;
                } else {
                    present.add(data.sym[r]);
                }
            }
        }
        final List<String> ordered = new ArrayList<>();
        for (String sym : data.symKeyOrder.keySet()) {
            if (present.contains(sym)) {
                ordered.add(sym);
            }
        }
        if (hasNull) {
            ordered.add(null);
        }
        return ordered;
    }

    private static String distinctSymsInKeyOrder(IndexTableSnapshot data, long tsLo, long tsHi) {
        final StringBuilder sb = new StringBuilder("sym\n");
        for (String sym : distinctSymList(data, tsLo, tsHi)) {
            sb.append(sym == null ? "" : sym).append('\n');
        }
        return sb.toString();
    }

    private static IntList filterIndexTimestampOrderPredicate(IndexTableSnapshot data, int predIdx) {
        final IntList out = new IntList();
        for (int r = 0; r < data.ts.length; r++) {
            final String sym = data.sym[r];
            final boolean ok = switch (predIdx) {
                case 0, 1 -> "AB".equals(sym);
                case 2 -> sym == null;
                case 3 -> "AA".equals(sym) || "C".equals(sym) || "AB".equals(sym);
                case 4 -> sym == null || "AA".equals(sym);
                case 5 -> !"Q".equals(sym);
                case 6 -> sym != null && !"Q".equals(sym);
                case 7 -> sym == null || "C".equals(sym) || "Z".equals(sym) || "AA".equals(sym);
                case 8 -> sym != null && sym.startsWith("A");
                default -> throw new AssertionError(predIdx);
            };
            if (ok) {
                out.add(r);
            }
        }
        return out;
    }

    private static String formatIndexRowsTsSymV(IndexTableSnapshot data, IntList matched, boolean isDesc, int lo, int hi) {
        final StringSink sink = new StringSink();
        sink.put("ts\tsym\tv\n");
        final int n = matched.size();
        final int start = Math.min(lo, n);
        final int end = Math.min(hi, n);
        for (int i = start; i < end; i++) {
            final int r = matched.getQuick(isDesc ? n - 1 - i : i);
            MicrosTimestampDriver.INSTANCE.append(sink, data.ts[r]);
            sink.put('\t');
            if (data.sym[r] != null) {
                sink.put(data.sym[r]);
            }
            sink.put('\t').put(data.v[r]).put('\n');
        }
        return sink.toString();
    }

    private static String evalIndexSpliceJoin(IndexTableSnapshot master, IntList masterRows, IndexTableSnapshot slave) {
        final StringSink sink = new StringSink();
        sink.put("ts\tsym\tv\tts1\tsym1\tv1\tw\n");
        final Map<String, Integer> lastMaster = new HashMap<>();
        final Map<String, Integer> lastSlave = new HashMap<>();
        int mi = 0;
        int si = 0;
        final int mn = masterRows.size();
        final int sn = slave.ts.length;
        while (mi < mn || si < sn) {
            if (mi < mn && (si >= sn || master.ts[masterRows.getQuick(mi)] < slave.ts[si])) {
                final int mr = masterRows.getQuick(mi++);
                final String key = master.sym[mr];
                lastMaster.put(key, mr);
                appendSpliceJoinRow(sink, master, mr, slave, lastSlave.getOrDefault(key, -1));
            } else if (si < sn && (mi >= mn || slave.ts[si] < master.ts[masterRows.getQuick(mi)])) {
                final int sr = si++;
                final String key = slave.sym[sr];
                lastSlave.put(key, sr);
                appendSpliceJoinRow(sink, master, lastMaster.getOrDefault(key, -1), slave, sr);
            } else {
                // Equal timestamp; timestamps are strictly unique within each side
                final int mr = masterRows.getQuick(mi++);
                final int sr = si++;
                final String mk = master.sym[mr];
                final String sk = slave.sym[sr];
                if (Objects.equals(mk, sk)) {
                    lastMaster.put(mk, mr);
                    lastSlave.put(sk, sr);
                    appendSpliceJoinRow(sink, master, mr, slave, sr);
                } else {
                    lastMaster.put(mk, mr);
                    lastSlave.put(sk, sr);
                    appendSpliceJoinRow(sink, master, lastMaster.getOrDefault(sk, -1), slave, sr);
                    appendSpliceJoinRow(sink, master, mr, slave, lastSlave.getOrDefault(mk, -1));
                }
            }
        }
        return sink.toString();
    }

    private static void appendSpliceJoinRow(StringSink sink, IndexTableSnapshot master, int mr, IndexTableSnapshot slave, int sr) {
        if (mr < 0) {
            sink.put("\t\tnull\t");
        } else {
            MicrosTimestampDriver.INSTANCE.append(sink, master.ts[mr]);
            sink.put('\t');
            if (master.sym[mr] != null) {
                sink.put(master.sym[mr]);
            }
            sink.put('\t').put(master.v[mr]).put('\t');
        }
        if (sr < 0) {
            sink.put("\t\tnull\tnull\n");
        } else {
            MicrosTimestampDriver.INSTANCE.append(sink, slave.ts[sr]);
            sink.put('\t');
            if (slave.sym[sr] != null) {
                sink.put(slave.sym[sr]);
            }
            sink.put('\t').put(slave.v[sr]).put('\t').put(fmtInt(slave.w[sr])).put('\n');
        }
    }

    private static String filterSnapshotAaCDay(IndexTableSnapshot data, long tsLo, long tsHi) {
        final StringSink sink = new StringSink();
        sink.put(data.starHeader());
        for (int r = 0; r < data.ts.length; r++) {
            if (data.ts[r] >= tsLo && data.ts[r] < tsHi && ("AA".equals(data.sym[r]) || "C".equals(data.sym[r]))) {
                data.appendStarRow(sink, r);
            }
        }
        return sink.toString();
    }

    private static void appendConvertedIndexRow(StringSink sink, @Nullable String sym, int x, long ts) {
        if (sym != null) {
            sink.put(sym);
        }
        sink.put('\t').put(x).put('\t').put(x % 7).put('\t');
        MicrosTimestampDriver.INSTANCE.append(sink, ts);
        sink.put('\n');
    }

    private static void appendPrimitiveMathRow(StringBuilder sb, long x) {
        final byte b = (byte) (x % 255 - 127);
        final short s = (short) (x % 65536 - 32768);
        final int rawI = (int) (x % 9 - 4);
        final int i = rawI == 3 ? Numbers.INT_NULL : rawI;
        final long rawL = x % 7 - 3;
        final long l = rawL == 2 ? Numbers.LONG_NULL : rawL;
        final double rawD = (x % 21 - 10) / 4.0;
        final float f = (float) rawD;
        final double d = rawD == 1.0 ? Double.NaN : rawD;

        final int absI = i == Numbers.INT_NULL ? Numbers.INT_NULL : Math.abs(i);
        final long absL = l == Numbers.LONG_NULL ? Numbers.LONG_NULL : Math.abs(l);
        final short absS = (short) Math.abs(s);
        final byte absB = (byte) Math.abs(b);
        final double absD = Math.abs(d);
        final byte negB = (byte) -b;
        final short negS = (short) -s;
        final byte signB = (byte) Integer.signum(b);
        final short signS = (short) Integer.signum(s);
        final int signI = i == Numbers.INT_NULL ? Numbers.INT_NULL : Integer.signum(i);
        final long signL = l == Numbers.LONG_NULL ? Numbers.LONG_NULL : Long.signum(l);
        final float signF = Math.signum(f);
        final double signD = d == -0.0d ? 0.0d : Math.signum(d);

        final int remI = (i == Numbers.INT_NULL || i == 0) ? Numbers.INT_NULL : 0;
        final long remL = (l == Numbers.LONG_NULL || l == 0) ? Numbers.LONG_NULL : 0;
        final float remF = f % f;
        final double remD = d % d;
        final int bitNotI = i == Numbers.INT_NULL ? Numbers.INT_NULL : ~i;
        final long bitNotL = l == Numbers.LONG_NULL ? Numbers.LONG_NULL : ~l;
        final int bitAndI = i;
        final long bitAndL = l;
        final int bitOrI = i;
        final long bitOrL = l;
        final int bitXorI = i == Numbers.INT_NULL ? Numbers.INT_NULL : 0;
        final long bitXorL = l == Numbers.LONG_NULL ? Numbers.LONG_NULL : 0;

        final double ceilD = Math.ceil(d);
        final float ceilF = (float) Math.ceil(f);
        final double floorD = Math.floor(d);
        final float floorF = (float) Math.floor(f);
        final double cotVal = 1.0 / StrictMath.tan(d);
        final double cotD = Numbers.isFinite(cotVal) ? cotVal : Double.NaN;
        final double round0 = Numbers.isFinite(d) ? Math.round(d) : Double.NaN;
        final double roundI = evalDoubleRound(d, i, 0);
        final double roundNeg1 = evalDoubleRound(d, -1, 0);
        final double roundDownI = evalDoubleRound(d, i, 1);
        final double roundHalfEvenI = evalDoubleRound(d, i, 2);
        final double roundUpI = evalDoubleRound(d, i, 3);

        sb.append(x).append('\t')
                .append(fmtInt(absI)).append('\t')
                .append(fmtLong(absL)).append('\t')
                .append(absS).append('\t')
                .append(absB).append('\t')
                .append(fmtDouble(absD)).append('\t')
                .append(negB).append('\t')
                .append(negS).append('\t')
                .append(signB).append('\t')
                .append(signS).append('\t')
                .append(fmtInt(signI)).append('\t')
                .append(fmtLong(signL)).append('\t')
                .append(fmtFloat(signF)).append('\t')
                .append(fmtDouble(signD)).append('\t')
                .append(fmtInt(remI)).append('\t')
                .append(fmtLong(remL)).append('\t')
                .append(fmtFloat(remF)).append('\t')
                .append(fmtDouble(remD)).append('\t')
                .append(fmtInt(bitNotI)).append('\t')
                .append(fmtLong(bitNotL)).append('\t')
                .append(fmtInt(bitAndI)).append('\t')
                .append(fmtLong(bitAndL)).append('\t')
                .append(fmtInt(bitOrI)).append('\t')
                .append(fmtLong(bitOrL)).append('\t')
                .append(fmtInt(bitXorI)).append('\t')
                .append(fmtLong(bitXorL)).append('\t')
                .append(fmtDouble(ceilD)).append('\t')
                .append(fmtFloat(ceilF)).append('\t')
                .append(fmtDouble(ceilD)).append('\t')
                .append(fmtFloat(ceilF)).append('\t')
                .append(fmtDouble(floorD)).append('\t')
                .append(fmtFloat(floorF)).append('\t')
                .append(fmtDouble(StrictMath.acos(d))).append('\t')
                .append(fmtDouble(StrictMath.asin(d))).append('\t')
                .append(fmtDouble(StrictMath.atan(d))).append('\t')
                .append(fmtDouble(StrictMath.atan2(d, f))).append('\t')
                .append(fmtDouble(StrictMath.sin(d))).append('\t')
                .append(fmtDouble(StrictMath.cos(d))).append('\t')
                .append(fmtDouble(StrictMath.tan(d))).append('\t')
                .append(fmtDouble(cotD)).append('\t')
                .append(fmtDouble(StrictMath.toDegrees(d))).append('\t')
                .append(fmtDouble(StrictMath.toRadians(d))).append('\t')
                .append(fmtDouble(StrictMath.exp(d))).append('\t')
                .append(fmtDouble(StrictMath.log(d))).append('\t')
                .append(fmtDouble(StrictMath.log10(d))).append('\t')
                .append(fmtDouble(StrictMath.pow(d, 2.0))).append('\t')
                .append(fmtDouble(StrictMath.sqrt(d))).append('\t')
                .append(fmtDouble(round0)).append('\t')
                .append(fmtDouble(roundI)).append('\t')
                .append(fmtDouble(round0)).append('\t')
                .append(fmtDouble(roundNeg1)).append('\t')
                .append(fmtDouble(roundDownI)).append('\t')
                .append(fmtDouble(roundHalfEvenI)).append('\t')
                .append(fmtDouble(roundUpI)).append("\tnull\n");
    }

    private static double evalDoubleRound(double d, int scale, int mode) {
        if (Numbers.isNull(d) || scale == Numbers.INT_NULL) {
            return Double.NaN;
        }
        try {
            return switch (mode) {
                case 0 -> Numbers.roundHalfUp(d, scale);
                case 1 -> Numbers.roundDown(d, scale);
                case 2 -> Numbers.roundHalfEven(d, scale);
                case 3 -> Numbers.roundUp(d, scale);
                default -> throw new AssertionError(mode);
            };
        } catch (NumericException e) {
            return Double.NaN;
        }
    }

    private static byte nextRndByte(Rnd rnd, int lo, int hi) {
        final byte blo = (byte) lo;
        final byte range = (byte) (hi - lo + 1);
        final short s = rnd.nextShort();
        return s < 0 ? (byte) (blo - s % range) : (byte) (blo + s % range);
    }

    private static short nextRndShort(Rnd rnd, int lo, int hi) {
        final short slo = (short) lo;
        final short range = (short) (hi - lo + 1);
        final short s = rnd.nextShort();
        return s < 0 ? (short) (slo - s % range) : (short) (slo + s % range);
    }

    private static long nextRndLong(Rnd rnd, long lo, long hi, int nanRate) {
        if ((rnd.nextInt() % (nanRate + 1)) == 1) {
            return Numbers.LONG_NULL;
        }
        return lo + rnd.nextPositiveLong() % (hi - lo + 1);
    }

    private static float nextRndFloat(Rnd rnd, int nanRate) {
        if (nanRate >= 0 && (rnd.nextInt() % (nanRate + 1)) == 1) {
            return Float.NaN;
        }
        return rnd.nextFloat();
    }

    private static double nextRndDouble(Rnd rnd, int nanRate) {
        if (nanRate >= 0 && (rnd.nextInt() % (nanRate + 1)) == 1) {
            return Double.NaN;
        }
        return rnd.nextDouble();
    }

    private static int nextRndIPv4Range(Rnd rnd, int lo, int hi, int nullRate) {
        if ((rnd.nextInt() % (nullRate + 1)) == 1) {
            return Numbers.IPv4_NULL;
        }
        return lo + rnd.nextPositiveInt() % (hi - lo + 1);
    }

    private static void appendPrimitiveRandomAllRow(
            StringSink sink,
            int x,
            Rnd rnd,
            long dateLo,
            long dateHi,
            long tsLo,
            long tsHi,
            long nsLo,
            long nsHi,
            int ipLo,
            int ipHi
    ) {
        sink.put(x).put('\t')
                .put(rnd.nextBoolean()).put('\t')
                .put(nextRndByte(rnd, 20, 127)).put('\t')
                .put(nextRndByte(rnd, -12, 78)).put('\t')
                .put(rnd.nextChar()).put('\t')
                .put(rnd.nextShort()).put('\t')
                .put(nextRndShort(rnd, -100, 10)).put('\t')
                .put(fmtInt(rnd.nextInt())).put('\t')
                .put(fmtInt(nextRndInt(rnd, -10_000, 32_767, 2))).put('\t')
                .put(fmtLong(rnd.nextLong())).put('\t')
                .put(fmtLong(nextRndLong(rnd, -100_000, 230_040, 0))).put('\t')
                .put(fmtFloat(nextRndFloat(rnd, -1))).put('\t')
                .put(fmtFloat(nextRndFloat(rnd, 3))).put('\t')
                .put(fmtDouble(nextRndDouble(rnd, -1))).put('\t')
                .put(fmtDouble(nextRndDouble(rnd, 1))).put('\t');
        MillisTimestampDriver.INSTANCE.append(sink, rnd.nextPositiveLong() % 10_000_000L);
        sink.put('\t');
        final long d2 = nextRndLong(rnd, dateLo, dateHi, 3);
        if (d2 != Numbers.LONG_NULL) {
            MillisTimestampDriver.INSTANCE.append(sink, d2);
        }
        sink.put('\t');
        final long t1 = nextRndLong(rnd, tsLo, tsHi, 2);
        if (t1 != Numbers.LONG_NULL) {
            MicrosTimestampDriver.INSTANCE.append(sink, t1);
        }
        sink.put('\t');
        final long t2 = nextRndLong(rnd, nsLo, nsHi, 1);
        if (t2 != Numbers.LONG_NULL) {
            NanosTimestampDriver.INSTANCE.append(sink, t2);
        }
        sink.put('\t').put(fmtIPv4(rnd.nextInt())).put('\t')
                .put(fmtIPv4(nextRndIPv4Range(rnd, ipLo, ipHi, 1))).put('\n');
    }

    private static void appendRndDecimal(Rnd rnd, int precision, int scale, int nullRate, StringSink sink) {
        if ((rnd.nextInt() % (nullRate + 1)) == 1) {
            return;
        }
        if (precision <= 2) {
            final byte range = (byte) Numbers.getMaxValue(precision);
            Decimals.append((byte) (rnd.nextPositiveInt() % range), precision, scale, sink);
        } else if (precision <= 4) {
            final short range = (short) Numbers.getMaxValue(precision);
            Decimals.append((short) (rnd.nextPositiveInt() % range), precision, scale, sink);
        } else if (precision <= 9) {
            final int range = (int) Numbers.getMaxValue(precision);
            Decimals.append(rnd.nextPositiveInt() % range, precision, scale, sink);
        } else if (precision <= 18) {
            final long range = Numbers.getMaxValue(precision);
            Decimals.append(rnd.nextPositiveLong() % range, precision, scale, sink);
        } else if (precision <= 38) {
            final int highPrecision = precision - Numbers.getPrecision(Long.MAX_VALUE) - 1;
            final long highRange = highPrecision > 0 ? Numbers.getMaxValue(highPrecision) : 0;
            final long hi = highRange > 0 ? rnd.nextPositiveLong() % highRange : 0;
            final long lo = rnd.nextLong();
            Decimals.append(hi, lo, precision, scale, sink);
        } else {
            final int maxLongPrecision = Numbers.getPrecision(Long.MAX_VALUE);
            final int hhPrecision = Math.max(precision - 3 * maxLongPrecision - 1, 0);
            final long hhRange = hhPrecision > 0 ? Numbers.getMaxValue(hhPrecision) : 0;
            final int hlPrecision = Math.max(precision - 2 * maxLongPrecision - 1, 0);
            final long hlRange = hlPrecision > 0 ? Numbers.getMaxValue(hlPrecision) : 0;
            final long hh = hhRange > 0 ? rnd.nextPositiveLong() % hhRange : 0;
            final long hl = hlRange > 0 ? rnd.nextPositiveLong() % hlRange : 0;
            final long lh = rnd.nextLong();
            final long ll = rnd.nextLong();
            Decimals.append(hh, hl, lh, ll, precision, scale, sink);
        }
    }

    private record RndArray(int[] shape, double[] data) {
        void appendJson(StringBuilder sb) {
            if (data.length == 0) {
                sb.append("[]");
                return;
            }
            appendJsonDim(sb, 0, 0);
        }

        private int appendJsonDim(StringBuilder sb, int dim, int offset) {
            final int len = shape[dim];
            sb.append('[');
            if (dim == shape.length - 1) {
                for (int i = 0; i < len; i++) {
                    if (i > 0) {
                        sb.append(',');
                    }
                    sb.append(fmtDouble(data[offset + i]));
                }
                sb.append(']');
                return offset + len;
            }
            int pos = offset;
            for (int i = 0; i < len; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                pos = appendJsonDim(sb, dim + 1, pos);
            }
            sb.append(']');
            return pos;
        }

        double kahanSum() {
            double value = Double.NaN;
            double correction = 0.0;
            for (double element : data) {
                if (Numbers.isFinite(element)) {
                    if (correction == 0 && Numbers.isNull(value)) {
                        value = 0;
                    }
                    final double y = element - correction;
                    final double sum = value + y;
                    correction = sum - value - y;
                    value = sum;
                }
            }
            return value;
        }
    }

    private static RndArray nextRndDoubleArray(Rnd rnd, int maxDims, int nanRate, int maxDimLen, @Nullable int[] fixedDims) {
        final int[] shape;
        if (fixedDims != null) {
            shape = fixedDims;
        } else {
            final int dimCount = (int) Math.exp(rnd.nextDouble() * Math.log(maxDims - 1)) + 1;
            shape = new int[dimCount];
            for (int i = 0; i < dimCount; i++) {
                shape[i] = (int) Math.exp(rnd.nextDouble() * Math.log(maxDimLen)) + 1;
            }
        }
        int size = 1;
        for (int len : shape) {
            size *= len;
        }
        final double[] data = new double[size];
        for (int i = 0; i < size; i++) {
            if (nanRate > 0 && rnd.nextInt(nanRate) == 0) {
                data[i] = Double.NaN;
            } else {
                data[i] = rnd.nextDouble();
            }
        }
        return new RndArray(shape, data);
    }

    private static String[] buildRndPool(Rnd rnd, int count, int lo, int hi) {
        final String[] pool = new String[count];
        for (int i = 0; i < count; i++) {
            final int len = lo == hi ? lo : lo + rnd.nextPositiveInt() % (hi - lo + 1);
            pool[i] = rnd.nextChars(len).toString();
        }
        return pool;
    }

    private static @Nullable String nextRndPoolSymbol(Rnd rnd, String[] pool, int nullRate) {
        if ((rnd.nextPositiveInt() % (nullRate + 1)) == 1) {
            return null;
        }
        return pool[rnd.nextPositiveInt() % pool.length];
    }

    private static @Nullable String nextRndPoolStr(Rnd rnd, String[] pool, int nullRate) {
        if (nullRate > 0 && (rnd.nextPositiveInt() % nullRate) == 0) {
            return null;
        }
        return pool[rnd.nextPositiveInt() % pool.length];
    }

    private static DoubleList buildWeightedCumulative(double... weights) {
        double total = 0.0;
        for (double w : weights) {
            total += w;
        }
        final DoubleList cum = new DoubleList(weights.length);
        cum.setPos(weights.length);
        double running = 0.0;
        for (int i = 0; i < weights.length; i++) {
            running += weights[i] / total;
            cum.setQuick(i, running);
        }
        return cum;
    }

    private static DoubleList buildZipfCumulative(int count, double alpha) {
        double sum = 0.0;
        for (int i = 1; i <= count; i++) {
            sum += 1.0 / Math.pow(i, alpha);
        }
        final DoubleList cum = new DoubleList(count);
        cum.setPos(count);
        double running = 0.0;
        for (int i = 0; i < count; i++) {
            running += (1.0 / Math.pow(i + 1, alpha)) / sum;
            cum.setQuick(i, running);
        }
        return cum;
    }

    private static int pickCumulative(DoubleList cum, Rnd rnd) {
        final double u = rnd.nextDouble();
        int idx = cum.binarySearch(u, Vect.BIN_SEARCH_SCAN_UP);
        if (idx >= 0) {
            return idx;
        }
        idx = -idx - 1;
        return idx < cum.size() ? idx : cum.size() - 1;
    }

    private static void appendRndBinFormatted(Rnd rnd, long lo, long hi, int nullRate, StringSink sink) {
        if (nullRate >= 0 && (rnd.nextPositiveInt() % (nullRate + 1)) == 1) {
            return;
        }
        final int len = (int) (lo == hi ? lo : lo + rnd.nextPositiveLong() % (hi - lo + 1));
        final byte[] bytes = new byte[len];
        for (int i = 0; i < len; i++) {
            bytes[i] = rnd.nextByte();
        }
        Chars.toSink(new BinarySequence() {
            @Override
            public byte byteAt(long index) {
                return bytes[(int) index];
            }

            @Override
            public long length() {
                return bytes.length;
            }
        }, sink);
    }

    private static long[] drawRndUuid(Rnd rnd, int nullRate) {
        long lo = rnd.nextLong();
        if (nullRate >= 0 && (lo % (nullRate + 1)) == 1) {
            return new long[]{Numbers.LONG_NULL, Numbers.LONG_NULL};
        }
        lo = (lo & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L;
        long hi = rnd.nextLong();
        hi = (hi & 0xFFFFFFFFFFFF0FFFL) | 0x0000000000004000L;
        return new long[]{lo, hi};
    }

    private static void appendRndUuid(Rnd rnd, int nullRate, StringSink sink) {
        final long[] lh = drawRndUuid(rnd, nullRate);
        if (!Uuid.isNull(lh[0], lh[1])) {
            new Uuid(lh[0], lh[1]).toSink(sink);
        }
    }

    private static void appendGeoHash(long hash, int bits, StringSink sink) {
        if (bits % 5 == 0) {
            GeoHashes.appendCharsUnsafe(hash, bits / 5, sink);
        } else {
            GeoHashes.appendBinaryStringUnsafe(hash, bits, sink);
        }
    }

    private static String buildRandomBinaryConsumerExpected(int firstBranchRows, boolean isFirstFiltered, boolean hasSecondBranch, int firstLimit) {
        final StringSink out = new StringSink();
        int index = 0;
        final Rnd r1 = new Rnd(42, 17);
        int emitted = 0;
        for (int r = 0; r < firstBranchRows && emitted < firstLimit; r++) {
            final long v = r1.nextLong();
            if (isFirstFiltered && v >= 0) {
                continue;
            }
            appendRandomBinaryConsumerRow(out, r1, v, index++);
            emitted++;
        }
        if (hasSecondBranch) {
            final Rnd r2 = new Rnd(42, 17);
            for (int r = 0; r < 1_300; r++) {
                final long v = r2.nextLong();
                appendRandomBinaryConsumerRow(out, r2, v, index++);
            }
        }
        return out.toString();
    }

    private static void appendRandomBinaryConsumerRow(StringSink out, Rnd rnd, long v, int index) {
        out.put(v).put(',');
        if (index % 3 == 0) {
            if ((rnd.nextPositiveInt() % 4) == 1) {
                out.put(-1);
            } else {
                out.put(10L + rnd.nextPositiveLong() % 15_991L);
            }
        } else if (index % 3 == 1) {
            if ((rnd.nextPositiveInt() % 4) != 1) {
                final long len = 10L + rnd.nextPositiveLong() % 15_991L;
                final byte b0 = rnd.nextByte();
                final byte b1 = rnd.nextByte();
                out.put(len).put(',').put(b0).put(',').put(b1);
            }
        }
        out.put('\n');
    }

    private void assertBatchFails(String sql, String expectedMessage) throws Exception {
        withQueryEngine(QueryEngine.BATCH, () -> TestUtils.assertContains(failure(sql), expectedMessage));
    }

    private void assertBatchParquetPartitions(String table, int expectedCount) throws Exception {
        assertBatch("SELECT count() c FROM table_partitions('" + table + "') WHERE isParquet", "c\n" + expectedCount + "\n", null);
    }

    private void assertBatchRandom(
            String sql,
            long seed0,
            long seed1,
            String expectedData,
            int expectedColumns,
            long expectedSeed0,
            long expectedSeed1
    ) throws Exception {
        final Rnd rnd = new Rnd();
        sqlExecutionContext.setRandom(rnd);
        try {
            withQueryEngine(QueryEngine.BATCH, () -> {
                final StringSink actual = new StringSink();
                final StringSink header = new StringSink();
                try (RecordCursorFactory factory = select(sql)) {
                    final RecordMetadata metadata = factory.getMetadata();
                    Assert.assertEquals(sql, expectedColumns, metadata.getColumnCount());
                    CursorPrinter.println(metadata, header);
                    for (int run = 0; run < 2; run++) {
                        rnd.reset(seed0, seed1);
                        actual.clear();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(cursor, metadata, actual);
                        }
                        TestUtils.assertEquals(sql, header.toString() + expectedData, actual);
                        Assert.assertEquals(sql + " seed0", expectedSeed0, rnd.getSeed0());
                        Assert.assertEquals(sql + " seed1", expectedSeed1, rnd.getSeed1());
                    }
                }
            });
        } finally {
            sqlExecutionContext.setRandom(null);
        }
    }

    private void assertBatchRowsBeforeError(String sql, String prefix, String error) throws Exception {
        withQueryEngine(QueryEngine.BATCH, () -> assertRowsBeforeError(sql, prefix, error));
    }

    private String explainBatch(String sql) throws Exception {
        return printBatch("EXPLAIN " + sql);
    }

    private String printBatch(String sql) throws Exception {
        final StringSink out = new StringSink();
        withQueryEngine(QueryEngine.BATCH, () -> printSql(sql, out));
        return out.toString();
    }

    private static void assertBatchParallelTwice(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws Exception {
        withQueryEngine(QueryEngine.BATCH, context, () -> {
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 2; i++) {
                    TestUtils.assertEquals(sql, expected, print(factory, context));
                }
            }
        });
    }

    private static void assertBatchSortRebindings(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            Integer[] sortedX,
            boolean hasPayload,
            long[][] bindings,
            long memoryLimit
    ) throws Exception {
        context.getBindVariableService().setLong(0, 0);
        context.getBindVariableService().setLong(1, 21);
        context.setQueryEngine(QueryEngine.BATCH);
        final int n = sortedX.length;
        try (RecordCursorFactory batch = select(compiler, sql, context)) {
            for (long[] bounds : bindings) {
                context.getBindVariableService().setLong(0, bounds[0]);
                context.getBindVariableService().setLong(1, bounds[1]);
                long lo = bounds[0];
                long hi = bounds[1];
                if (lo > hi && (Numbers.sameSign(lo, hi) || (lo < 0 && hi == 0))) {
                    final long tmp = lo;
                    lo = hi;
                    hi = tmp;
                }
                final int start;
                final int end;
                if (lo < 0) {
                    start = (int) Math.max(0, n + lo);
                    end = (int) Math.max(start, Math.min(n, n + hi));
                } else if (hi < 0) {
                    start = (int) Math.min(n, lo);
                    end = (int) Math.max(start, n + hi);
                } else {
                    start = (int) Math.min(n, lo);
                    end = (int) Math.max(start, Math.min(n, hi));
                }
                final StringBuilder expected = new StringBuilder(hasPayload ? "x\tk\tv\n" : "x\tk\n");
                for (int idx = start; idx < end; idx++) {
                    final int x = sortedX[idx];
                    expected.append(x).append('\t').append(x % 9 == 0 ? "null" : Integer.toString(x % 13));
                    if (hasPayload) {
                        final String xs = Integer.toString(x);
                        expected.append('\t').append("z".repeat(2048 - xs.length())).append(xs);
                    }
                    expected.append('\n');
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, memoryLimit);
                try (RecordCursor cursor = batch.getCursor(context)) {
                    TestUtils.assertCursor(expected.toString(), cursor, batch.getMetadata(), true, sink);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                Assert.assertNull(context.getMemoryTracker());
            }
        }
    }

    private static void assertBatchSymbolReaders(
            SqlCompiler compiler,
            SqlExecutionContext context,
            int workers,
            String sourceSql,
            long[] srcX,
            String[] srcF
    ) throws Exception {
        final String join = "SELECT a.x, a.f, b.s FROM (@) a JOIN ds b ON a.x = b.x ORDER BY a.x";
        final String plan = explainBatch(compiler, context, join.replace("@", sourceSql));
        Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Join", workers));
        final int n = srcX.length;
        final Map<String, Long> fCounts = new HashMap<>();
        final Map<String, Long> fSums = new HashMap<>();
        for (int i = 0; i < n; i++) {
            fCounts.merge(srcF[i], 1L, Long::sum);
            fSums.merge(srcF[i], srcX[i], Long::sum);
        }
        final Map<String, IntList> dsLt100BySym = new HashMap<>();
        for (int bx = 1; bx < 100; bx++) {
            dsLt100BySym.computeIfAbsent(dsSym(bx), ignored -> new IntList()).add(bx);
        }
        final StringBuilder r1 = new StringBuilder("x\tf\ts\n");
        final StringBuilder r2 = new StringBuilder("x\tf\n");
        final StringBuilder r3 = new StringBuilder("x\tf\n");
        final StringBuilder r4 = new StringBuilder("x\tc\n");
        final StringBuilder r5 = new StringBuilder("x\ty\n");
        final StringBuilder r9 = new StringBuilder("x\tf\tc\n");
        for (int i = 0; i < n; i++) {
            final long x = srcX[i];
            final String f = srcF[i];
            final String fs = f == null ? "" : f;
            r2.append(x).append('\t').append(fs).append('\n');
            r9.append(x).append('\t').append(fs).append('\t').append(fCounts.get(f)).append('\n');
            if (x >= 1 && x <= 20_000) {
                final String bs = dsSym((int) x);
                r1.append(x).append('\t').append(fs).append('\t').append(bs == null ? "" : bs).append('\n');
                r3.append(x).append('\t').append(fs).append('\n');
                if (f != null && f.length() == 3) {
                    r4.append(x).append('\t').append(f).append('-').append(bs == null ? "" : bs).append('\n');
                }
            } else if (f != null && f.length() == 3) {
                r4.append(x).append('\t').append(f).append("-\n");
            }
            final IntList matchingB = dsLt100BySym.get(f);
            if (matchingB != null) {
                for (int j = 0, m = matchingB.size(); j < m; j++) {
                    r5.append(x).append('\t').append(matchingB.getQuick(j)).append('\n');
                }
            }
        }
        final List<String> distinctF = new ArrayList<>(fCounts.keySet());
        distinctF.sort(BatchEngineScanAndParquetTest::compareSymbolAsc);
        final StringBuilder r6 = new StringBuilder("f\tc\ts\n");
        final StringBuilder r7 = new StringBuilder("f\n");
        for (String f : distinctF) {
            final String fs = f == null ? "" : f;
            r6.append(fs).append('\t').append(fCounts.get(f)).append('\t').append(fSums.get(f)).append('\n');
            r7.append(fs).append('\n');
        }
        final Set<String> unionSet = new HashSet<>(distinctF);
        unionSet.add(null);
        for (int k = 0; k < 23; k++) {
            unionSet.add("v" + k);
        }
        final List<String> unionList = new ArrayList<>(unionSet);
        unionList.sort(BatchEngineScanAndParquetTest::compareSymbolAsc);
        final StringBuilder r8 = new StringBuilder("f\n");
        for (String f : unionList) {
            r8.append(f == null ? "" : f).append('\n');
        }
        final String[][] readers = {
                {join, r1.toString()},
                {"SELECT x, f FROM (@) ORDER BY x", r2.toString()},
                {"SELECT b.x, a.f FROM ds b JOIN (@) a ON a.x = b.x ORDER BY b.x", r3.toString()},
                {"SELECT a.x, a.f || '-' || b.s c FROM (@) a LEFT JOIN ds b ON a.x = b.x WHERE length(a.f) = 3 ORDER BY a.x", r4.toString()},
                {"SELECT a.x, b.x y FROM (@) a JOIN ds b ON a.f = b.sy WHERE b.x < 100 ORDER BY a.x, b.x", r5.toString()},
                {"SELECT f, count() c, sum(x) s FROM (@) GROUP BY f ORDER BY f", r6.toString()},
                {"SELECT DISTINCT f FROM (@) ORDER BY f", r7.toString()},
                {"SELECT f FROM (@) UNION SELECT sy FROM ds ORDER BY f", r8.toString()},
                {"SELECT x, f, count() OVER (PARTITION BY f) c FROM (@) ORDER BY x", r9.toString()}
        };
        for (String[] reader : readers) {
            assertBatchParallelTwice(compiler, context, reader[0].replace("@", sourceSql), reader[1]);
        }
    }

    private static @Nullable BigDecimal dqDecimal(int colIdx, long id) {
        if (id % 11 == 0) {
            return null;
        }
        return switch (colIdx) {
            case 0 -> BigDecimal.valueOf(id % 90);
            case 1 -> BigDecimal.valueOf(id % 900, 1);
            case 2 -> BigDecimal.valueOf(id % 5_000);
            case 3 -> BigDecimal.valueOf(id - 3_000);
            case 4 -> BigDecimal.valueOf(id * 7L);
            case 5 -> BigDecimal.valueOf(-id);
            default -> throw new IllegalArgumentException("colIdx=" + colIdx);
        };
    }

    private static @Nullable String dsSym(int x) {
        return x % 7 == 0 ? null : "v" + (x % 23);
    }

    private static String evalDqCountSum(java.util.function.LongPredicate predicate) {
        long count = 0;
        long sum = 0;
        for (long id = 1; id <= 6_000; id++) {
            if (predicate.test(id)) {
                count++;
                sum += id;
            }
        }
        return "c\ts\n" + count + "\t" + (count > 0 ? sum : "null") + "\n";
    }

    private static String rpadMod11(int id) {
        final String s = Integer.toString(id % 11);
        return s + ".".repeat(12 - s.length());
    }

    private static Comparator<Integer> topScanComparator(String order) {
        return switch (order) {
            case "k asc" -> Comparator.comparingInt((Integer x) -> x % 9 == 0 ? Numbers.INT_NULL : x % 13)
                    .thenComparingInt(x -> x);
            case "k desc" -> Comparator.comparingInt((Integer x) -> x % 9 == 0 ? Numbers.INT_NULL : x % 13)
                    .reversed().thenComparingInt(x -> x);
            case "x desc" -> Comparator.comparingInt((Integer x) -> x).reversed();
            default -> throw new IllegalArgumentException(order);
        };
    }

    private void assertBatchSupportArrayBind(
            String sql,
            @Nullable String expectedTypes,
            String expectedRows,
            TestUtils.LeakProneCode beforeCompile,
            TestUtils.LeakProneCode afterCompile
    ) throws Exception {
        withQueryEngine(QueryEngine.BATCH, () -> {
            bindVariableService.clear();
            beforeCompile.run();
            try (RecordCursorFactory batch = select(sql)) {
                afterCompile.run();
                if (expectedTypes != null) {
                    final StringSink actualTypes = new StringSink();
                    supportArrayTypes(batch.getMetadata(), actualTypes);
                    TestUtils.assertEquals(sql, expectedTypes, actualTypes);
                }
                assertFactory(batch).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess().sizeMayVary()
                        .returns(expectedRows);
            }
        });
    }

    private void assertBatchSupportArrayBindFails(
            String sql,
            TestUtils.LeakProneCode beforeCompile,
            String expectedError
    ) throws Exception {
        withQueryEngine(QueryEngine.BATCH, () -> {
            bindVariableService.clear();
            beforeCompile.run();
            final SqlException e = Assert.assertThrows(sql, SqlException.class, () -> select(sql).close());
            TestUtils.assertEquals(sql, expectedError, "[" + e.getPosition() + "] " + e.getFlyweightMessage());
        });
    }

    private static @Nullable String castSym(int castIdx, int x) {
        return switch (castIdx) {
            case 0 -> "k" + x;
            case 1, 5, 6 -> Integer.toString(x);
            case 2 -> fmtDouble((double) x / 7.0);
            case 3 -> fmtFloat((float) x);
            case 4 -> String.valueOf((char) x);
            case 7 -> "v" + x;
            case 8 -> x % 3 == 0 ? null : "n" + x;
            case 9 -> x % 2 == 0 ? "true" : "false";
            default -> throw new IllegalArgumentException("castIdx=" + castIdx);
        };
    }

    private static String evalWideComparisonRow(int i, Long256Impl vVal, Long256Impl wVal) {
        final int k = i % 10;
        final long p = Long.MIN_VALUE + i;
        final long q = 17L - i;
        final boolean isANull = (k == 8 || k == 9);
        final boolean isBNull = (k == 7 || k == 9);
        final boolean abEq = (isANull && isBNull) || (!isANull && !isBNull && k != 1 && k != 2);
        if (isANull) {
            vVal.copyFrom(Long256Impl.NULL_LONG256);
        } else {
            vVal.setAll(p, q, ~p, ~q);
        }
        if (isBNull) {
            wVal.copyFrom(Long256Impl.NULL_LONG256);
        } else {
            wVal.setAll(k == 1 ? ~p : p, k == 2 ? ~q : q, k == 3 ? p : ~p, k == 4 ? q : ~q);
        }
        final boolean vwEq = (isANull && isBNull) || (!isANull && !isBNull && k != 1 && k != 2 && k != 3 && k != 4);
        final int cmp = (!isANull && !isBNull) ? Long256Util.compare(vVal, wVal) : 0;
        final boolean lt = !isANull && !isBNull && cmp < 0;
        final boolean le = !isANull && !isBNull && cmp <= 0;
        final boolean gt = !isANull && !isBNull && cmp > 0;
        final boolean ge = !isANull && !isBNull && cmp >= 0;
        return abEq + "\t" + !abEq + "\t" + !abEq + "\t"
                + abEq + "\t" + !abEq + "\t" + !abEq + "\t"
                + vwEq + "\t" + !vwEq + "\t" + !vwEq + "\t"
                + lt + "\t" + le + "\t" + gt + "\t" + ge + "\t"
                + !lt + "\t" + !ge + "\t"
                + isANull + "\t" + isANull + "\n";
    }

    private static String fmtGeoHash(long hash, int bits) {
        final StringSink sink = new StringSink();
        appendGeoHash(hash, bits, sink);
        return sink.toString();
    }

    private static String fmtLong256(long l0, long l1, long l2, long l3) {
        final StringSink sink = new StringSink();
        Numbers.appendLong256(l0, l1, l2, l3, sink);
        return sink.toString();
    }

    private static String fmtUuid(long lo, long hi) {
        if (Uuid.isNull(lo, hi)) {
            return "";
        }
        final StringSink sink = new StringSink();
        new Uuid(lo, hi).toSink(sink);
        return sink.toString();
    }

    private static @Nullable String gapsSym(int x) {
        return x % 6 == 0 ? null : "g" + (x % 400);
    }

    private static @Nullable String saSym(int x) {
        return x % 5 == 0 ? null : "a" + (x % 300);
    }

    private static @Nullable String saT(int x) {
        return x % 7 == 0 ? null : "b" + (x % 11);
    }

    private static @Nullable String sbSym(int w) {
        return w % 3 == 0 ? null : "a" + (w % 17);
    }

    private void assertBatchUnordered(String sql, String expected, @Nullable String timestamp) throws Exception {
        assertBatchUnordered(sql, expected, timestamp, false);
    }

    private void assertBatchUnordered(String sql, String expected, @Nullable String timestamp, boolean isDescending) throws Exception {
        final String actual = printBatch(sql);
        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
        assertBatch(sql, actual, timestamp, isDescending);
    }

    private static String printBatch(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink out = new StringSink();
        withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, sql, out));
        return out.toString();
    }
}
