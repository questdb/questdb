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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchLease;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ChainTraits;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.StoredInput;
import io.questdb.griffin.batch.StoredRows;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Deterministic regression suite for Batch M1 fixes:
 * C2 Parquet frame ownership and ColumnView transient contract, H2 StageChain fused-vs-apart stability,
 * M3 StageChain long-batch slicing on later stages, H3 Parquet SYMBOL page pruning alignment,
 * runtime filter cost/order/text/adaptive/OOM rules, M2 non-forgettable OOM in LocalSinks,
 * and M5 shared factory scan-direction isolation.
 */
public class BatchM1OwnershipAndRfFixesTest extends AbstractCairoTest {
    private static final Pattern KEPT_ROWS_PATTERN = Pattern.compile("kept (\\d+)/(\\d+) rows");
    private static final Pattern PRUNED_PAGES_PATTERN = Pattern.compile("pruned pages (\\d+)/(\\d+)");

    @Test
    public void testC2ColumnViewTransientOwnershipContract() throws Exception {
        assertMemoryLeak(() -> {
            final long buf = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                final ColumnView col = new ColumnView();
                col.of(ColumnView.LAYOUT_FIXED, buf, Long.BYTES, 0, 0, null);
                col.mapIdentity(0);
                Assert.assertTrue("unowned non-absent column must start transient", col.isTransient());
                Assert.assertFalse("transient column must not be retainable", col.canRetain());

                final AtomicInteger retains = new AtomicInteger();
                final AtomicInteger frees = new AtomicInteger();
                final BufferOwner owner = new BufferOwner() {
                    @Override
                    public long getCapacity() {
                        return Long.BYTES;
                    }

                    @Override
                    protected @Nullable Throwable free(@Nullable Throwable failure) {
                        frees.incrementAndGet();
                        return failure;
                    }

                    @Override
                    protected @Nullable MemoryTracker getMemoryTracker() {
                        return null;
                    }

                    @Override
                    protected void onRetain() {
                        retains.incrementAndGet();
                    }
                };
                owner.acquire();

                col.setDataOwner(owner);
                Assert.assertFalse("owned column must not be transient", col.isTransient());
                Assert.assertTrue("owned column must be retainable", col.canRetain());

                try (BatchLease lease = new BatchLease(null, 1)) {
                    final BatchView view = new BatchView(1);
                    view.getColumn(0).copyFrom(col);
                    view.setRowCount(1);
                    lease.accept(view);
                    Assert.assertEquals(1, retains.get());
                    Assert.assertTrue(owner.isShared());
                    Assert.assertNull(lease.releaseOwners(null));
                    Assert.assertFalse(owner.isShared());
                }

                // External payload column: dataOwner is retained on lease while cross-operator retention is refused.
                col.markExternalPayload();
                Assert.assertFalse("external payload column with owner must not be transient", col.isTransient());
                Assert.assertFalse("external payload column must not be retainable across operators", col.canRetain());
                Assert.assertNull("external payload column must not pin data externally", col.retainData());
                Assert.assertNull("external payload column must not tryPinData externally", col.tryPinData());
                try (BatchLease lease = new BatchLease(null, 1)) {
                    final BatchView view = new BatchView(1);
                    view.getColumn(0).copyFrom(col);
                    view.setRowCount(1);
                    lease.accept(view);
                    Assert.assertEquals(2, retains.get());
                    Assert.assertTrue(owner.isShared());
                    Assert.assertNull(lease.releaseOwners(null));
                    Assert.assertFalse(owner.isShared());
                }
                Assert.assertNull(owner.release(null));
                Assert.assertEquals(1, frees.get());

                col.setDataOwner(null);
                Assert.assertTrue("clearing dataOwner must mark column transient again", col.isTransient());
                Assert.assertFalse(col.canRetain());

                try (BatchLease lease = new BatchLease(null, 1)) {
                    final BatchView view = new BatchView(1);
                    view.getColumn(0).copyFrom(col);
                    view.setRowCount(1);
                    try {
                        lease.accept(view);
                        Assert.fail("expected CairoException when retaining a transient unowned column");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "transient column");
                    }
                }

                col.markLasting();
                Assert.assertFalse("markLasting must clear transient flag", col.isTransient());
                col.ofAbsent();
                Assert.assertFalse("absent column must not be transient", col.isTransient());
                Assert.assertTrue("absent column must be retainable", col.canRetain());
            } finally {
                Unsafe.free(buf, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testC2MixedNativeAndParquetTightMemoryLimit() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-c2-mixed", 3, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute(
                            "CREATE TABLE c2_mixed (id INT, k LONG, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute(
                            "INSERT INTO c2_mixed "
                                    + "SELECT x::INT, (x * 7)::LONG, 'day0_val_' || x || '_' || (x % 37), "
                                    + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000L) FROM long_sequence(10_000)",
                            context
                    );
                    engine.execute(
                            "INSERT INTO c2_mixed "
                                    + "SELECT (10_000 + x)::INT, ((10_000 + x) * 7)::LONG, 'day1_val_' || x || '_' || (x % 41), "
                                    + "('2025-01-02T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000L) FROM long_sequence(10_000)",
                            context
                    );
                    // Convert day 0 to Parquet while keeping day 1 native to exercise mixed native + Parquet frames.
                    engine.execute("ALTER TABLE c2_mixed CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-02T00:00:00.000000Z'", context);

                    final String sql = "SELECT id, k, s, ts FROM ("
                            + "SELECT id, k, s, ts FROM c2_mixed WHERE id % 3 != 0 "
                            + "UNION ALL "
                            + "SELECT id + 100_000 id, k, s, ts FROM c2_mixed WHERE id % 5 != 0"
                            + ") ORDER BY ts, id";
                    final String expected = expectedC2MixedRows();

                    int successes = 0;
                    try {
                        for (long limit : new long[]{512_000L, 1_024_000L, 2_048_000L, 4_096_000L}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 110L, MemoryTrackerWorkload.QUERY);
                            try {
                                final SqlExecutionContextImpl ctx = newLimitedContext(engine, context, tracker);
                                final String actual = rows(sql, compiler, ctx);
                                TestUtils.assertEquals("mismatch at limit=" + limit, expected, actual);
                                successes++;
                            } catch (CairoException e) {
                                Assert.assertTrue("unexpected non-OOM error at limit=" + limit + ": " + e.getMessage(), e.isOutOfMemory());
                            } finally {
                                Assert.assertEquals("leaked memory at limit=" + limit, 0L, tracker.getUsed());
                                tracker.close();
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    Assert.assertTrue("expected at least one successful run", successes > 0);
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testFillNonFixedColumnsOwnership() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-fill-own", 3, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute(
                            "CREATE TABLE fill_nf ("
                                    + "ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str STRING, bin BINARY, arr DOUBLE[]"
                                    + ") TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute(
                            "INSERT INTO fill_nf "
                                    + "SELECT ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + x * 3_000_000L), "
                                    + "('s' || (x % 4))::SYMBOL, "
                                    + "CASE WHEN x % 7 = 0 THEN NULL ELSE 'long_varchar_payload_' || x || '_0123456789abcdef' END, "
                                    + "CASE WHEN x % 9 = 0 THEN NULL ELSE 'string_payload_' || x END, "
                                    + "CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_bin(4, 24, 0) END, "
                                    + "CASE WHEN x % 13 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, (x + 1)::DOUBLE] END "
                                    + "FROM long_sequence(1_200)",
                            context
                    );

                    // Exercise both BatchFill (unkeyed, serial and parallel) and KeyedFill (keyed) with all non-fixed
                    // types (VARCHAR, STRING, ARRAY, and BINARY key) including projecting ONLY a single non-fixed column.
                    final String expUnkeyedPrev = expectedFillUnkeyed("PREV", "all");
                    final String expUnkeyedNull = expectedFillUnkeyed("NULL", "all");
                    final String expUnkeyedConst = expectedFillUnkeyed("CONST", "all");
                    final String expUnkeyedVc = expectedFillUnkeyed("PREV", "vc");
                    final String expUnkeyedStr = expectedFillUnkeyed("PREV", "str");
                    final String expUnkeyedArr = expectedFillUnkeyed("PREV", "arr");
                    final String[][] unkeyedCases = {
                            {"SELECT /*+ parallel(1) */ ts, first(vc) vc, first(str) str, first(arr) arr FROM fill_nf SAMPLE BY 1s FILL(PREV)", expUnkeyedPrev},
                            {"SELECT /*+ parallel(1) */ ts, first(vc) vc, first(str) str, first(arr) arr FROM fill_nf SAMPLE BY 1s FILL(NULL)", expUnkeyedNull},
                            {"SELECT /*+ parallel(1) */ ts, first(vc) vc, first(str) str FROM fill_nf SAMPLE BY 1s FILL('const_vc_0123456789abcdef', 'const_str')", expUnkeyedConst},
                            {"SELECT vc FROM (SELECT /*+ parallel(1) */ ts, first(vc) vc FROM fill_nf SAMPLE BY 1s FILL(PREV))", expUnkeyedVc},
                            {"SELECT str FROM (SELECT /*+ parallel(1) */ ts, first(str) str FROM fill_nf SAMPLE BY 1s FILL(PREV))", expUnkeyedStr},
                            {"SELECT arr FROM (SELECT /*+ parallel(1) */ ts, first(arr) arr FROM fill_nf SAMPLE BY 1s FILL(PREV))", expUnkeyedArr},
                            {"SELECT ts, first(vc) vc, first(str) str, first(arr) arr FROM fill_nf SAMPLE BY 1s FILL(PREV)", expUnkeyedPrev},
                            {"SELECT ts, first(vc) vc, first(str) str, first(arr) arr FROM fill_nf SAMPLE BY 1s FILL(NULL)", expUnkeyedNull},
                            {"SELECT ts, first(vc) vc, first(str) str FROM fill_nf SAMPLE BY 1s FILL('const_vc_0123456789abcdef', 'const_str')", expUnkeyedConst},
                            {"SELECT vc FROM (SELECT ts, first(vc) vc FROM fill_nf SAMPLE BY 1s FILL(PREV))", expUnkeyedVc},
                            {"SELECT str FROM (SELECT ts, first(str) str FROM fill_nf SAMPLE BY 1s FILL(PREV))", expUnkeyedStr},
                            {"SELECT arr FROM (SELECT ts, first(arr) arr FROM fill_nf SAMPLE BY 1s FILL(PREV))", expUnkeyedArr},
                    };
                    for (String[] tc : unkeyedCases) {
                        TestUtils.assertEquals("fill mismatch for: " + tc[0], tc[1], rows(tc[0], compiler, context));
                    }

                    final String[][] keyedCases = {
                            {"SELECT ts, sym, first(vc) vc, first(str) str, first(arr) arr FROM fill_nf SAMPLE BY 1s FILL(PREV)", expectedFillKeyedSorted("PREV", "all")},
                            {"SELECT ts, sym, first(vc) vc, first(str) str, first(arr) arr FROM fill_nf SAMPLE BY 1s FILL(NULL)", expectedFillKeyedSorted("NULL", "all")},
                            {"SELECT ts, sym, first(vc) vc, first(str) str FROM fill_nf SAMPLE BY 1s FILL('const_vc_0123456789abcdef', 'const_str')", expectedFillKeyedSorted("CONST", "all")},
                            {"SELECT vc FROM (SELECT ts, sym, first(vc) vc FROM fill_nf SAMPLE BY 1s FILL(PREV))", expectedFillKeyedSorted("PREV", "vc")},
                            {"SELECT str FROM (SELECT ts, sym, first(str) str FROM fill_nf SAMPLE BY 1s FILL(PREV))", expectedFillKeyedSorted("PREV", "str")},
                            {"SELECT arr FROM (SELECT ts, sym, first(arr) arr FROM fill_nf SAMPLE BY 1s FILL(PREV))", expectedFillKeyedSorted("PREV", "arr")},
                    };
                    for (String[] tc : keyedCases) {
                        Assert.assertArrayEquals("fill mismatch for: " + tc[0], splitRows(tc[1]), sortedRows(tc[0], compiler, context));
                    }

                    // BINARY key under FILL(NULL): 39 input rows span 00:00:03..00:01:57 (115 1s buckets), so every
                    // distinct BINARY key from those 39 rows (including NULL) must appear exactly 115 times.
                    final Set<String> distinctBins = new HashSet<>();
                    final StringSink binSink = new StringSink();
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT bin FROM fill_nf WHERE ts < '2025-01-01T00:02:00.000000Z'",
                            context
                    ).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        int scanned = 0;
                        while (cursor.hasNext()) {
                            distinctBins.add(formatBinary(rec.getBin(0), binSink));
                            scanned++;
                        }
                        Assert.assertEquals(39, scanned);
                    }
                    Assert.assertTrue("expected NULL binary key in fixture", distinctBins.contains(""));
                    final Map<String, Integer> binCounts = new HashMap<>();
                    final String binFillSql = "SELECT bin FROM (SELECT ts, bin, count() c FROM fill_nf WHERE ts < '2025-01-01T00:02:00.000000Z' SAMPLE BY 1s FILL(NULL))";
                    try (RecordCursorFactory factory = compiler.compile(binFillSql, context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            final String key = formatBinary(rec.getBin(0), binSink);
                            binCounts.merge(key, 1, Integer::sum);
                        }
                    }
                    Assert.assertEquals("binary key set mismatch", distinctBins, binCounts.keySet());
                    for (Map.Entry<String, Integer> entry : binCounts.entrySet()) {
                        Assert.assertEquals("unexpected bucket count for binary key", Integer.valueOf(115), entry.getValue());
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testLatestOnNonFixedColumnsOwnership() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-latest-own", 3, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute(
                            "CREATE TABLE latest_nf ("
                                    + "ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str STRING, bin BINARY, arr DOUBLE[]"
                                    + ") TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute(
                            "INSERT INTO latest_nf "
                                    + "SELECT ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + x * 10_000L), "
                                    + "('k' || (x % 3_000))::SYMBOL, "
                                    + "CASE WHEN x % 17 = 0 THEN NULL ELSE 'latest_varchar_payload_' || x || '_0123456789abcdef' END, "
                                    + "CASE WHEN x % 19 = 0 THEN NULL ELSE 'latest_str_' || x END, "
                                    + "CASE WHEN x % 23 = 0 THEN NULL ELSE rnd_bin(4, 24, 0) END, "
                                    + "CASE WHEN x % 29 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, (x * 2)::DOUBLE] END "
                                    + "FROM long_sequence(9_000)",
                            context
                    );

                    // Winning rows for each sym = k(x % 3000) are x = 6_001..9_000 (ts > 00:01:00.000000Z) in ascending ts order.
                    // Read the generated random BINARY payloads for x = 6_001..9_000 directly via a base table scan.
                    final String[] winningBins = new String[3_000];
                    final StringSink binSink = new StringSink();
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT bin FROM latest_nf WHERE ts > '2025-01-01T00:01:00.000000Z'",
                            context
                    ).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        int idx = 0;
                        while (cursor.hasNext()) {
                            final int x = 6_001 + idx;
                            final BinarySequence bin = rec.getBin(0);
                            Assert.assertEquals("null binary mismatch at x=" + x, x % 23 == 0, bin == null);
                            winningBins[idx++] = formatBinary(bin, binSink);
                        }
                        Assert.assertEquals(3_000, idx);
                    }

                    // Project all non-fixed columns AND project ONLY a single non-fixed column across > 2,048 keys
                    // over both a direct scan and a UNION ALL / computed subquery (where scanRows == null so all 4
                    // non-fixed types flow through LatestOn.publishCopied() and retain outputs.allocation on BatchLease).
                    final String unionCte = "WITH u AS ("
                            + "SELECT ts, sym, vc, str, bin, arr FROM latest_nf WHERE ts < '2025-01-01T00:00:45.000000Z' "
                            + "UNION ALL "
                            + "SELECT ts, sym, vc, str, bin, arr FROM latest_nf WHERE ts >= '2025-01-01T00:00:45.000000Z'"
                            + ") ";
                    final String expAll = expectedLatestOnRows("all", winningBins);
                    final String expVc = expectedLatestOnRows("vc", winningBins);
                    final String expStr = expectedLatestOnRows("str", winningBins);
                    final String expBin = expectedLatestOnRows("bin", winningBins);
                    final String expArr = expectedLatestOnRows("arr", winningBins);
                    // 177 winning rows in 6_001..9_000 have x % 17 == 0 (NULL vc), which sort first under ASC.
                    final String expVcLimit100 = "vc\n" + "\n".repeat(100);
                    final String expVcNotNull = expectedLatestOnRows("vc_notnull", winningBins);
                    final String expVcComputed = expectedLatestOnRows("vc_c", winningBins);
                    final String expStrComputed = expectedLatestOnRows("str_c", winningBins);
                    final String[][] cases = {
                            {"SELECT sym, vc, str, bin, arr FROM latest_nf LATEST ON ts PARTITION BY sym", expAll},
                            {"SELECT vc FROM latest_nf LATEST ON ts PARTITION BY sym", expVc},
                            {unionCte + "SELECT sym, vc, str, bin, arr FROM u LATEST ON ts PARTITION BY sym", expAll},
                            {unionCte + "SELECT vc FROM u LATEST ON ts PARTITION BY sym", expVc},
                            {unionCte + "SELECT str FROM u LATEST ON ts PARTITION BY sym", expStr},
                            {unionCte + "SELECT bin FROM u LATEST ON ts PARTITION BY sym", expBin},
                            {unionCte + "SELECT arr FROM u LATEST ON ts PARTITION BY sym", expArr},
                            {unionCte + "SELECT vc FROM u LATEST ON ts PARTITION BY sym ORDER BY vc LIMIT 100", expVcLimit100},
                            {unionCte + "SELECT vc FROM (SELECT sym, vc FROM u LATEST ON ts PARTITION BY sym) WHERE vc IS NOT NULL", expVcNotNull},
                            {"SELECT vc FROM (SELECT ts, sym, CASE WHEN vc IS NULL THEN NULL ELSE vc || '_c' END vc FROM latest_nf) LATEST ON ts PARTITION BY sym", expVcComputed},
                            {"SELECT str FROM (SELECT ts, sym, CASE WHEN str IS NULL THEN NULL ELSE str || '_c' END str FROM latest_nf) LATEST ON ts PARTITION BY sym", expStrComputed},
                    };
                    for (String[] tc : cases) {
                        TestUtils.assertEquals("latest on mismatch for: " + tc[0], tc[1], rows(tc[0], compiler, context));
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testStoredRowsWithRowIdsOwnership() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-stored-rowids", 3, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute(
                            "CREATE TABLE sr_ids ("
                                    + "id INT, k SYMBOL, v LONG, vc VARCHAR, str STRING, p1 VARCHAR, p2 VARCHAR, ts TIMESTAMP"
                                    + ") TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute(
                            "INSERT INTO sr_ids "
                                    + "SELECT x::INT, ('k' || (x % 64))::SYMBOL, (x % 500)::LONG, "
                                    + "'v_' || x || '_0123456789abcdef', 's_' || x, 'p1_' || x, 'p2_' || x, "
                                    + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x / 4) * 1_000_000L) "
                                    + "FROM long_sequence(6_000)",
                            context
                    );

                    final String[] queries = {
                            "WITH g AS (SELECT k, id, sum(v) s, first(vc) vc, first(str) str, first(p1) p1, first(p2) p2 FROM sr_ids GROUP BY k, id) "
                                    + "SELECT k, id, s, vc, str, p1, p2 FROM g WHERE s = (SELECT max(s) FROM g) ORDER BY s DESC, id LIMIT 100",
                            "WITH g AS (SELECT k, id, sum(v) s, first(vc) vc, first(str) str, first(p1) p1, first(p2) p2 FROM sr_ids GROUP BY k, id) "
                                    + "SELECT * FROM (SELECT k, id, s, vc, str FROM g ORDER BY s DESC, id LIMIT 50) "
                                    + "UNION ALL "
                                    + "SELECT k, id, s, vc, str FROM g WHERE s = (SELECT min(s) FROM g)",
                    };
                    final String[][] expectedStored = {
                            expectedStoredRowsQuery0(),
                            expectedStoredRowsQuery1(),
                    };
                    for (int i = 0; i < queries.length; i++) {
                        final String sql = queries[i];
                        final String plan = explain("EXPLAIN " + sql, compiler, context);
                        TestUtils.assertContains(plan, "stored for");
                        Assert.assertArrayEquals(
                                "stored rows mismatch for: " + sql,
                                expectedStored[i],
                                sortedRows(sql, compiler, context)
                        );
                    }

                    // Directly drive StoredRows -> StoredInput -> DriverSegment -> BatchLease with row IDs present so
                    // StoredRows.collectChunks() must mark chunk.getRowIds() lasting under -ea.
                    final GenericRecordMetadata meta = new GenericRecordMetadata();
                    meta.add(new TableColumnMetadata("x", ColumnType.LONG));
                    final long valuesBuf = Unsafe.malloc(4L * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    try {
                        for (int i = 0; i < 4; i++) {
                            Unsafe.putLong(valuesBuf + (long) i * Long.BYTES, (i + 1) * 10L);
                        }
                        final BatchView producerBatch = new BatchView(1);
                        final BatchSource rowIdSource = new BatchSource() {
                            private boolean isEmitted;

                            @Override
                            public void beginOpen(BatchOpen open) {
                                isEmitted = false;
                            }

                            @Override
                            public void close() {
                                producerBatch.close();
                            }

                            @Override
                            public SymbolTable getSymbolTable(int columnIndex) {
                                return null;
                            }

                            @Override
                            public SymbolTable newSymbolTable(int columnIndex) {
                                return null;
                            }

                            @Override
                            public @Nullable BatchView next() {
                                if (isEmitted) {
                                    return null;
                                }
                                isEmitted = true;
                                final ColumnView col = producerBatch.getColumn(0);
                                col.of(ColumnView.LAYOUT_FIXED, valuesBuf, 4L * Long.BYTES, 0, 0, null);
                                col.markLasting();
                                col.mapIdentity(0);
                                producerBatch.setRowIds(100L, 1L).mapIdentity(0);
                                producerBatch.setRowCount(4);
                                return producerBatch;
                            }

                            @Override
                            public @Nullable Throwable release(@Nullable Throwable failure) {
                                return failure;
                            }
                        };
                        final StoredRows storedRows = new StoredRows(rowIdSource, null, BatchCopier.forExecution(meta), 1, 1, true);
                        final IntList cols = new IntList(1);
                        cols.add(0);
                        final StoredInput storedInput = new StoredInput(storedRows, meta, cols);
                        final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(1);
                        stages.add(new ObjList<>());
                        try (DriverSegment segment = new DriverSegment(
                                configuration,
                                new SegmentRows(storedInput, stages, ChainTraits.ofPhysical(new ObjList<>()), new SegmentSpec(), null),
                                meta,
                                BatchDelivery.RESULT,
                                false
                        )) {
                            try (BatchOpen open = new BatchOpen(context)) {
                                segment.beginOpen(open);
                                open.finish();
                            }
                            int totalRows = 0;
                            BatchView out;
                            while ((out = segment.next()) != null) {
                                Assert.assertTrue("StoredRows chunk must preserve row IDs", out.hasRowIds());
                                Assert.assertFalse("StoredRows chunk row IDs must be marked lasting", out.getRowIds().isTransient());
                                for (int r = 0, n = out.getRowCount(); r < n; r++) {
                                    Assert.assertEquals(100L + totalRows, out.getRowId(r));
                                    final long addr = out.getColumn(0).fixedAddress(r, 3);
                                    Assert.assertEquals((totalRows + 1) * 10L, Unsafe.getLong(addr));
                                    totalRows++;
                                }
                            }
                            Assert.assertEquals(4, totalRows);
                        }
                    } finally {
                        Unsafe.free(valuesBuf, 4L * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testC2ParquetOrderedUnionTightMemoryLimit() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-c2", 3, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    // 1. un2049 shape with smallDataShared = true across tight 0.75-1.2 MB limits
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    try {
                        context.setQueryEngine(QueryEngine.BATCH);
                        engine.execute(
                                "CREATE TABLE t2049 AS ("
                                        + "SELECT ('2024-01-01'::TIMESTAMP::LONG + x * 60_000_000)::TIMESTAMP ts,"
                                        + " x id,"
                                        + " ('S' || (x % 5))::SYMBOL s,"
                                        + " ('text of some length ' || x)::VARCHAR vc,"
                                        + " x * 3 v,"
                                        + " (x % 120)::INT i"
                                        + " FROM long_sequence(2_049)) TIMESTAMP(ts) PARTITION BY DAY",
                                context
                        );
                        engine.execute(
                                "CREATE TABLE c2049 AS ("
                                        + "SELECT ('2024-01-01'::TIMESTAMP::LONG + x * 60_000_000 + 7)::TIMESTAMP ts,"
                                        + " x + 1_000_000 id,"
                                        + " ('S' || (x % 5))::SYMBOL s,"
                                        + " ('text of some length ' || x)::VARCHAR vc,"
                                        + " x * 5 v,"
                                        + " (x % 120)::INT i"
                                        + " FROM long_sequence(2_049)) TIMESTAMP(ts) PARTITION BY DAY",
                                context
                        );
                        engine.execute("ALTER TABLE t2049 CONVERT PARTITION TO PARQUET WHERE ts > 0", context);
                        engine.execute("ALTER TABLE c2049 CONVERT PARTITION TO PARQUET WHERE ts > 0", context);

                        final String sql2049 = "SELECT DISTINCT * FROM ("
                                + "SELECT ts, id, s, vc, v FROM ("
                                + "SELECT ts, id, s, vc, v FROM t2049 WHERE s IN ('S1','S2') AND i < 100"
                                + " UNION ALL SELECT ts, id, s, vc, v FROM c2049"
                                + ") ORDER BY ts DESC)";
                        final String[] expected2049 = expectedOrderedUnionRows(2_049);

                        int successes2049 = 0;
                        int ooms2049 = 0;
                        for (long limit : new long[]{200_000L, 400_000L, 550_000L, 750_000L, 950_000L, 1_050_000L, 1_200_000L, 1_600_000L, 2_000_000L}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            for (int run = 0; run < 8; run++) {
                                final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                                        context.getSecurityContext(),
                                        100L + run,
                                        MemoryTrackerWorkload.QUERY
                                );
                                try {
                                    final SqlExecutionContextImpl ctx = newLimitedContext(engine, context, tracker);
                                    final String[] actual = sortedRows(sql2049, compiler, ctx);
                                    Assert.assertArrayEquals("un2049 mismatch at limit=" + limit + " run=" + run, expected2049, actual);
                                    successes2049++;
                                } catch (CairoException e) {
                                    Assert.assertTrue("unexpected non-OOM error at limit=" + limit + ": " + e.getMessage(), e.isOutOfMemory());
                                    ooms2049++;
                                } finally {
                                    Assert.assertEquals("memory leak at limit=" + limit, 0L, tracker.getUsed());
                                    tracker.close();
                                }
                            }
                        }
                        Assert.assertTrue("expected OOM runs in tight window for un2049", ooms2049 > 0);
                        Assert.assertTrue("expected successful runs for un2049", successes2049 > 0);
                    } finally {
                        engine.getBatchTestHooks().setSmallDataShared(false);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }

                    // 2. un60000 shape across 4.4-5.6 MB limits (previously crashed JVM with SIGSEGV 3/3)
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute(
                            "CREATE TABLE t60k AS ("
                                    + "SELECT ('2024-01-01'::TIMESTAMP::LONG + x * 60_000_000)::TIMESTAMP ts,"
                                    + " x id,"
                                    + " ('S' || (x % 5))::SYMBOL s,"
                                    + " ('text of some length ' || x)::VARCHAR vc,"
                                    + " x * 3 v,"
                                    + " (x % 120)::INT i"
                                    + " FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute(
                            "CREATE TABLE c60k AS ("
                                    + "SELECT ('2024-01-01'::TIMESTAMP::LONG + x * 60_000_000 + 7)::TIMESTAMP ts,"
                                    + " x + 1_000_000 id,"
                                    + " ('S' || (x % 5))::SYMBOL s,"
                                    + " ('text of some length ' || x)::VARCHAR vc,"
                                    + " x * 5 v,"
                                    + " (x % 120)::INT i"
                                    + " FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute("ALTER TABLE t60k CONVERT PARTITION TO PARQUET WHERE ts > 0", context);
                    engine.execute("ALTER TABLE c60k CONVERT PARTITION TO PARQUET WHERE ts > 0", context);

                    final String sql60k = "SELECT DISTINCT * FROM ("
                            + "SELECT ts, id, s, vc, v FROM ("
                            + "SELECT ts, id, s, vc, v FROM t60k WHERE s IN ('S1','S2') AND i < 100"
                            + " UNION ALL SELECT ts, id, s, vc, v FROM c60k"
                            + ") ORDER BY ts DESC)";
                    final String[] expected60k = expectedOrderedUnionRows(60_000);

                    int successes60k = 0;
                    int ooms60k = 0;
                    try {
                        for (long limit : new long[]{4_400_000L, 5_000_000L, 5_600_000L, 6_000_000L, 7_500_000L, 20_000_000L}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            for (int run = 0; run < 3; run++) {
                                final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                                        context.getSecurityContext(),
                                        200L + run,
                                        MemoryTrackerWorkload.QUERY
                                );
                                try {
                                    final SqlExecutionContextImpl ctx = newLimitedContext(engine, context, tracker);
                                    final String[] actual = sortedRows(sql60k, compiler, ctx);
                                    Assert.assertArrayEquals("un60000 mismatch at limit=" + limit + " run=" + run, expected60k, actual);
                                    successes60k++;
                                } catch (CairoException e) {
                                    Assert.assertTrue("unexpected non-OOM error at limit=" + limit + ": " + e.getMessage(), e.isOutOfMemory());
                                    ooms60k++;
                                } finally {
                                    Assert.assertEquals("memory leak at limit=" + limit, 0L, tracker.getUsed());
                                    tracker.close();
                                }
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    Assert.assertTrue("expected OOM runs in tight window for un60000", ooms60k > 0);
                    Assert.assertTrue("expected successful runs for un60000", successes60k > 0);
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testH2StageChainNoMidBatchSwitchDuplicateRows() throws Exception {
        for (int workers : new int[]{1, 4}) {
            final String isolatedRoot = temp.newFolder().getAbsolutePath();
            final CairoConfiguration isolatedConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public String getDbRoot() {
                    return isolatedRoot;
                }
            };
            assertMemoryLeak(() -> TestUtils.execute(
                    new TestWorkerPool("m1-h2-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                    (engine, compiler, context) -> {
                        context.setQueryEngine(QueryEngine.BATCH);
                        engine.execute("CREATE TABLE big AS (SELECT x v, (x % 1_000)::INT k FROM long_sequence(80_000))", context);
                        engine.execute("CREATE TABLE many AS (SELECT x w, (x % 1_000)::INT k FROM long_sequence(8_000))", context);
                        engine.execute("CREATE TABLE few AS (SELECT (x * 7)::INT k FROM long_sequence(20))", context);

                        // All 1_000 keys exist in both big (80 rows/key) and many (8 rows/key), so all 3 join kinds match
                        // the same 20 keys k=7,14,...,140: n = 20 * 80 * 8 = 12_800, s = 506_540_800.
                        final String expected = "n\ts\n12800\t506540800\n";
                        for (String joinKind : new String[]{"LEFT JOIN", "INNER JOIN", "FULL OUTER JOIN"}) {
                            final String sql = "SELECT /*+ runtime_filter */ count() n, sum(y.v) s FROM ("
                                    + "SELECT x1.k, x0.v FROM big x0 " + joinKind + " many x1 ON x0.k = x1.k"
                                    + ") y JOIN few z ON y.k = z.k";
                            TestUtils.assertEquals("plain workers=" + workers + " join=" + joinKind, expected, rows(stripRfHint(sql), compiler, context));
                            for (int run = 0; run < 3; run++) {
                                final String actual = rows(sql, compiler, context);
                                TestUtils.assertEquals("workers=" + workers + " join=" + joinKind + " run=" + run, expected, actual);
                            }
                        }

                        // Tight memory limit slicing computed text keys below RF
                        final String textKeySql = "SELECT /*+ runtime_filter */ count() n, sum(y.v) s FROM ("
                                + "SELECT x1.k, x0.v, (x1.k::STRING) ks FROM big x0 LEFT JOIN many x1 ON x0.k = x1.k"
                                + ") y JOIN few z ON y.k = z.k";
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8_000_000L);
                        final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                                context.getSecurityContext(),
                                301L,
                                MemoryTrackerWorkload.QUERY
                        );
                        try {
                            final SqlExecutionContextImpl ctx = newLimitedContext(engine, context, tracker);
                            final String actualText = rows(textKeySql, compiler, ctx);
                            TestUtils.assertEquals("sliced computed text key workers=" + workers, expected, actualText);
                        } finally {
                            Assert.assertEquals(0L, tracker.getUsed());
                            tracker.close();
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    },
                    isolatedConfig,
                    LOG
            ));
        }
    }

    @Test
    public void testH3ParquetSymbolKeyPagePruningExactRows() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-h3", 3, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
                    try {
                        context.setQueryEngine(QueryEngine.BATCH);
                        engine.execute(
                                "CREATE TABLE d1 AS ("
                                        + "SELECT ('k' || (x * 9 % 97))::SYMBOL k,"
                                        + " ('k' || (x * 9 % 97))::VARCHAR t,"
                                        + " (x * 9 % 97)::INT i,"
                                        + " (x * 9 % 97)::LONG l"
                                        + " FROM long_sequence(8))",
                                context
                        );
                        // Keep projected (v, k) row-group bytes above ParquetFilterState.MIN_MMAP_PAGE_INDEX_RG_BYTES (128 KiB)
                        // with small 4 KiB data pages so PageIndex pruning is genuinely exercised.
                        engine.execute(
                                "CREATE TABLE w AS ("
                                        + "SELECT ((x - 1) / 100 * 100_000 + x)::TIMESTAMP ts,"
                                        + " x v,"
                                        + " ('k' || ((x - 1) / 100 % 97))::SYMBOL k,"
                                        + " ('k' || ((x - 1) / 100 % 97))::VARCHAR t,"
                                        + " ((x - 1) / 100 % 97)::INT i,"
                                        + " ((x - 1) / 100 % 97)::LONG l"
                                        + " FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL",
                                context
                        );
                        engine.execute("INSERT INTO w SELECT '2030-01-01'::TIMESTAMP, 0, 'zz', 'zz', 0, 0", context);
                        engine.execute("ALTER TABLE w ALTER COLUMN v SET PARQUET(PLAIN)", context);
                        engine.execute("ALTER TABLE w CONVERT PARTITION TO PARQUET WHERE ts < '2029-01-01'", context);

                        final String expected = expectedH3Rows();
                        for (String keyCol : new String[]{"k", "t", "i", "l"}) {
                            final String sql = "SELECT /*+ runtime_filter leading(x y) */ x.v FROM w x JOIN d1 y ON x." + keyCol + " = y." + keyCol + " ORDER BY v";
                            TestUtils.assertEquals("plain keyCol=" + keyCol, expected, rows(stripRfHint(sql), compiler, context));
                            for (int run = 0; run < 3; run++) {
                                final String actual = rows(sql, compiler, context);
                                TestUtils.assertEquals("keyCol=" + keyCol + " run=" + run, expected, actual);
                            }
                        }

                        // Confirm SYMBOL page pruning actually pruned pages while still producing exact rows.
                        final String symSql = "SELECT /*+ runtime_filter leading(x y) */ x.v FROM w x JOIN d1 y ON x.k = y.k ORDER BY v";
                        final String analyze = explain("EXPLAIN ANALYZE " + symSql, compiler, context);
                        final Matcher m = PRUNED_PAGES_PATTERN.matcher(analyze);
                        Assert.assertTrue("expected SYMBOL Parquet page pruning stats in:\n" + analyze, m.find());
                        Assert.assertTrue("expected pruned pages > 0 in:\n" + analyze, Long.parseLong(m.group(1)) > 0);
                    } finally {
                        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testM2OrderByLimitReportsOomNotDefectAndStillForgetsRowError() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-m2", 3, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute(
                            "CREATE TABLE m2a AS ("
                                    + "SELECT ('2024-01-01'::TIMESTAMP::LONG + x * 60_000_000)::TIMESTAMP ts,"
                                    + " x id,"
                                    + " ('S' || (x % 5))::SYMBOL s,"
                                    + " ('text of some length payload_' || x)::VARCHAR vc,"
                                    + " x * 3 v"
                                    + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute(
                            "CREATE TABLE m2b AS ("
                                    + "SELECT ('2024-01-01'::TIMESTAMP::LONG + x * 60_000_000 + 5)::TIMESTAMP ts,"
                                    + " x + 100_000 id,"
                                    + " ('S' || (x % 5))::SYMBOL s,"
                                    + " ('text of some length payload_' || x)::VARCHAR vc,"
                                    + " x * 5 v"
                                    + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );

                    // 1. ORDER BY ... LIMIT hitting tight memory limit must report OOM, never -121 kernel defect.
                    final String limitOomSql = "SELECT ts, id, s, vc, v FROM ("
                            + "SELECT ts, id, s, vc, v FROM m2a UNION ALL SELECT ts, id, s, vc, v FROM m2b"
                            + ") ORDER BY ts DESC, id LIMIT 2047";
                    int oomCount = 0;
                    try {
                        for (long limit : new long[]{250_000L, 400_000L, 500_000L}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            for (int run = 0; run < 10; run++) {
                                final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                                        context.getSecurityContext(),
                                        400L + run,
                                        MemoryTrackerWorkload.QUERY
                                );
                                try {
                                    final SqlExecutionContextImpl ctx = newLimitedContext(engine, context, tracker);
                                    rows(limitOomSql, compiler, ctx);
                                } catch (CairoException e) {
                                    Assert.assertFalse("must never report kernel defect (-121): " + e.getMessage(), e.isKernelDefect());
                                    Assert.assertTrue("expected OOM error, got: " + e.getMessage(), e.isOutOfMemory());
                                    oomCount++;
                                } finally {
                                    Assert.assertEquals("memory leak on ORDER BY LIMIT OOM", 0L, tracker.getUsed());
                                    tracker.close();
                                }
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    Assert.assertTrue("expected OOM failures at tight memory limits", oomCount > 0);

                    // 2. Row-level error on a morsel past LIMIT is still forgotten and exact rows return.
                    engine.execute(
                            "CREATE TABLE m2_rowerr AS ("
                                    + "SELECT x id, CASE WHEN x <= 100 THEN x::STRING ELSE 'not_a_number' END s"
                                    + " FROM long_sequence(20_000))",
                            context
                    );
                    final String rowErrSql = "SELECT id, s::INT v FROM m2_rowerr LIMIT 10";
                    final String expectedRowErr = "id\tv\n1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n6\t6\n7\t7\n8\t8\n9\t9\n10\t10\n";
                    final String actualRowErr = rows(rowErrSql, compiler, context);
                    TestUtils.assertEquals(expectedRowErr, actualRowErr);
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testM3StageChainSlicesLongBatchAtLaterStage() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-m3", 3, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute(
                            "CREATE TABLE q1 AS ("
                                    + "SELECT (x * 1_000)::TIMESTAMP ts, (x % 50)::LONG k, (x % 50)::LONG k2, (x % 20)::INT j, x v"
                                    + " FROM long_sequence(25_000)) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute(
                            "CREATE TABLE u1 AS ("
                                    + "SELECT (x * 2_000)::TIMESTAMP ts, (x % 50)::LONG k"
                                    + " FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute(
                            "CREATE TABLE u17 AS ("
                                    + "SELECT (x % 50)::INT k, (x % 20)::INT j, x v"
                                    + " FROM long_sequence(100))",
                            context
                    );
                    engine.execute(
                            "CREATE TABLE b1 AS ("
                                    + "SELECT (x % 20)::INT j, x v"
                                    + " FROM long_sequence(40))",
                            context
                    );

                    final String sql = "SELECT /*+ runtime_filter leading(y1 x0) */"
                            + " count() n, sum(y1.j) d, count(x0.k) e"
                            + " FROM (SELECT a2.k2 k, a2.j, a2.v FROM q1 a2 ASOF JOIN u1 ya2 ON (k)) x0"
                            + " RIGHT JOIN (SELECT k::LONG k, j, v FROM u17) y1 ON x0.j = y1.j AND x0.k = y1.k"
                            + " JOIN b1 z5 ON z5.j = x0.j AND x0.v % 5 = z5.v % 5"
                            + " WHERE x0.v % 10 < 7";
                    // 17_500 q1 rows have v%10<7; each matches 1 row in u17 and 2 rows in b1 => n=35_000, avg(j)=8 => d=280_000.
                    final String expected = "n\td\te\n35000\t280000\t35000\n";
                    TestUtils.assertEquals(expected, rows(stripRfHint(sql), compiler, context));
                    TestUtils.assertEquals(expected, rows(sql, compiler, context));
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testM5SharedFactoryScanDirectionIsolation() throws Exception {
        assertMemoryLeak(() -> {
            final String sql = "SELECT * FROM generate_series('2024-01-01'::timestamp, '2024-01-05'::timestamp, $1)";
            final SqlExecutionContextImpl ctxPos = new SqlExecutionContextImpl(engine, 1);
            final SqlExecutionContextImpl ctxNeg = new SqlExecutionContextImpl(engine, 1);
            final BindVariableServiceImpl bindsPos = new BindVariableServiceImpl(configuration);
            final BindVariableServiceImpl bindsNeg = new BindVariableServiceImpl(configuration);
            bindsPos.setLong(0, 86_400_000_000L);
            bindsNeg.setLong(0, -86_400_000_000L);
            ctxPos.with(sqlExecutionContext.getSecurityContext(), bindsPos, null);
            ctxNeg.with(sqlExecutionContext.getSecurityContext(), bindsNeg, null);
            ctxPos.setQueryEngine(QueryEngine.BATCH);
            ctxNeg.setQueryEngine(QueryEngine.BATCH);

            try (RecordCursorFactory factory = select(sql, ctxPos)) {
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_OTHER, factory.getScanDirection());
                try (RecordCursor curPos = factory.getCursor(ctxPos)) {
                    // Opening a cursor must not mutate factory.getScanDirection() for other connections.
                    Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_OTHER, factory.getScanDirection());
                    Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_FORWARD, BatchRecordCursorFactory.getScanDirection(factory, curPos));

                    try (RecordCursor curNeg = factory.getCursor(ctxNeg)) {
                        Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_OTHER, factory.getScanDirection());
                        Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_FORWARD, BatchRecordCursorFactory.getScanDirection(factory, curPos));
                        Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_BACKWARD, BatchRecordCursorFactory.getScanDirection(factory, curNeg));
                    }
                    // After closing curNeg, curPos still reports FORWARD.
                    Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_FORWARD, BatchRecordCursorFactory.getScanDirection(factory, curPos));
                }
            }
        });
    }

    @Test
    public void testRf5WhereRunsBeforeRuntimeFilterOnNativeTable() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-rf5", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute(
                            "CREATE TABLE rf5_fact AS (SELECT x v, (x % 10_000)::INT k FROM long_sequence(100_000))",
                            context
                    );
                    engine.execute(
                            "CREATE TABLE rf5_dim AS (SELECT (x * 7)::INT k FROM long_sequence(50))",
                            context
                    );

                    final String sql = "SELECT /*+ leading(f d) runtime_filter */ count(), sum(f.v)"
                            + " FROM rf5_fact f JOIN rf5_dim d ON f.k = d.k WHERE f.v <= 1_000";
                    final String expected = "count\tsum\n50\t8925\n";
                    TestUtils.assertEquals(expected, rows(stripRfHint(sql), compiler, context));
                    TestUtils.assertEquals(expected, rows(sql, compiler, context));

                    final String analyze = explain("EXPLAIN ANALYZE " + sql, compiler, context);
                    final Matcher m = KEPT_ROWS_PATTERN.matcher(analyze);
                    Assert.assertTrue("expected RF kept/tested row stats in:\n" + analyze, m.find());
                    final long tested = Long.parseLong(m.group(2));
                    Assert.assertTrue(
                            "WHERE must run before RF on native scan (expected tested <= 2_000, got " + tested + "):\n" + analyze,
                            tested <= 2_000L
                    );
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testRf6NativeTextKeySkipsRowProbeWhileParquetKeepsPruning() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-rf6", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute(
                            "CREATE TABLE rf6_native AS ("
                                    + "SELECT (x * 1_000)::TIMESTAMP ts, x id, ('v_' || (x % 500))::VARCHAR vc, ('s_' || (x % 500))::STRING st"
                                    + " FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute(
                            "CREATE TABLE rf6_pq AS ("
                                    + "SELECT ('2024-01-01'::TIMESTAMP::LONG + x * 60_000_000)::TIMESTAMP ts, x id, ('v_' || (x % 500))::VARCHAR vc"
                                    + " FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute("ALTER TABLE rf6_pq CONVERT PARTITION TO PARQUET WHERE ts > 0", context);
                    engine.execute(
                            "CREATE TABLE rf6_dim AS ("
                                    + "SELECT x did, ('v_' || x)::VARCHAR vc, ('s_' || x)::STRING st FROM long_sequence(10))",
                            context
                    );

                    final String expected = "count\n200\n";
                    final String vcNativeSql = "SELECT /*+ leading(f d) runtime_filter */ count() FROM rf6_native f JOIN rf6_dim d ON f.vc = d.vc";
                    TestUtils.assertEquals(expected, rows(vcNativeSql, compiler, context));
                    final String vcNativePlan = explain("EXPLAIN " + vcNativeSql, compiler, context);
                    TestUtils.assertNotContains(vcNativePlan, "dynamic filter");

                    final String strNativeSql = "SELECT /*+ leading(f d) runtime_filter */ count() FROM rf6_native f JOIN rf6_dim d ON f.st = d.st";
                    TestUtils.assertEquals(expected, rows(strNativeSql, compiler, context));
                    final String strNativePlan = explain("EXPLAIN " + strNativeSql, compiler, context);
                    TestUtils.assertNotContains(strNativePlan, "dynamic filter");

                    final String vcPqSql = "SELECT /*+ leading(f d) runtime_filter */ count() FROM rf6_pq f JOIN rf6_dim d ON f.vc = d.vc";
                    TestUtils.assertEquals(expected, rows(vcPqSql, compiler, context));
                    final String vcPqPlan = explain("EXPLAIN " + vcPqSql, compiler, context);
                    TestUtils.assertContains(vcPqPlan, "dynamic filter");
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testRf7PostBuildCostCheckSkipsUnprofitableBloom() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-rf7", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute("CREATE TABLE rf7_small_probe AS (SELECT (x % 5_000)::INT k FROM long_sequence(5_000))", context);
                    engine.execute("CREATE TABLE rf7_big_build AS (SELECT (x % 5_000)::INT k FROM long_sequence(10_000))", context);

                    // 1. build >= probe -> bypassed: cost
                    final String biggerBuildSql = "SELECT /*+ leading(f d) runtime_filter */ count() FROM rf7_small_probe f JOIN rf7_big_build d ON f.k = d.k";
                    TestUtils.assertEquals("count\n10000\n", rows(biggerBuildSql, compiler, context));
                    final String biggerAnalyze = explain("EXPLAIN ANALYZE " + biggerBuildSql, compiler, context);
                    TestUtils.assertContains(biggerAnalyze, "bypassed: cost");

                    // 2. Large unfiltered build (>= 65_536 rows) -> bypassed: cost, while filtered build still builds filter.
                    engine.execute("CREATE TABLE rf7_probe100k AS (SELECT (x % 80_000)::INT k FROM long_sequence(100_000))", context);
                    engine.execute("CREATE TABLE rf7_unfilt70k AS (SELECT x::INT k, (x % 10)::INT g FROM long_sequence(70_000))", context);

                    final String unfiltSql = "SELECT /*+ leading(f d) runtime_filter */ count() FROM rf7_probe100k f JOIN rf7_unfilt70k d ON f.k = d.k";
                    TestUtils.assertEquals("count\n90000\n", rows(unfiltSql, compiler, context));
                    final String unfiltAnalyze = explain("EXPLAIN ANALYZE " + unfiltSql, compiler, context);
                    TestUtils.assertContains(unfiltAnalyze, "bypassed: cost");

                    final String filtSql = "SELECT /*+ leading(f d) runtime_filter */ count() FROM rf7_probe100k f JOIN (SELECT k FROM rf7_unfilt70k WHERE g = 1) d ON f.k = d.k";
                    TestUtils.assertEquals("count\n9000\n", rows(filtSql, compiler, context));
                    final String filtAnalyze = explain("EXPLAIN ANALYZE " + filtSql, compiler, context);
                    TestUtils.assertNotContains(filtAnalyze, "bypassed: cost");
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testRf8AdaptiveBypassAt50PercentAndPeriodicReprobe() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-rf8", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    // 1. 65% pass rate (above 50% new threshold, below old 90% threshold) must bypass!
                    engine.execute("CREATE TABLE rf8_fact65 AS (SELECT (x % 100)::INT k FROM long_sequence(100_000))", context);
                    engine.execute("CREATE TABLE rf8_dim65 AS (SELECT (x - 1)::INT k FROM long_sequence(65))", context);

                    final String sql65 = "SELECT /*+ leading(f d) runtime_filter */ count() FROM rf8_fact65 f JOIN rf8_dim65 d ON f.k = d.k";
                    final String expected65 = "count\n65000\n";
                    final AtomicLong bypassed65 = new AtomicLong();
                    engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 4, 8_192, bypassed65::addAndGet);
                    try {
                        TestUtils.assertEquals(expected65, rows(sql65, compiler, context));
                        Assert.assertTrue("expected 65% pass rate to trigger adaptive bypass, got " + bypassed65.get(), bypassed65.get() > 0);
                    } finally {
                        engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 0, 0, null);
                    }

                    // 2. Skewed data: first 150_000 rows have ~5% selectivity (enters ACTIVE and runs fused NativeRun),
                    //    next 650_000 rows have 100% selectivity -> periodic re-probe switches to RESTING!
                    engine.execute(
                            "CREATE TABLE rf8_skew AS ("
                                    + "SELECT CASE WHEN x <= 150_000 THEN (x % 100)::INT ELSE (x % 5)::INT END k"
                                    + " FROM long_sequence(800_000))",
                            context
                    );
                    engine.execute("CREATE TABLE rf8_dim5 AS (SELECT (x - 1)::INT k FROM long_sequence(5))", context);

                    final String sqlSkew = "SELECT /*+ leading(f d) runtime_filter */ count() FROM rf8_skew f JOIN rf8_dim5 d ON f.k = d.k";
                    final String expectedSkew = "count\n657500\n";
                    final AtomicLong bypassedSkew = new AtomicLong();
                    engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 4, 8_192, bypassedSkew::addAndGet);
                    try {
                        TestUtils.assertEquals(expectedSkew, rows(sqlSkew, compiler, context));
                        if (bypassedSkew.get() == 0) {
                            final String analyzeSkew = explain("EXPLAIN ANALYZE " + sqlSkew, compiler, context);
                            Assert.fail("expected periodic re-probe to bypass non-selective tail, got 0\n" + analyzeSkew);
                        }
                    } finally {
                        engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 0, 0, null);
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testRf9NoUnusedPerKeyNativeFiltersAndNoDeadIndexScanFilter() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-rf9", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute("CREATE TABLE rf9_fact AS (SELECT (x % 500)::INT k1, (x % 300)::INT k2 FROM long_sequence(20_000))", context);
                    engine.execute("CREATE TABLE rf9_dim AS (SELECT (x % 50)::INT k1, (x % 30)::INT k2 FROM long_sequence(50))", context);

                    final String multiKeySql = "SELECT /*+ leading(f d) runtime_filter */ count()"
                            + " FROM rf9_fact f JOIN rf9_dim d ON f.k1 = d.k1 AND f.k2 = d.k2";
                    // Matching pairs are (m, m) for m=1..29 at x % 1500 == m across x=1..20_000: 14 * 29 = 406.
                    TestUtils.assertEquals("count\n406\n", rows(multiKeySql, compiler, context));
                    final String analyze = explain("EXPLAIN ANALYZE " + multiKeySql, compiler, context);
                    TestUtils.assertContains(analyze, "rf#1+rf#2:");
                    TestUtils.assertNotContains(analyze, "kept 0/0 rows");
                    TestUtils.assertNotContains(analyze, "rf#1: ");
                    TestUtils.assertNotContains(analyze, "build: rf#2:");
                    TestUtils.assertNotContains(analyze, "stats: rf#2:");
                    TestUtils.assertNotContains(analyze, ", rf#2");

                    // IndexScan on non-timestamp key must not get a dead runtime filter.
                    engine.execute(
                            "CREATE TABLE rf9_idx (id INT, k INT, sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute(
                            "INSERT INTO rf9_idx SELECT x::INT, (x % 100)::INT, ('s' || (x % 500))::SYMBOL, (x * 60_000_000)::TIMESTAMP FROM long_sequence(5_000)",
                            context
                    );
                    engine.execute("CREATE TABLE rf9_idx_dim AS (SELECT x::INT k FROM long_sequence(5))", context);
                    final String idxSql = "SELECT /*+ leading(f d) runtime_filter */ count()"
                            + " FROM rf9_idx f JOIN rf9_idx_dim d ON f.k = d.k WHERE f.sym = 's1'";
                    TestUtils.assertEquals("count\n10\n", rows(idxSql, compiler, context));
                    final String idxPlan = explain("EXPLAIN " + idxSql, compiler, context);
                    TestUtils.assertContains(idxPlan, "Index Scan");
                    TestUtils.assertNotContains(idxPlan, "dynamic filter");
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testRf10OptionalRuntimeFilterDropsGracefullyOnOom() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("m1-rf10", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.execute(
                            "CREATE TABLE rf10_probe AS ("
                                    + "SELECT ((x % 200) * 1_000_003)::INT k1,"
                                    + " ((x % 200) * 1_000_033)::INT k2,"
                                    + " ((x % 200) * 1_000_037)::INT k3,"
                                    + " ((x % 200) * 1_000_039)::INT k4"
                                    + " FROM long_sequence(160_000))",
                            context
                    );
                    engine.execute(
                            "CREATE TABLE rf10_dim AS ("
                                    + "SELECT ((x % 200) * 1_000_003)::INT k1,"
                                    + " ((x % 200) * 1_000_033)::INT k2,"
                                    + " ((x % 200) * 1_000_037)::INT k3,"
                                    + " ((x % 200) * 1_000_039)::INT k4"
                                    + " FROM long_sequence(120_000))",
                            context
                    );

                    final String rfSql = "SELECT /*+ leading(f d) runtime_filter */ count()"
                            + " FROM rf10_probe f"
                            + " JOIN (SELECT k1, k2, k3, k4 FROM rf10_dim WHERE k1 >= 0) d"
                            + " ON f.k1 = d.k1 AND f.k2 = d.k2 AND f.k3 = d.k3 AND f.k4 = d.k4";
                    final String plainSql = stripRfHint(rfSql);
                    // 200 keys, 800 rows/key in probe x 600 rows/key in dim = 96_000_000.
                    final String expected = "count\n96000000\n";
                    // Pin mmap so explicit I/O read buffers on rf10_probe do not inflate plain min above
                    // the hash build + optional RF allocation peak this test brackets.
                    final String previousReadMode = configuration.getBatchReadMode().getName();
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                    try {
                        // Find tightest single-worker limit where EXPLAIN ANALYZE of the plain join succeeds.
                        long lo = 32_768L;
                        long hi = 32_000_000L;
                        while (hi - lo > 4_096L) {
                            final long mid = (lo + hi) >>> 1;
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, mid);
                            final MemoryTracker t = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 501L, MemoryTrackerWorkload.QUERY);
                            boolean isOk = false;
                            try {
                                final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1);
                                ctx.with(context.getSecurityContext(), context.getBindVariableService(), null);
                                ctx.setMemoryTracker(t);
                                ctx.setQueryEngine(QueryEngine.BATCH);
                                explain("EXPLAIN ANALYZE " + plainSql, compiler, ctx);
                                isOk = true;
                            } catch (CairoException e) {
                                Assert.assertTrue(e.isOutOfMemory());
                            } finally {
                                Assert.assertEquals(0L, t.getUsed());
                                t.close();
                            }
                            if (isOk) {
                                hi = mid;
                            } else {
                                lo = mid;
                            }
                        }

                        // Sweep budgets just above the plain join's minimum: RF must degrade cleanly to bypassed: oom
                        // and return exact rows without leaking memory.
                        boolean hasBypassedOom = false;
                        try {
                            for (long offset = 0L; offset <= 1_048_576L && !hasBypassedOom; offset += 16_384L) {
                                final long limit = hi + offset;
                                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                                final MemoryTracker rfTracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 502L, MemoryTrackerWorkload.QUERY);
                                try {
                                    final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1);
                                    ctx.with(context.getSecurityContext(), context.getBindVariableService(), null);
                                    ctx.setMemoryTracker(rfTracker);
                                    ctx.setQueryEngine(QueryEngine.BATCH);
                                    final String analyze = explain("EXPLAIN ANALYZE " + rfSql, compiler, ctx);
                                    if (analyze.contains("bypassed: oom")) {
                                        final String actual = rows(rfSql, compiler, ctx);
                                        TestUtils.assertEquals(expected, actual);
                                        hasBypassedOom = true;
                                    }
                                } catch (CairoException e) {
                                    Assert.assertTrue("unexpected non-OOM error at limit=" + limit + ": " + e.getMessage(), e.isOutOfMemory());
                                } finally {
                                    Assert.assertEquals("RF OOM path leaked memory at limit=" + limit, 0L, rfTracker.getUsed());
                                    rfTracker.close();
                                }
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        Assert.assertTrue("expected optional RF to degrade cleanly to bypassed: oom (plain min=" + hi + ")", hasBypassedOom);
                    } finally {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, previousReadMode);
                    }
                },
                configuration,
                LOG
        ));
    }

    private static String expectedC2MixedRows() throws Exception {
        final long day0Base = MicrosFormatUtils.parseTimestamp("2025-01-01T00:00:00.000000Z");
        final long day1Base = MicrosFormatUtils.parseTimestamp("2025-01-02T00:00:00.000000Z");
        final StringSink sink = new StringSink();
        sink.put("id\tk\ts\tts\n");
        for (int day = 0; day < 2; day++) {
            final long baseTs = day == 0 ? day0Base : day1Base;
            final int idOffset = day == 0 ? 0 : 10_000;
            final String prefix = day == 0 ? "day0_val_" : "day1_val_";
            final int mod = day == 0 ? 37 : 41;
            for (int x = 1; x <= 10_000; x++) {
                final int id = idOffset + x;
                final long k = (long) id * 7L;
                final long ts = baseTs + (long) x * 1_000_000L;
                if (id % 3 != 0) {
                    sink.put(id).put('\t').put(k).put('\t').put(prefix).put(x).put('_').put(x % mod).put('\t');
                    MicrosFormatUtils.appendDateTimeUSec(sink, ts);
                    sink.put('\n');
                }
                if (id % 5 != 0) {
                    sink.put(id + 100_000).put('\t').put(k).put('\t').put(prefix).put(x).put('_').put(x % mod).put('\t');
                    MicrosFormatUtils.appendDateTimeUSec(sink, ts);
                    sink.put('\n');
                }
            }
        }
        return sink.toString();
    }

    private static String expectedFillKeyedSorted(String fillMode, String projection) throws Exception {
        final long base = MicrosFormatUtils.parseTimestamp("2025-01-01T00:00:00.000000Z");
        final String[] prevVc = {"", "", "", ""};
        final String[] prevStr = {"", "", "", ""};
        final String[] prevArr = {"null", "null", "null", "null"};
        final List<String> lines = new ArrayList<>(3_598 * 4);
        final StringSink row = new StringSink();
        final StringSink arrSink = new StringSink();
        for (int sec = 3; sec <= 3_600; sec++) {
            final long ts = base + (long) sec * 1_000_000L;
            final int dataX = sec % 3 == 0 ? sec / 3 : -1;
            final int dataKey = dataX > 0 ? dataX % 4 : -1;
            for (int k = 0; k < 4; k++) {
                final String vc;
                final String str;
                final String arr;
                if (k == dataKey) {
                    vc = dataX % 7 == 0 ? "" : "long_varchar_payload_" + dataX + "_0123456789abcdef";
                    str = dataX % 9 == 0 ? "" : "string_payload_" + dataX;
                    arr = dataX % 13 == 0 ? "null" : formatPair(dataX, dataX + 1, arrSink);
                    prevVc[k] = vc;
                    prevStr[k] = str;
                    prevArr[k] = arr;
                } else {
                    switch (fillMode) {
                        case "PREV" -> {
                            vc = prevVc[k];
                            str = prevStr[k];
                            arr = prevArr[k];
                        }
                        case "NULL" -> {
                            vc = "";
                            str = "";
                            arr = "null";
                        }
                        case "CONST" -> {
                            vc = "const_vc_0123456789abcdef";
                            str = "const_str";
                            arr = "null";
                        }
                        default -> throw new IllegalArgumentException(fillMode);
                    }
                }
                row.clear();
                switch (projection) {
                    case "all" -> {
                        MicrosFormatUtils.appendDateTimeUSec(row, ts);
                        row.put("\ts").put(k).put('\t').put(vc).put('\t').put(str);
                        if (!"CONST".equals(fillMode)) {
                            row.put('\t').put(arr);
                        }
                    }
                    case "vc" -> row.put(vc);
                    case "str" -> row.put(str);
                    case "arr" -> row.put(arr);
                    default -> throw new IllegalArgumentException(projection);
                }
                lines.add(row.toString());
            }
        }
        lines.sort(String::compareTo);
        final StringSink out = new StringSink();
        switch (projection) {
            case "all" -> out.put("CONST".equals(fillMode) ? "ts\tsym\tvc\tstr\n" : "ts\tsym\tvc\tstr\tarr\n");
            case "vc" -> out.put("vc\n");
            case "str" -> out.put("str\n");
            case "arr" -> out.put("arr\n");
            default -> throw new IllegalArgumentException(projection);
        }
        for (int i = 0, n = lines.size(); i < n; i++) {
            out.put(lines.get(i)).put('\n');
        }
        return out.toString();
    }

    private static String expectedFillUnkeyed(String fillMode, String projection) throws Exception {
        final long base = MicrosFormatUtils.parseTimestamp("2025-01-01T00:00:00.000000Z");
        final StringSink sink = new StringSink();
        final StringSink arrSink = new StringSink();
        switch (projection) {
            case "all" -> sink.put("CONST".equals(fillMode) ? "ts\tvc\tstr\n" : "ts\tvc\tstr\tarr\n");
            case "vc" -> sink.put("vc\n");
            case "str" -> sink.put("str\n");
            case "arr" -> sink.put("arr\n");
            default -> throw new IllegalArgumentException(projection);
        }
        String prevVc = "";
        String prevStr = "";
        String prevArr = "null";
        for (int sec = 3; sec <= 3_600; sec++) {
            final long ts = base + (long) sec * 1_000_000L;
            final String vc;
            final String str;
            final String arr;
            if (sec % 3 == 0) {
                final int x = sec / 3;
                vc = x % 7 == 0 ? "" : "long_varchar_payload_" + x + "_0123456789abcdef";
                str = x % 9 == 0 ? "" : "string_payload_" + x;
                arr = x % 13 == 0 ? "null" : formatPair(x, x + 1, arrSink);
                prevVc = vc;
                prevStr = str;
                prevArr = arr;
            } else {
                switch (fillMode) {
                    case "PREV" -> {
                        vc = prevVc;
                        str = prevStr;
                        arr = prevArr;
                    }
                    case "NULL" -> {
                        vc = "";
                        str = "";
                        arr = "null";
                    }
                    case "CONST" -> {
                        vc = "const_vc_0123456789abcdef";
                        str = "const_str";
                        arr = "null";
                    }
                    default -> throw new IllegalArgumentException(fillMode);
                }
            }
            switch (projection) {
                case "all" -> {
                    MicrosFormatUtils.appendDateTimeUSec(sink, ts);
                    sink.put('\t').put(vc).put('\t').put(str);
                    if (!"CONST".equals(fillMode)) {
                        sink.put('\t').put(arr);
                    }
                    sink.put('\n');
                }
                case "vc" -> sink.put(vc).put('\n');
                case "str" -> sink.put(str).put('\n');
                case "arr" -> sink.put(arr).put('\n');
                default -> throw new IllegalArgumentException(projection);
            }
        }
        return sink.toString();
    }

    private static String expectedH3Rows() {
        final StringSink sink = new StringSink();
        sink.put("v\n");
        for (int x = 1; x <= 50_000; x++) {
            final int m = ((x - 1) / 100) % 97;
            if (m == 9 || m == 18 || m == 27 || m == 36 || m == 45 || m == 54 || m == 63 || m == 72) {
                sink.put(x).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedLatestOnRows(String mode, String[] winningBins) {
        final StringSink sink = new StringSink();
        final StringSink arrSink = new StringSink();
        switch (mode) {
            case "all" -> sink.put("sym\tvc\tstr\tbin\tarr\n");
            case "vc", "vc_notnull", "vc_c" -> sink.put("vc\n");
            case "str", "str_c" -> sink.put("str\n");
            case "bin" -> sink.put("bin\n");
            case "arr" -> sink.put("arr\n");
            default -> throw new IllegalArgumentException(mode);
        }
        for (int x = 6_001; x <= 9_000; x++) {
            final String vc = x % 17 == 0 ? "" : "latest_varchar_payload_" + x + "_0123456789abcdef";
            final String str = x % 19 == 0 ? "" : "latest_str_" + x;
            final String bin = winningBins[x - 6_001];
            final String arr = x % 29 == 0 ? "null" : formatPair(x, x * 2, arrSink);
            switch (mode) {
                case "all" ->
                        sink.put('k').put(x % 3_000).put('\t').put(vc).put('\t').put(str).put('\t').put(bin).put('\t').put(arr).put('\n');
                case "vc" -> sink.put(vc).put('\n');
                case "vc_notnull" -> {
                    if (!vc.isEmpty()) {
                        sink.put(vc).put('\n');
                    }
                }
                case "vc_c" -> {
                    if (!vc.isEmpty()) {
                        sink.put(vc).put("_c");
                    }
                    sink.put('\n');
                }
                case "str" -> sink.put(str).put('\n');
                case "str_c" -> {
                    if (!str.isEmpty()) {
                        sink.put(str).put("_c");
                    }
                    sink.put('\n');
                }
                case "bin" -> sink.put(bin).put('\n');
                case "arr" -> sink.put(arr).put('\n');
                default -> throw new IllegalArgumentException(mode);
            }
        }
        return sink.toString();
    }

    private static String[] expectedOrderedUnionRows(int n) throws Exception {
        final long base = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final List<String> lines = new ArrayList<>(n * 2 + 1);
        lines.add("ts\tid\ts\tvc\tv");
        final StringSink row = new StringSink();
        for (int x = 1; x <= n; x++) {
            final int sMod = x % 5;
            if ((sMod == 1 || sMod == 2) && (x % 120 < 100)) {
                row.clear();
                MicrosFormatUtils.appendDateTimeUSec(row, base + (long) x * 60_000_000L);
                row.put('\t').put(x).put("\tS").put(sMod).put("\ttext of some length ").put(x).put('\t').put((long) x * 3L);
                lines.add(row.toString());
            }
            row.clear();
            MicrosFormatUtils.appendDateTimeUSec(row, base + (long) x * 60_000_000L + 7L);
            row.put('\t').put(x + 1_000_000L).put("\tS").put(sMod).put("\ttext of some length ").put(x).put('\t').put((long) x * 5L);
            lines.add(row.toString());
        }
        final String[] result = lines.toArray(new String[0]);
        Arrays.sort(result, 1, result.length);
        return result;
    }

    private static String[] expectedStoredRowsQuery0() {
        final List<String> lines = new ArrayList<>(13);
        lines.add("k\tid\ts\tvc\tstr\tp1\tp2");
        for (int x = 499; x <= 6_000; x += 500) {
            lines.add("k" + (x % 64) + '\t' + x + "\t499\tv_" + x + "_0123456789abcdef\ts_" + x + "\tp1_" + x + "\tp2_" + x);
        }
        final String[] result = lines.toArray(new String[0]);
        Arrays.sort(result, 1, result.length);
        return result;
    }

    private static String[] expectedStoredRowsQuery1() {
        final List<String> lines = new ArrayList<>(63);
        lines.add("k\tid\ts\tvc\tstr");
        // Top 50 by s DESC, id ASC: all 12 rows for each s in 499..496 (48 rows) + first 2 rows of s=495 (495, 995).
        int added = 0;
        for (int s = 499; s >= 0 && added < 50; s--) {
            for (int x = s; x <= 6_000 && added < 50; x += 500) {
                lines.add("k" + (x % 64) + '\t' + x + '\t' + s + "\tv_" + x + "_0123456789abcdef\ts_" + x);
                added++;
            }
        }
        // Branch 2: s == min(s) == 0 (x = 500, 1000, ..., 6000)
        for (int x = 500; x <= 6_000; x += 500) {
            lines.add("k" + (x % 64) + '\t' + x + "\t0\tv_" + x + "_0123456789abcdef\ts_" + x);
        }
        final String[] result = lines.toArray(new String[0]);
        Arrays.sort(result, 1, result.length);
        return result;
    }

    private static String explain(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String formatBinary(@Nullable BinarySequence bin, StringSink sink) {
        if (bin == null) {
            return "";
        }
        sink.clear();
        Chars.toSink(bin, sink);
        return sink.toString();
    }

    private static String formatPair(int a, int b, StringSink sink) {
        sink.clear();
        sink.put('[').put((double) a).put(',').put((double) b).put(']');
        return sink.toString();
    }

    private static SqlExecutionContextImpl newLimitedContext(
            CairoEngine engine,
            SqlExecutionContext base,
            MemoryTracker tracker
    ) {
        final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, base.getSharedQueryWorkerCount());
        ctx.with(base.getSecurityContext(), base.getBindVariableService(), null);
        ctx.setMemoryTracker(tracker);
        ctx.setQueryEngine(QueryEngine.BATCH);
        return ctx;
    }

    private static String rows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String[] sortedRows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final String[] lines = splitRows(rows(sql, compiler, context));
        if (lines.length > 2) {
            Arrays.sort(lines, 1, lines.length);
        }
        return lines;
    }

    private static String[] splitRows(String output) {
        Assert.assertTrue("expected trailing newline", output.endsWith("\n"));
        return output.substring(0, output.length() - 1).split("\n", -1);
    }

    private static String stripRfHint(String sql) {
        return sql.replace("runtime_filter", "");
    }
}
