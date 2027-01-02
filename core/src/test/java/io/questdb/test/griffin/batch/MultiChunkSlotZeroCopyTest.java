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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Tests multi-chunk zero-copy {@code SlotDesc} execution in {@code NativeCursorReader.Texts},
 * {@code SlotValue}, and {@code SymbolLookups}:
 * <ul>
 *     <li>Multi-batch (&gt; 2,048 rows) native {@code mmap} subqueries stay zero-copy across 5+ batches
 *         by retaining {@code SnapshotPages}, including {@code DROP PARTITION} mid-cursor safety.</li>
 *     <li>Wide Parquet {@code io} / {@code direct_io} subqueries trigger the 4x window-ratio memory guard,
 *         copying out just the narrow text column and releasing wide {@code PooledStorage} windows immediately.</li>
 *     <li>Narrow Parquet {@code io} / {@code direct_io} subqueries within the 4x window-ratio budget stay zero-copy.</li>
 *     <li>Tight {@code MemoryTracker} limits spill or abort cleanly with zero leaks.</li>
 * </ul>
 */
public class MultiChunkSlotZeroCopyTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        engine.getBatchTestHooks().setSmallDataShared(true);
    }

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        engine.getBatchTestHooks().setTextSlotZeroCopyObserver(null);
        super.tearDown();
    }

    @Test
    public void testMultiBatchNativeMmapZeroCopyAndDropPartitionSafety() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            execute("""
                    CREATE TABLE outer_t (
                        id INT,
                        sym SYMBOL CAPACITY 64,
                        str_col STRING,
                        vch_col VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO outer_t
                    SELECT
                        x::INT,
                        CASE WHEN x % 20 = 0 THEN NULL WHEN x = 3 THEN 'café' WHEN x = 5 THEN '🚀rocket' ELSE 'val_' || (x % 30) END,
                        CASE WHEN x % 20 = 0 THEN NULL WHEN x = 3 THEN 'café' WHEN x = 5 THEN '🚀rocket' ELSE 'val_' || (x % 30) END,
                        CASE WHEN x % 20 = 0 THEN NULL WHEN x = 3 THEN 'café' WHEN x = 5 THEN '🚀rocket' ELSE 'val_' || (x % 30) END,
                        '2024-01-01'::TIMESTAMP + x * 1000L
                    FROM long_sequence(500)""");

            // 10,000 rows across 5+ batches (BATCH_ROW_COUNT = 2,048) in 2 daily partitions.
            execute("""
                    CREATE TABLE sub_mmap (
                        s STRING,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO sub_mmap
                    SELECT
                        CASE WHEN x = 1 THEN NULL WHEN x = 4000 THEN 'café' ELSE 'val_' || (x % 12) END,
                        '2024-01-01'::TIMESTAMP + x * 1000L
                    FROM long_sequence(5_000)""");
            execute("""
                    INSERT INTO sub_mmap
                    SELECT
                        CASE WHEN x = 3500 THEN '🚀rocket' ELSE 'val_' || (10 + (x % 8)) END,
                        '2024-01-02'::TIMESTAMP + x * 1000L
                    FROM long_sequence(5_000)""");

            execute("CREATE TABLE sub_absent (k INT)");
            execute("INSERT INTO sub_absent SELECT x::INT FROM long_sequence(10)");
            execute("ALTER TABLE sub_absent ADD COLUMN s STRING");

            final Set<String> subMmapSet = new HashSet<>();
            subMmapSet.add(null);
            subMmapSet.add("café");
            subMmapSet.add("🚀rocket");
            for (int i = 0; i < 18; i++) {
                subMmapSet.add("val_" + i);
            }

            final AtomicInteger zeroCopyFlag = new AtomicInteger(-1);
            engine.getBatchTestHooks().setTextSlotZeroCopyObserver(zeroCopyFlag::set);
            try {
                final String[][] queryExpectations = {
                        // SymbolLookups path over 10,000 rows (5+ chunks); LATEST ON keeps unindexed sym IN/NOT IN
                        // on InSymbolCursorFunctionFactory / NativeCursorReader.Texts instead of Hash Semi/Anti/Mark Join.
                        {"SELECT id, sym FROM outer_t WHERE sym IN (SELECT s FROM sub_mmap) LATEST ON ts PARTITION BY id ORDER BY id", expectedOuterT("sym", subMmapSet, true)},
                        {"SELECT id, sym FROM outer_t WHERE sym NOT IN (SELECT s FROM sub_mmap) LATEST ON ts PARTITION BY id ORDER BY id", expectedOuterT("sym", subMmapSet, false)},
                        // Direct Rust TextSet path (non-column SYMBOL expression -> no SymbolLookups, reads multi-chunk SlotDesc in Rust!)
                        {"SELECT id, str_col FROM outer_t WHERE str_col::SYMBOL IN (SELECT s FROM sub_mmap) LATEST ON ts PARTITION BY id ORDER BY id", expectedOuterT("str_col", subMmapSet, true)},
                        {"SELECT id, str_col FROM outer_t WHERE str_col::SYMBOL NOT IN (SELECT s FROM sub_mmap) LATEST ON ts PARTITION BY id ORDER BY id", expectedOuterT("str_col", subMmapSet, false)},
                        {"SELECT id, vch_col FROM outer_t WHERE vch_col::SYMBOL IN (SELECT s FROM sub_mmap) LATEST ON ts PARTITION BY id ORDER BY id", expectedOuterT("vch_col", subMmapSet, true)},
                        // Mixed LAYOUT_ABSENT + multi-batch LAYOUT_STRING via UNION ALL
                        {"SELECT id, str_col FROM outer_t WHERE str_col::SYMBOL IN (SELECT s FROM sub_absent UNION ALL SELECT s FROM sub_mmap) LATEST ON ts PARTITION BY id ORDER BY id", expectedOuterT("str_col", subMmapSet, true)},
                };
                for (String[] qe : queryExpectations) {
                    zeroCopyFlag.set(-1);
                    assertBatchMatchesExpected(qe[0], qe[1]);
                    Assert.assertEquals("Multi-batch native mmap subquery must stay zero-copy: " + qe[0], 1, zeroCopyFlag.get());
                }

                // DROP PARTITION on subquery table mid-cursor while multi-chunk SnapshotPages are retained!
                final String dropSql = "SELECT id, str_col FROM outer_t WHERE str_col::SYMBOL IN (SELECT s FROM sub_mmap) LATEST ON ts PARTITION BY id ORDER BY id";
                final String expected = expectedOuterT("str_col", subMmapSet, true);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();

                zeroCopyFlag.set(-1);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (
                        RecordCursorFactory bf = select(dropSql);
                        RecordCursor bc = bf.getCursor(sqlExecutionContext)
                ) {
                    final StringSink actual = new StringSink();
                    final var meta = bf.getMetadata();
                    CursorPrinter.println(meta, actual);
                    Assert.assertTrue(bc.hasNext());
                    CursorPrinter.println(bc.getRecord(), meta, actual);
                    Assert.assertEquals("Expected multi-chunk zero-copy before drop", 1, zeroCopyFlag.get());

                    try (SqlExecutionContextImpl dropCtx = new SqlExecutionContextImpl(engine, 1)) {
                        dropCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                        engine.execute("ALTER TABLE sub_mmap DROP PARTITION LIST '2024-01-01'", dropCtx);
                    }

                    while (bc.hasNext()) {
                        CursorPrinter.println(bc.getRecord(), meta, actual);
                    }
                    TestUtils.assertEquals("DROP PARTITION mid-cursor must keep pinned SnapshotPages intact", expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            } finally {
                engine.getBatchTestHooks().setTextSlotZeroCopyObserver(null);
            }
        });
    }

    @Test
    public void testWideParquetWindowRatioGuardAndNarrowParquetZeroCopyInIoAndDirectIo() throws Exception {
        for (boolean isDirect : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_000);

                execute("""
                        CREATE TABLE outer_io (
                            id INT,
                            sym SYMBOL CAPACITY 64,
                            str_col STRING,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("""
                        INSERT INTO outer_io
                        SELECT
                            x::INT,
                            CASE WHEN x % 15 = 0 THEN NULL ELSE 'k_' || (x % 25) END,
                            CASE WHEN x % 15 = 0 THEN NULL ELSE 'k_' || (x % 25) END,
                            '2024-03-01'::TIMESTAMP + x * 1000L
                        FROM long_sequence(400)""");

                // Wide Parquet table: narrow STRING column `s` alongside 15 wide payload/filter columns
                // so decoded FrameStorage + ChunkStorage pooled window bytes are >> 4x `s`'s own bytes!
                execute("""
                        CREATE TABLE wide_pq (
                            s STRING,
                            p0 LONG PARQUET(PLAIN, UNCOMPRESSED), p1 LONG PARQUET(PLAIN, UNCOMPRESSED),
                            p2 LONG PARQUET(PLAIN, UNCOMPRESSED), p3 LONG PARQUET(PLAIN, UNCOMPRESSED),
                            p4 LONG PARQUET(PLAIN, UNCOMPRESSED), p5 LONG PARQUET(PLAIN, UNCOMPRESSED),
                            p6 LONG PARQUET(PLAIN, UNCOMPRESSED), p7 LONG PARQUET(PLAIN, UNCOMPRESSED),
                            p8 LONG PARQUET(PLAIN, UNCOMPRESSED), p9 LONG PARQUET(PLAIN, UNCOMPRESSED),
                            w0 VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED), w1 VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED),
                            w2 VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED), w3 VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED),
                            w4 VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED),
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("""
                        INSERT INTO wide_pq
                        SELECT
                            CASE WHEN x % 100 = 0 THEN NULL ELSE 'k_' || (x % 15) END,
                            x, x + 1, x + 2, x + 3, x + 4,
                            x + 5, x + 6, x + 7, x + 8, x + 9,
                            'wide_padding_value_0_' || lpad(x::STRING, 40, 'a'),
                            'wide_padding_value_1_' || lpad(x::STRING, 40, 'b'),
                            'wide_padding_value_2_' || lpad(x::STRING, 40, 'c'),
                            'wide_padding_value_3_' || lpad(x::STRING, 40, 'd'),
                            'wide_padding_value_4_' || lpad(x::STRING, 40, 'e'),
                            '2024-03-01'::TIMESTAMP + x * 1000L
                        FROM long_sequence(10_000)""");
                execute("INSERT INTO wide_pq (s, p0, ts) VALUES ('k_0', 0, '2024-03-02T00:00:00.000000Z')");
                execute("ALTER TABLE wide_pq CONVERT PARTITION TO PARQUET LIST '2024-03-01'");

                // Narrow Parquet table: ONLY `s STRING` with sizable strings so payload dominates pooled window bytes (<= 4x)!
                execute("""
                        CREATE TABLE narrow_pq (
                            s STRING,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("""
                        INSERT INTO narrow_pq
                        SELECT
                            'k_' || (x % 15) || '_' || lpad(x::STRING, 96, 'z'),
                            '2024-03-01'::TIMESTAMP + x * 1000L
                        FROM long_sequence(10_000)""");
                execute("INSERT INTO narrow_pq VALUES ('tail_val', '2024-03-02T00:00:00.000000Z')");
                execute("ALTER TABLE narrow_pq CONVERT PARTITION TO PARQUET LIST '2024-03-01'");

                final Set<String> wideSet = keySet(15, true);
                final String expectedWideSym = expectedOuterIo("sym", wideSet);
                final String expectedWideStr = expectedOuterIo("str_col", wideSet);
                final String expectedEmptySym = "id\tsym\n";
                final String expectedEmptyStr = "id\tstr_col\n";

                final AtomicInteger zeroCopyFlag = new AtomicInteger(-1);
                engine.getBatchTestHooks().setTextSlotZeroCopyObserver(zeroCopyFlag::set);
                try {
                    // 1a. Wide Parquet subquery with late materialization (ChunkStorage holds wide columns > 4x `s`)
                    //     and 1b. with `s` in WHERE (FrameStorage + ChunkStorage both hold wide columns >> 4x `s`):
                    //     4x window-ratio guard MUST spill narrow text and release wide PooledStorage windows!
                    final String wideSub = "SELECT s FROM wide_pq WHERE ts < '2024-03-02'"
                            + " AND p0 >= 0 AND p1 >= 0 AND p2 >= 0 AND p3 >= 0 AND p4 >= 0"
                            + " AND p5 >= 0 AND p6 >= 0 AND p7 >= 0 AND p8 >= 0 AND p9 >= 0"
                            + " AND length(w0) > 0 AND length(w1) > 0 AND length(w2) > 0 AND length(w3) > 0 AND length(w4) > 0";
                    final String wideSubSameFrame = wideSub + " AND (s IS NULL OR length(s) >= 0)";
                    zeroCopyFlag.set(-1);
                    assertBatchMatchesExpected("SELECT id, sym FROM outer_io WHERE sym IN (" + wideSub + ") LATEST ON ts PARTITION BY id ORDER BY id", expectedWideSym);
                    Assert.assertEquals("Wide Parquet late-mat (direct=" + isDirect + ") must trigger 4x window-ratio spill guard", 0, zeroCopyFlag.get());

                    zeroCopyFlag.set(-1);
                    assertBatchMatchesExpected("SELECT id, str_col FROM outer_io WHERE str_col::SYMBOL IN (" + wideSubSameFrame + ") LATEST ON ts PARTITION BY id ORDER BY id", expectedWideStr);
                    Assert.assertEquals("Wide Parquet same-window TextSet (direct=" + isDirect + ") must trigger 4x window-ratio spill guard", 0, zeroCopyFlag.get());

                    // 2. Narrow Parquet subquery within 4x budget -> stays multi-chunk zero-copy (observer == 1)!
                    zeroCopyFlag.set(-1);
                    assertBatchMatchesExpected("SELECT id, sym FROM outer_io WHERE sym IN (SELECT s FROM narrow_pq WHERE ts < '2024-03-02') LATEST ON ts PARTITION BY id ORDER BY id", expectedEmptySym);
                    Assert.assertEquals("Narrow Parquet within 4x budget (direct=" + isDirect + ") must stay zero-copy", 1, zeroCopyFlag.get());

                    // 3. Tight MemoryTracker budget on narrow Parquet: spills cleanly (or OOMs cleanly) with zero leak!
                    final String narrowSql = "SELECT id, str_col FROM outer_io WHERE str_col::SYMBOL IN (SELECT s FROM narrow_pq) LATEST ON ts PARTITION BY id ORDER BY id";
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024);
                        try {
                            zeroCopyFlag.set(-1);
                            withQueryEngine(QueryEngine.BATCH, () -> {
                                try (
                                        RecordCursorFactory bf = compiler.compile(narrowSql, sqlExecutionContext).getRecordCursorFactory();
                                        RecordCursor bc = bf.getCursor(sqlExecutionContext)
                                ) {
                                    TestUtils.assertCursor(expectedEmptyStr, bc, bf.getMetadata(), true, new StringSink());
                                } catch (CairoException e) {
                                    Assert.assertTrue("Expected OOM under tight tracker, got: " + e.getMessage(), e.isOutOfMemory());
                                }
                            });
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }

                    // Recovery check after tight memory limit.
                    zeroCopyFlag.set(-1);
                    assertBatchMatchesExpected("SELECT id, sym FROM outer_io WHERE sym IN (SELECT s FROM narrow_pq WHERE ts < '2024-03-02') LATEST ON ts PARTITION BY id ORDER BY id", expectedEmptySym);
                    Assert.assertEquals("Narrow Parquet recovery (direct=" + isDirect + ") must stay zero-copy", 1, zeroCopyFlag.get());

                    // 4a. Mid-accumulation spill via non-retainable CursorBatchSource STRING branch
                    //     following 5+ pinned PooledStorage chunks from narrow_pq.
                    zeroCopyFlag.set(-1);
                    assertBatchMatchesExpected(
                            "SELECT id, sym FROM outer_io WHERE sym IN ("
                                    + "SELECT s FROM narrow_pq WHERE ts < '2024-03-02' "
                                    + "UNION ALL "
                                    + "SELECT table_name FROM tables()"
                                    + ") LATEST ON ts PARTITION BY id ORDER BY id",
                            expectedEmptySym
                    );
                    Assert.assertEquals("Mid-accumulation non-retainable branch (direct=" + isDirect + ") must spill cleanly", 0, zeroCopyFlag.get());

                    // 4b. Mid-accumulation 4x window-ratio spill: 2+ pinned narrow_pq chunks (~275KB payload)
                    //     followed by wide_pq (~4MB PooledStorage >> 4x payload) spills mid-accumulation.
                    zeroCopyFlag.set(-1);
                    assertBatchMatchesExpected(
                            "SELECT id, sym FROM outer_io WHERE sym IN ("
                                    + "SELECT s FROM narrow_pq WHERE ts < '2024-03-01T00:00:02.500000Z' "
                                    + "UNION ALL "
                                    + wideSub
                                    + ") LATEST ON ts PARTITION BY id ORDER BY id",
                            expectedWideSym
                    );
                    Assert.assertEquals("Mid-accumulation narrow+wide UNION ALL (direct=" + isDirect + ") must spill cleanly", 0, zeroCopyFlag.get());

                    // 5. Mid-accumulation 4x window-ratio spill across multiple decoded windows on wide Parquet
                    //    under a moderate MemoryTracker limit (tight enough to force multi-window decoding).
                    final String multiWinSql = "SELECT id, sym FROM outer_io WHERE sym IN (" + wideSub + ") LATEST ON ts PARTITION BY id ORDER BY id";
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 << 20);
                        try {
                            zeroCopyFlag.set(-1);
                            withQueryEngine(QueryEngine.BATCH, () -> {
                                try (RecordCursorFactory bf = compiler.compile(multiWinSql, sqlExecutionContext).getRecordCursorFactory();
                                     RecordCursor bc = bf.getCursor(sqlExecutionContext)) {
                                    TestUtils.assertCursor(expectedWideSym, bc, bf.getMetadata(), true, new StringSink());
                                }
                            });
                            Assert.assertEquals("Multi-window wide Parquet (direct=" + isDirect + ") must spill mid-accumulation", 0, zeroCopyFlag.get());
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }

                    // 6. Mixed native mmap (SnapshotPages) + wide Parquet (FrameStorage PooledStorage) UNION ALL:
                    //    native mmap's large payload must NOT dilute wide Parquet's 4x PooledStorage guard (Fix #4).
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                    execute("""
                            CREATE TABLE big_native_mmap (
                                s STRING,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                    execute("""
                            INSERT INTO big_native_mmap
                            SELECT
                                'mmap_big_payload_' || lpad(x::STRING, 128, 'm'),
                                '2024-04-01'::TIMESTAMP + x * 1000L
                            FROM long_sequence(5_000)""");
                    try {
                        zeroCopyFlag.set(-1);
                        assertBatchMatchesExpected(
                                "SELECT id, sym FROM outer_io WHERE sym IN ("
                                        + "SELECT s FROM big_native_mmap "
                                        + "UNION ALL "
                                        + wideSubSameFrame
                                        + ") LATEST ON ts PARTITION BY id ORDER BY id",
                                expectedWideSym
                        );
                        Assert.assertEquals("Mixed native mmap + wide Parquet UNION ALL (direct=" + isDirect + ") must still spill PooledStorage", 0, zeroCopyFlag.get());
                    } finally {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                        execute("DROP TABLE IF EXISTS big_native_mmap");
                    }

                    // 7. Compiled-factory reuse across 0-row -> 1-chunk -> multi-chunk -> spilled -> multi-chunk executions.
                    //    Use mmap read mode so native partitions pin SnapshotPages (1-chunk & multi-chunk zero-copy)
                    //    while the wide Parquet partition pins PooledStorage (spilled by the 4x window-ratio guard).
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                    execute("""
                            CREATE TABLE reuse_sub (
                                tag INT,
                                s STRING,
                                w0 VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED),
                                w1 VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED),
                                w2 VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED),
                                w3 VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED),
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                    // Day 1 (converted to Parquet): tag=3 wide Parquet rows that trigger 4x window-ratio spill
                    execute("""
                            INSERT INTO reuse_sub
                            SELECT
                                3,
                                'k_' || (x % 15),
                                'pad0_' || lpad(x::STRING, 64, 'a'),
                                'pad1_' || lpad(x::STRING, 64, 'b'),
                                'pad2_' || lpad(x::STRING, 64, 'c'),
                                'pad3_' || lpad(x::STRING, 64, 'd'),
                                '2024-05-01'::TIMESTAMP + x * 1000L
                            FROM long_sequence(5_000)""");
                    // Day 2 (native): tag=1 (50 rows -> 1 chunk) and tag=2 (5,000 rows -> multi-chunk)
                    execute("""
                            INSERT INTO reuse_sub
                            SELECT
                                1,
                                'k_' || (x % 5),
                                'x', 'x', 'x', 'x',
                                '2024-05-02'::TIMESTAMP + x * 1000L
                            FROM long_sequence(50)""");
                    execute("""
                            INSERT INTO reuse_sub
                            SELECT
                                2,
                                'k_' || (x % 12),
                                'x', 'x', 'x', 'x',
                                '2024-05-02'::TIMESTAMP + (x + 1_000) * 1000L
                            FROM long_sequence(5_000)""");
                    execute("ALTER TABLE reuse_sub CONVERT PARTITION TO PARQUET LIST '2024-05-01'", sqlExecutionContext);

                    try {
                        final String reuseSql = "SELECT id, sym FROM outer_io WHERE sym IN ("
                                + "SELECT s FROM reuse_sub WHERE tag = $1"
                                + " AND length(w0) > 0 AND length(w1) > 0 AND length(w2) > 0 AND length(w3) > 0"
                                + " AND (s IS NULL OR length(s) >= 0)"
                                + ") LATEST ON ts PARTITION BY id ORDER BY id";
                        final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                        final SqlExecutionContextImpl bindCtx = new SqlExecutionContextImpl(engine, 1);
                        bindCtx.with(AllowAllSecurityContext.INSTANCE, bvs, null, -1, null);
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            bvs.setInt(0, 0);
                            bindCtx.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory reusedFactory = compiler.compile(reuseSql, bindCtx).getRecordCursorFactory()) {
                                final int[] tags = {0, 1, 2, 3, 2};
                                final int[] expectedFlags = {-1, 1, 1, 0, 1};
                                final String[] expectedByStep = {
                                        expectedEmptySym,
                                        expectedOuterIo("sym", keySet(5, false)),
                                        expectedOuterIo("sym", keySet(12, false)),
                                        expectedOuterIo("sym", keySet(15, false)),
                                        expectedOuterIo("sym", keySet(12, false)),
                                };
                                for (int step = 0; step < tags.length; step++) {
                                    bvs.setInt(0, tags[step]);
                                    zeroCopyFlag.set(-1);
                                    final StringSink act = new StringSink();
                                    try (RecordCursor c = reusedFactory.getCursor(bindCtx)) {
                                        CursorPrinter.println(c, reusedFactory.getMetadata(), act);
                                    }
                                    TestUtils.assertEquals("reuse step=" + step + " tag=" + tags[step], expectedByStep[step], act);
                                    if (expectedFlags[step] >= 0) {
                                        Assert.assertEquals(
                                                "reuse step=" + step + " tag=" + tags[step] + " direct=" + isDirect,
                                                expectedFlags[step],
                                                zeroCopyFlag.get()
                                        );
                                    }
                                }
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                        execute("DROP TABLE IF EXISTS reuse_sub");
                    }
                } finally {
                    engine.getBatchTestHooks().setTextSlotZeroCopyObserver(null);
                    execute("DROP TABLE IF EXISTS outer_io");
                    execute("DROP TABLE IF EXISTS wide_pq");
                    execute("DROP TABLE IF EXISTS narrow_pq");
                }
            });
        }
    }

    private static String expectedOuterIo(String colName, Set<String> allowed) {
        final StringBuilder sb = new StringBuilder();
        sb.append("id\t").append(colName).append('\n');
        for (int x = 1; x <= 400; x++) {
            final String val = (x % 15 == 0) ? null : "k_" + (x % 25);
            if (allowed.contains(val)) {
                sb.append(x).append('\t').append(val == null ? "" : val).append('\n');
            }
        }
        return sb.toString();
    }

    private static String expectedOuterT(String colName, Set<String> subSet, boolean isIn) {
        final StringBuilder sb = new StringBuilder();
        sb.append("id\t").append(colName).append('\n');
        for (int x = 1; x <= 500; x++) {
            final String val;
            if (x % 20 == 0) {
                val = null;
            } else if (x == 3) {
                val = "café";
            } else if (x == 5) {
                val = "🚀rocket";
            } else {
                val = "val_" + (x % 30);
            }
            if (subSet.contains(val) == isIn) {
                sb.append(x).append('\t').append(val == null ? "" : val).append('\n');
            }
        }
        return sb.toString();
    }

    private static Set<String> keySet(int count, boolean includeNull) {
        final Set<String> set = new HashSet<>();
        if (includeNull) {
            set.add(null);
        }
        for (int i = 0; i < count; i++) {
            set.add("k_" + i);
        }
        return set;
    }

    private void assertBatchMatchesExpected(String sql, String expected) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory bf = select(sql); RecordCursor bc = bf.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(bc, bf.getMetadata(), actual);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        TestUtils.assertEquals(sql, expected, actual);
    }
}
