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

package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.functions.catalogue.MatViewsFunctionFactory;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

public class MatViewsFunctionBackfillCacheTest extends AbstractCairoTest {

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // Two readers per table make pool exhaustion tests deterministic and cheap
        // without affecting normal single-reader catalogue scans.
        setProperty(PropertyKey.CAIRO_READER_POOL_MAX_SEGMENTS, 1);
        setProperty(PropertyKey.DEBUG_CAIRO_POOL_SEGMENT_SIZE, 2);
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testCompiledQueryInvalidatesCachedPeriodSamplerAcrossAlter() throws Exception {
        // Reuses one compiled materialized_views() factory across toTop() and ALTER MATERIALIZED VIEW
        // PERIOD changes so both length invalidation (3h -> 6h) and unit invalidation (1h -> 1d)
        // rebuild cachedPeriodSampler and produce exact backfill_max_ts cutoffs.
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T08:00:00.000000Z"));
            try {
                execute("CREATE TABLE base_us (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_us VALUES ('a', 1.0, '2024-09-10T11:30:00.000000Z')");
                drainWalQueue();

                // Created at 08:00 -> timerStartUs = 06:00 for 3h grid.
                execute("CREATE MATERIALIZED VIEW view_alter REFRESH MANUAL DEFERRED PERIOD (LENGTH 3h) AS (SELECT sym, last(price) AS price, ts FROM base_us SAMPLE BY 1h) PARTITION BY DAY");
                execute("ALTER MATERIALIZED VIEW view_alter SET REFRESH LIMIT 1 HOUR");
                drainWalAndMatViewQueues();

                // At now = 11:30, anchor = min(11:30, 11:30) = 11:30, ownFloor = 10:00.
                setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z"));

                final long expected09 = parseFloorPartialTimestamp("2024-09-10T09:00:00.000000Z");
                final long expected06 = parseFloorPartialTimestamp("2024-09-10T06:00:00.000000Z");
                final long expected10 = parseFloorPartialTimestamp("2024-09-10T10:00:00.000000Z");
                final long expected00 = parseFloorPartialTimestamp("2024-09-10T00:00:00.000000Z");

                final AtomicInteger periodSamplerCreations = new AtomicInteger();
                MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(periodSamplerCreations::incrementAndGet);
                try (RecordCursorFactory factory = select("SELECT view_name, backfill_max_ts FROM materialized_views()")) {
                    // 1. Initial scan caches (3, 'h') -> incompletePeriodStart = 09:00.
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals("view_alter", Chars.toString(record.getStrA(0)));
                        Assert.assertEquals(expected09, record.getTimestamp(1));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals(1, periodSamplerCreations.get());
                        assertUncachedValidatorOracle("view_alter", expected09);

                        // 2. Re-executing via toTop() hits cachedPeriodSampler for (3, 'h').
                        cursor.toTop();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(expected09, record.getTimestamp(1));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals(1, periodSamplerCreations.get());
                    }

                    // 3. ALTER 3h -> 6h isolates cachedPeriodLength != periodLength:
                    // ALTER at 11:30 sets timerStartUs = 06:00; a stale 3h sampler rounds 11:30 to 09:00
                    // whereas a rebuilt 6h sampler rounds 11:30 to 06:00.
                    execute("ALTER MATERIALIZED VIEW view_alter SET REFRESH MANUAL PERIOD (LENGTH 6h)");
                    drainWalAndMatViewQueues();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(expected06, record.getTimestamp(1));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals(2, periodSamplerCreations.get());
                        assertUncachedValidatorOracle("view_alter", expected06);
                    }

                    // 4. Intermediate scan on 1h primes cache with (1, 'h') so the next step isolates unit only.
                    // ALTER at 11:30 sets timerStartUs = 11:00; min(ownFloor=10:00, incomplete=11:00) = 10:00.
                    execute("ALTER MATERIALIZED VIEW view_alter SET REFRESH MANUAL PERIOD (LENGTH 1h)");
                    drainWalAndMatViewQueues();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(expected10, record.getTimestamp(1));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals(3, periodSamplerCreations.get());
                        assertUncachedValidatorOracle("view_alter", expected10);
                    }

                    // 5. ALTER 1h -> 1d isolates cachedPeriodLengthUnit != periodLengthUnit:
                    // ALTER at 11:30 sets timerStartUs = 00:00; a stale 1h sampler rounds 11:30 to 11:00
                    // (min with ownFloor = 10:00) whereas a rebuilt 1d sampler returns 00:00.
                    execute("ALTER MATERIALIZED VIEW view_alter SET REFRESH MANUAL PERIOD (LENGTH 1d)");
                    drainWalAndMatViewQueues();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(expected00, record.getTimestamp(1));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals(4, periodSamplerCreations.get());
                        assertUncachedValidatorOracle("view_alter", expected00);
                    }
                } finally {
                    MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(null);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDroppedBaseAndDropRecreateInvalidatesCache() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T15:30:00.000000Z"));
            try {
                // Part A: dropped base table (baseTableToken == null) falls back to wall clock with 0 borrows.
                execute("CREATE TABLE base_drop (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_drop VALUES ('a', 1.0, '2024-09-10T10:00:00.000000Z')");
                drainWalQueue();
                execute("CREATE MATERIALIZED VIEW view_dropped_base REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_drop SAMPLE BY 1h) PARTITION BY DAY");
                execute("ALTER MATERIALIZED VIEW view_dropped_base SET REFRESH LIMIT 1 HOUR");
                drainWalAndMatViewQueues();
                execute("DROP TABLE base_drop");
                drainWalQueue();

                final ReaderBorrowCounter dropBorrows = new ReaderBorrowCounter();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(dropBorrows);
                try {
                    // Wall clock 15:30 - 1h = 14:30 -> floored to 1h = 14:00.
                    final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views()");
                    Assert.assertEquals(1, rows.size());
                    Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T14:00:00.000000Z"), rows.get("view_dropped_base").longValue());
                    Assert.assertEquals(0, dropBorrows.totalBorrows());
                } finally {
                    engine.setPoolListener(previousListener);
                }

                execute("DROP MATERIALIZED VIEW view_dropped_base");
                drainWalQueue();

                // Part B: DROP + CREATE base table mid-scan produces a new TableToken (even though
                // lastAppliedBaseTxn is 1 for both tables) and invalidates the cached baseMaxTs.
                execute("CREATE TABLE base_recreate (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_recreate VALUES ('a', 1.0, '2024-09-10T12:00:00.000000Z')");
                drainWalQueue();
                execute("CREATE MATERIALIZED VIEW view_r1 REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_recreate SAMPLE BY 1h) PARTITION BY DAY");
                execute("CREATE MATERIALIZED VIEW view_r2 REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_recreate SAMPLE BY 1h) PARTITION BY DAY");
                execute("ALTER MATERIALIZED VIEW view_r1 SET REFRESH LIMIT 1 HOUR");
                execute("ALTER MATERIALIZED VIEW view_r2 SET REFRESH LIMIT 1 HOUR");
                drainWalAndMatViewQueues();

                final TableToken firstBaseToken = engine.verifyTableName("base_recreate");
                final long firstBaseTxn = engine.getTableSequencerAPI().getTxnTracker(firstBaseToken).getWriterTxn();

                final ReaderBorrowCounter recreateBorrows = new ReaderBorrowCounter();
                engine.setPoolListener(recreateBorrows);
                // Stepping row-by-row across a mid-scan base table drop/recreate requires a non-buffered
                // cursor; batch CursorSource drains up to 2048 rows on the first hasNext().
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (
                        RecordCursorFactory factory = select("SELECT view_name, backfill_max_ts FROM materialized_views()");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    final String firstView = Chars.toString(record.getStrA(0));
                    final long firstBackfillMaxTs = record.getTimestamp(1);
                    // Anchor min(12:00, 15:30) = 12:00 -> -1h = 11:00.
                    Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T11:00:00.000000Z"), firstBackfillMaxTs);
                    Assert.assertEquals(1, recreateBorrows.borrowsFor("base_recreate"));

                    // Recreate the base table with the same name and a newer timestamp (same writer txn).
                    execute("DROP TABLE base_recreate");
                    drainWalQueue();
                    execute("CREATE TABLE base_recreate (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO base_recreate VALUES ('a', 2.0, '2024-09-10T14:00:00.000000Z')");
                    drainWalQueue();

                    final TableToken secondBaseToken = engine.verifyTableName("base_recreate");
                    Assert.assertNotEquals(firstBaseToken, secondBaseToken);
                    Assert.assertEquals(firstBaseTxn, engine.getTableSequencerAPI().getTxnTracker(secondBaseToken).getWriterTxn());

                    Assert.assertTrue(cursor.hasNext());
                    final String secondView = Chars.toString(record.getStrA(0));
                    final long secondBackfillMaxTs = record.getTimestamp(1);
                    Assert.assertNotEquals(firstView, secondView);
                    // Anchor min(14:00, 15:30) = 14:00 -> -1h = 13:00.
                    Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z"), secondBackfillMaxTs);
                    Assert.assertEquals(2, recreateBorrows.borrowsFor("base_recreate"));

                    Assert.assertFalse(cursor.hasNext());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    engine.setPoolListener(previousListener);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testInterleavedNonLimitAndNonPeriodViewsDoNotEvictOrLeakPeriodSampler() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T08:00:00.000000Z"));
            try {
                execute("CREATE TABLE base_us (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_us VALUES ('a', 1.0, '2024-09-10T11:30:00.000000Z')");
                drainWalQueue();

                final long expected06 = parseFloorPartialTimestamp("2024-09-10T06:00:00.000000Z");
                final long expected10 = parseFloorPartialTimestamp("2024-09-10T10:00:00.000000Z");

                // Part A: a non-limit PERIOD (LENGTH 1d) view sits between two limit PERIOD (LENGTH 6h)
                // views in DependentViewGraph iteration order. ViewsListCursor must not allocate or evict
                // cachedPeriodSampler on the intervening non-limit view.
                final ObjList<TableToken> order = new ObjList<>();
                int pairsA = 0;
                String first6h = null;
                String last6h = null;
                String intervening1d = null;
                while (pairsA < 4 || intervening1d == null) {
                    execute("CREATE MATERIALIZED VIEW vp_6h_" + pairsA + " REFRESH MANUAL DEFERRED PERIOD (LENGTH 6h) AS (SELECT sym, last(price) AS price, ts FROM base_us SAMPLE BY 1h) PARTITION BY DAY");
                    execute("CREATE MATERIALIZED VIEW vp_1d_" + pairsA + " REFRESH MANUAL DEFERRED PERIOD (LENGTH 1d) AS (SELECT sym, last(price) AS price, ts FROM base_us SAMPLE BY 1h) PARTITION BY DAY");
                    pairsA++;

                    order.clear();
                    engine.getDependentViewGraph().getViews(order);
                    first6h = null;
                    last6h = null;
                    int first6hIdx = -1;
                    int last6hIdx = -1;
                    for (int i = 0, n = order.size(); i < n; i++) {
                        final String name = order.getQuick(i).getTableName();
                        if (name.startsWith("vp_6h_")) {
                            if (first6h == null) {
                                first6h = name;
                                first6hIdx = i;
                            }
                            last6h = name;
                            last6hIdx = i;
                        }
                    }
                    intervening1d = null;
                    if (first6hIdx >= 0 && last6hIdx > first6hIdx) {
                        for (int i = first6hIdx + 1; i < last6hIdx; i++) {
                            final String name = order.getQuick(i).getTableName();
                            if (name.startsWith("vp_1d_")) {
                                intervening1d = name;
                                break;
                            }
                        }
                    }
                }
                Assert.assertNotNull(first6h);
                Assert.assertNotNull(last6h);
                Assert.assertNotEquals(first6h, last6h);
                Assert.assertNotNull("expected a non-limit 1d view between the two 6h limit views", intervening1d);

                execute("ALTER MATERIALIZED VIEW " + first6h + " SET REFRESH LIMIT 1 HOUR");
                execute("ALTER MATERIALIZED VIEW " + last6h + " SET REFRESH LIMIT 1 HOUR");
                drainWalAndMatViewQueues();

                setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z"));

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final AtomicInteger periodSamplerCreations = new AtomicInteger();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(borrows);
                MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(periodSamplerCreations::incrementAndGet);
                try {
                    final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views()");
                    Assert.assertEquals(pairsA * 2, rows.size());
                    for (Map.Entry<String, Long> entry : rows.entrySet()) {
                        if (entry.getKey().equals(first6h) || entry.getKey().equals(last6h)) {
                            Assert.assertEquals(expected06, entry.getValue().longValue());
                        } else {
                            Assert.assertEquals(Numbers.LONG_NULL, entry.getValue().longValue());
                        }
                    }
                    Assert.assertEquals(1, periodSamplerCreations.get());
                    Assert.assertEquals(1, borrows.borrowsFor("base_us"));
                    Assert.assertEquals(1, borrows.totalBorrows());
                } finally {
                    MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(null);
                    engine.setPoolListener(previousListener);
                }

                // Cross-check without the test listener installed (covers listener == null path) and
                // against the uncached validator oracle.
                final Map<String, Long> rowsNoListener = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views()");
                Assert.assertEquals(expected06, rowsNoListener.get(first6h).longValue());
                Assert.assertEquals(expected06, rowsNoListener.get(last6h).longValue());
                Assert.assertEquals(Numbers.LONG_NULL, rowsNoListener.get(intervening1d).longValue());
                assertUncachedValidatorOracle(first6h, expected06);
                assertUncachedValidatorOracle(last6h, expected06);
                assertUncachedValidatorOracle(intervening1d, Numbers.LONG_NULL);

                for (int i = 0; i < pairsA; i++) {
                    execute("DROP MATERIALIZED VIEW vp_6h_" + i);
                    execute("DROP MATERIALIZED VIEW vp_1d_" + i);
                }
                drainWalQueue();

                // Part B: a non-PERIOD limit view sits between two limit PERIOD (LENGTH 6h) views in
                // DependentViewGraph iteration order. ViewsListCursor must reset periodSampler to null
                // on the non-PERIOD view (returning ownFloor 10:00, not 06:00) without evicting cachedPeriodSampler.
                setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T08:00:00.000000Z"));
                int pairsB = 0;
                String interveningNoPeriod = null;
                while (pairsB < 4 || interveningNoPeriod == null) {
                    execute("CREATE MATERIALIZED VIEW vp2_6h_" + pairsB + " REFRESH MANUAL DEFERRED PERIOD (LENGTH 6h) AS (SELECT sym, last(price) AS price, ts FROM base_us SAMPLE BY 1h) PARTITION BY DAY");
                    execute("CREATE MATERIALIZED VIEW v_noper_" + pairsB + " REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_us SAMPLE BY 1h) PARTITION BY DAY");
                    execute("ALTER MATERIALIZED VIEW vp2_6h_" + pairsB + " SET REFRESH LIMIT 1 HOUR");
                    execute("ALTER MATERIALIZED VIEW v_noper_" + pairsB + " SET REFRESH LIMIT 1 HOUR");
                    pairsB++;

                    order.clear();
                    engine.getDependentViewGraph().getViews(order);
                    int firstIdx = -1;
                    int lastIdx = -1;
                    for (int i = 0, n = order.size(); i < n; i++) {
                        if (order.getQuick(i).getTableName().startsWith("vp2_6h_")) {
                            if (firstIdx < 0) {
                                firstIdx = i;
                            }
                            lastIdx = i;
                        }
                    }
                    interveningNoPeriod = null;
                    if (firstIdx >= 0 && lastIdx > firstIdx) {
                        for (int i = firstIdx + 1; i < lastIdx; i++) {
                            final String name = order.getQuick(i).getTableName();
                            if (name.startsWith("v_noper_")) {
                                interveningNoPeriod = name;
                                break;
                            }
                        }
                    }
                }
                drainWalAndMatViewQueues();
                Assert.assertNotNull("expected a non-PERIOD limit view between two 6h PERIOD limit views", interveningNoPeriod);

                setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z"));

                periodSamplerCreations.set(0);
                MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(periodSamplerCreations::incrementAndGet);
                try {
                    final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views()");
                    Assert.assertEquals(pairsB * 2, rows.size());
                    for (Map.Entry<String, Long> entry : rows.entrySet()) {
                        if (entry.getKey().startsWith("vp2_6h_")) {
                            Assert.assertEquals("PERIOD 6h view " + entry.getKey(), expected06, entry.getValue().longValue());
                        } else {
                            Assert.assertEquals("non-PERIOD view " + entry.getKey(), expected10, entry.getValue().longValue());
                        }
                    }
                    Assert.assertEquals(1, periodSamplerCreations.get());
                } finally {
                    MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(null);
                }

                assertUncachedValidatorOracle("vp2_6h_0", expected06);
                assertUncachedValidatorOracle(interveningNoPeriod, expected10);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testInterleavedSharedBasesBorrowOneReaderPerBase() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T15:30:00.000000Z"));
            try {
                execute("CREATE TABLE base_us (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE base_ns (sym SYMBOL, price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_us VALUES ('a', 1.0, '2024-09-10T12:00:00.000000Z')");
                execute("INSERT INTO base_ns VALUES ('a', 2.0, '2024-09-10T14:00:00.000000Z')");
                drainWalQueue();

                // Create views split across 2 bases (at least 3 per base) until their dirName
                // hash order in DependentViewGraph actually interleaves (switches > 1).
                int perBase = 0;
                while (perBase < 3 || countBaseSwitches() <= 1) {
                    final String idx = perBase < 10 ? "0" + perBase : Integer.toString(perBase);
                    execute("CREATE MATERIALIZED VIEW view_us_" + idx + " REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_us SAMPLE BY 1h) PARTITION BY DAY");
                    execute("ALTER MATERIALIZED VIEW view_us_" + idx + " SET REFRESH LIMIT 1 HOUR");
                    execute("CREATE MATERIALIZED VIEW view_ns_" + idx + " REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_ns SAMPLE BY 1h) PARTITION BY DAY");
                    execute("ALTER MATERIALIZED VIEW view_ns_" + idx + " SET REFRESH LIMIT 1 HOUR");
                    perBase++;
                }
                drainWalAndMatViewQueues();

                // Verify the graph iteration actually switches bases more than once so a 1-slot cache thrashes.
                Assert.assertTrue("expected interleaved base tables in DependentViewGraph", countBaseSwitches() > 1);
                final int totalViews = perBase * 2;

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(borrows);
                try {
                    final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name");
                    Assert.assertEquals(totalViews, rows.size());
                    final long expectedUs = parseFloorPartialTimestamp("2024-09-10T11:00:00.000000Z");
                    final long expectedNs = parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z");
                    for (int i = 0; i < perBase; i++) {
                        final String idx = i < 10 ? "0" + i : Integer.toString(i);
                        Assert.assertEquals(expectedUs, rows.get("view_us_" + idx).longValue());
                        Assert.assertEquals(expectedNs, rows.get("view_ns_" + idx).longValue());
                    }
                    Assert.assertEquals(1, borrows.borrowsFor("base_us"));
                    Assert.assertEquals(1, borrows.borrowsFor("base_ns"));
                    Assert.assertEquals(2, borrows.totalBorrows());

                    // Two explicit passes via toTop() on the unbuffered cursor open 1 reader per base per pass (2 per base total).
                    borrows.reset();
                    try (
                            RecordCursorFactory factory = select("SELECT view_name, backfill_max_ts FROM materialized_views()");
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        for (int pass = 0; pass < 2; pass++) {
                            if (pass > 0) {
                                cursor.toTop();
                            }
                            int count = 0;
                            while (cursor.hasNext()) {
                                count++;
                            }
                            Assert.assertEquals(totalViews, count);
                        }
                    }
                    Assert.assertEquals(2, borrows.borrowsFor("base_us"));
                    Assert.assertEquals(2, borrows.borrowsFor("base_ns"));
                    Assert.assertEquals(4, borrows.totalBorrows());

                    final StringBuilder expectedTable = new StringBuilder("view_name\tbackfill_max_ts\n");
                    for (int i = 0; i < perBase; i++) {
                        final String idx = i < 10 ? "0" + i : Integer.toString(i);
                        expectedTable.append("view_ns_").append(idx).append("\t2024-09-10T13:00:00.000000Z\n");
                    }
                    for (int i = 0; i < perBase; i++) {
                        final String idx = i < 10 ? "0" + i : Integer.toString(i);
                        expectedTable.append("view_us_").append(idx).append("\t2024-09-10T11:00:00.000000Z\n");
                    }
                    assertQuery("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name")
                            .noLeakCheck()
                            .returns(expectedTable.toString());
                } finally {
                    engine.setPoolListener(previousListener);
                }

                // Cross-check against single-view queries where no prior cache entry exists.
                assertSingleViewOracle("view_us_00", parseFloorPartialTimestamp("2024-09-10T11:00:00.000000Z"));
                assertSingleViewOracle("view_ns_00", parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z"));
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testMidScanBaseTxnAdvanceAndToTopAndCompiledReuse() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T16:30:00.000000Z"));
            try {
                execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T12:00:00.000000Z')");
                drainWalQueue();
                // Two manual deferred views share base_price without a prior refresh floor so
                // backfill_max_ts reflects the live base max(ts) directly.
                execute("CREATE MATERIALIZED VIEW view_m1 REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
                execute("CREATE MATERIALIZED VIEW view_m2 REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
                execute("ALTER MATERIALIZED VIEW view_m1 SET REFRESH LIMIT 1 HOUR");
                execute("ALTER MATERIALIZED VIEW view_m2 SET REFRESH LIMIT 1 HOUR");
                drainWalAndMatViewQueues();

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(borrows);
                // Stepping row-by-row across a mid-scan base txn advance requires a non-buffered
                // cursor; batch CursorSource drains up to 2048 rows on the first hasNext().
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory factory = select("SELECT view_name, backfill_max_ts FROM materialized_views()")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        Assert.assertTrue(cursor.hasNext());
                        // Row 1 sees base max(ts) = 12:00 -> backfill_max_ts = 11:00.
                        Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T11:00:00.000000Z"), record.getTimestamp(1));
                        Assert.assertEquals(1, borrows.borrowsFor("base_price"));

                        // Advance base_price txn mid-scan before row 2 is read.
                        execute("INSERT INTO base_price VALUES ('a', 2.0, '2024-09-10T14:00:00.000000Z')");
                        drainWalQueue();

                        // Row 2 hits the existing slot for base_price with a newer lastAppliedBaseTxn,
                        // re-borrows a reader, and updates the slot in place.
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z"), record.getTimestamp(1));
                        Assert.assertEquals(2, borrows.borrowsFor("base_price"));
                        Assert.assertFalse(cursor.hasNext());

                        // toTop() clears the baseMaxTs cache; re-scanning both rows borrows once.
                        borrows.reset();
                        cursor.toTop();
                        int count = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z"), record.getTimestamp(1));
                            count++;
                        }
                        Assert.assertEquals(2, count);
                        Assert.assertEquals(1, borrows.borrowsFor("base_price"));
                    }

                    // Reusing the compiled factory after another base write picks up the new timestamp.
                    execute("INSERT INTO base_price VALUES ('a', 3.0, '2024-09-10T15:00:00.000000Z')");
                    drainWalQueue();
                    borrows.reset();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        int count = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T14:00:00.000000Z"), record.getTimestamp(1));
                            count++;
                        }
                        Assert.assertEquals(2, count);
                        Assert.assertEquals(1, borrows.borrowsFor("base_price"));
                    }

                    // Restore engine before testing the normal full scan on the active engine.
                    sqlExecutionContext.setQueryEngine(previousEngine);

                    // Adding an immediate view on the same base table shares the single cached borrow.
                    execute("CREATE MATERIALIZED VIEW view_imm REFRESH IMMEDIATE AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
                    execute("ALTER MATERIALIZED VIEW view_imm SET REFRESH LIMIT 1 HOUR");
                    drainWalAndMatViewQueues();
                    borrows.reset();
                    final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views()");
                    Assert.assertEquals(3, rows.size());
                    final long expected = parseFloorPartialTimestamp("2024-09-10T14:00:00.000000Z");
                    Assert.assertEquals(expected, rows.get("view_m1").longValue());
                    Assert.assertEquals(expected, rows.get("view_m2").longValue());
                    Assert.assertEquals(expected, rows.get("view_imm").longValue());
                    Assert.assertEquals(1, borrows.borrowsFor("base_price"));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    engine.setPoolListener(previousListener);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testMidScanBaseTxnAdvanceReusesUpdatedSlotOnThirdRow() throws Exception {
        // Protects in-place update of baseMaxTsEntries at slot/slot+1 after a mid-scan txn advance:
        // row 2 updates the existing slot, and row 3 in the same cursor pass must read back the
        // updated (txn, maxTs) without borrowing a third reader.
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T16:30:00.000000Z"));
            try {
                execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T12:00:00.000000Z')");
                drainWalQueue();
                execute("CREATE MATERIALIZED VIEW view_m1 REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
                execute("CREATE MATERIALIZED VIEW view_m2 REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
                execute("CREATE MATERIALIZED VIEW view_m3 REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
                execute("ALTER MATERIALIZED VIEW view_m1 SET REFRESH LIMIT 1 HOUR");
                execute("ALTER MATERIALIZED VIEW view_m2 SET REFRESH LIMIT 1 HOUR");
                execute("ALTER MATERIALIZED VIEW view_m3 SET REFRESH LIMIT 1 HOUR");
                drainWalAndMatViewQueues();

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(borrows);
                // Stepping row-by-row across a mid-scan base txn advance requires a non-buffered
                // cursor; batch CursorSource drains up to 2048 rows on the first hasNext().
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (
                        RecordCursorFactory factory = select("SELECT view_name, backfill_max_ts FROM materialized_views()");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final Record record = cursor.getRecord();
                    // Row 1 caches (txn1, 12:00) -> backfill_max_ts = 11:00.
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T11:00:00.000000Z"), record.getTimestamp(1));
                    Assert.assertEquals(1, borrows.borrowsFor("base_price"));

                    // Advance base_price txn mid-scan before reading rows 2 and 3.
                    execute("INSERT INTO base_price VALUES ('a', 2.0, '2024-09-10T14:00:00.000000Z')");
                    drainWalQueue();

                    // Row 2 re-borrows and updates the existing slot in place with (txn2, 14:00).
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z"), record.getTimestamp(1));
                    Assert.assertEquals(2, borrows.borrowsFor("base_price"));

                    // Row 3 in the same cursor pass hits the updated slot without another borrow.
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z"), record.getTimestamp(1));
                    Assert.assertEquals(2, borrows.borrowsFor("base_price"));

                    Assert.assertFalse(cursor.hasNext());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    engine.setPoolListener(previousListener);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testMonthsRefreshLimitCachesBaseReaderAndComputesBoundary() throws Exception {
        // Negative refreshLimitHoursOrMonths encodes months (-1 = 1 MONTH).
        // Guards against mistaking refreshLimitHoursOrMonths != 0 for > 0.
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z"));
            try {
                execute("CREATE TABLE base_months (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_months VALUES ('a', 1.0, '2024-09-10T12:00:00.000000Z')");
                drainWalQueue();
                execute("CREATE MATERIALIZED VIEW view_m1 REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_months SAMPLE BY 1h) PARTITION BY DAY");
                execute("CREATE MATERIALIZED VIEW view_m2 REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_months SAMPLE BY 1h) PARTITION BY DAY");
                execute("ALTER MATERIALIZED VIEW view_m1 SET REFRESH LIMIT 1 MONTH");
                execute("ALTER MATERIALIZED VIEW view_m2 SET REFRESH LIMIT 1 MONTH");
                drainWalAndMatViewQueues();

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final AtomicInteger samplerCreations = new AtomicInteger();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(borrows);
                MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(samplerCreations::incrementAndGet);
                try {
                    // addMonths(2024-09-10T12:00, -1) = 2024-08-10T12:00, snapped to 1h = 2024-08-10T12:00.
                    final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name");
                    final long expected = parseFloorPartialTimestamp("2024-08-10T12:00:00.000000Z");
                    Assert.assertEquals(2, rows.size());
                    Assert.assertEquals(expected, rows.get("view_m1").longValue());
                    Assert.assertEquals(expected, rows.get("view_m2").longValue());
                    Assert.assertEquals(1, borrows.borrowsFor("base_months"));
                    Assert.assertEquals(1, borrows.totalBorrows());
                    Assert.assertEquals(1, samplerCreations.get());
                } finally {
                    MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(null);
                    engine.setPoolListener(previousListener);
                }

                assertQuery("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name")
                        .noLeakCheck()
                        .returns("""
                                view_name\tbackfill_max_ts
                                view_m1\t2024-08-10T12:00:00.000000Z
                                view_m2\t2024-08-10T12:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNonLimitViewInterleavedDoesNotEvictCachedSampler() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z"));
            try {
                execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T12:00:00.000000Z')");
                drainWalQueue();

                // Create 1h and 2h views until two 1h views bracket at least one 2h view in
                // DependentViewGraph iteration order.
                final ObjList<TableToken> order = new ObjList<>();
                int pairs = 0;
                String first1h = null;
                String last1h = null;
                boolean has2hBetween = false;
                while (pairs < 4 || !has2hBetween) {
                    execute("CREATE MATERIALIZED VIEW v_1h_" + pairs + " REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
                    execute("CREATE MATERIALIZED VIEW v_2h_" + pairs + " REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 2h) PARTITION BY DAY");
                    pairs++;

                    order.clear();
                    engine.getDependentViewGraph().getViews(order);
                    first1h = null;
                    last1h = null;
                    int first1hIdx = -1;
                    int last1hIdx = -1;
                    for (int i = 0, n = order.size(); i < n; i++) {
                        final String name = order.getQuick(i).getTableName();
                        if (name.startsWith("v_1h_")) {
                            if (first1h == null) {
                                first1h = name;
                                first1hIdx = i;
                            }
                            last1h = name;
                            last1hIdx = i;
                        }
                    }
                    has2hBetween = false;
                    if (first1hIdx >= 0 && last1hIdx > first1hIdx) {
                        for (int i = first1hIdx + 1; i < last1hIdx; i++) {
                            if (order.getQuick(i).getTableName().startsWith("v_2h_")) {
                                has2hBetween = true;
                                break;
                            }
                        }
                    }
                }
                drainWalAndMatViewQueues();
                Assert.assertNotNull(first1h);
                Assert.assertNotNull(last1h);
                Assert.assertNotEquals(first1h, last1h);
                Assert.assertTrue("expected a 2h non-limit view between the two 1h limit views", has2hBetween);

                // Enable REFRESH LIMIT only on the bracketing pair of 1h views; every other view (including
                // the intervening 2h view) has REFRESH LIMIT = 0 and must neither allocate nor evict cachedSampler.
                execute("ALTER MATERIALIZED VIEW " + first1h + " SET REFRESH LIMIT 1 HOUR");
                execute("ALTER MATERIALIZED VIEW " + last1h + " SET REFRESH LIMIT 1 HOUR");
                drainWalAndMatViewQueues();

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final AtomicInteger samplerCreations = new AtomicInteger();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(borrows);
                MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(samplerCreations::incrementAndGet);
                try {
                    final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views()");
                    Assert.assertEquals(pairs * 2, rows.size());
                    final long expectedLimit = parseFloorPartialTimestamp("2024-09-10T11:00:00.000000Z");
                    for (Map.Entry<String, Long> entry : rows.entrySet()) {
                        if (entry.getKey().equals(first1h) || entry.getKey().equals(last1h)) {
                            Assert.assertEquals(expectedLimit, entry.getValue().longValue());
                        } else {
                            Assert.assertEquals(Numbers.LONG_NULL, entry.getValue().longValue());
                        }
                    }
                    // The first 1h limit view allocates the sampler, non-limit views skip sampler creation
                    // without evicting it, and the second 1h limit view hits cachedSampler.
                    Assert.assertEquals(1, samplerCreations.get());
                    Assert.assertEquals(1, borrows.borrowsFor("base_price"));
                    Assert.assertEquals(1, borrows.totalBorrows());
                } finally {
                    MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(null);
                    engine.setPoolListener(previousListener);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNonLimitViewsDoNotAllocateSamplersOrBorrowReaders() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z"));
            try {
                execute("CREATE TABLE base_a (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE base_b (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_a VALUES ('a', 1.0, '2024-09-10T12:00:00.000000Z')");
                execute("INSERT INTO base_b VALUES ('a', 2.0, '2024-09-10T12:00:00.000000Z')");
                drainWalQueue();
                execute("CREATE MATERIALIZED VIEW view_1h REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_a SAMPLE BY 1h) PARTITION BY DAY");
                execute("CREATE MATERIALIZED VIEW view_2h REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_b SAMPLE BY 2h) PARTITION BY DAY");
                execute("CREATE MATERIALIZED VIEW view_dst REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_a SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York') PARTITION BY DAY");
                drainWalAndMatViewQueues();

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final AtomicInteger samplerCreations = new AtomicInteger();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(borrows);
                MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(samplerCreations::incrementAndGet);
                try {
                    assertQuery("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name")
                            .noLeakCheck()
                            .returns("""
                                    view_name\tbackfill_max_ts
                                    view_1h\t
                                    view_2h\t
                                    view_dst\t
                                    """);
                    Assert.assertEquals(0, samplerCreations.get());
                    Assert.assertEquals(0, borrows.totalBorrows());
                } finally {
                    MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(null);
                    engine.setPoolListener(previousListener);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBoundaryEpochAndEmptyBaseTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z"));
            try {
                // 4 distinct base tables testing sentinel-adjacent and boundary values:
                // - base_empty: Long.MIN_VALUE (empty table -> falls back to wall clock 12:30 - 1h = 11:00)
                // - base_zero: 0 us = 1970-01-01T00:00:00.000000Z -> -1h = 1969-12-31T23:00:00.000000Z (negative)
                // - base_min_pos: 1 us = 1970-01-01T00:00:00.000001Z -> -1h = 1969-12-31T23:00:00.000001Z -> floor 23:00
                // - base_ns: TIMESTAMP_NS post-1970 2024-09-10T10:00 -> -1h = 09:00
                execute("CREATE TABLE base_empty (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE base_zero (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE base_min_pos (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE base_ns (sym SYMBOL, price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_zero VALUES ('a', 1.0, '1970-01-01T00:00:00.000000Z')");
                execute("INSERT INTO base_min_pos VALUES ('a', 1.0, '1970-01-01T00:00:00.000001Z')");
                execute("INSERT INTO base_ns VALUES ('a', 1.0, '2024-09-10T10:00:00.000000Z')");
                drainWalQueue();

                final String[] bases = {"base_empty", "base_zero", "base_min_pos", "base_ns"};
                for (String base : bases) {
                    for (int i = 0; i < 2; i++) {
                        final String view = "v_" + base + "_" + i;
                        execute("CREATE MATERIALIZED VIEW " + view + " REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM " + base + " SAMPLE BY 1h) PARTITION BY DAY");
                        execute("ALTER MATERIALIZED VIEW " + view + " SET REFRESH LIMIT 1 HOUR");
                    }
                }
                drainWalAndMatViewQueues();

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(borrows);
                try {
                    final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name");
                    Assert.assertEquals(8, rows.size());
                    final long expectedEmpty = parseFloorPartialTimestamp("2024-09-10T11:00:00.000000Z");
                    final long expectedPre1970 = parseFloorPartialTimestamp("1969-12-31T23:00:00.000000Z");
                    final long expectedNs = parseFloorPartialTimestamp("2024-09-10T09:00:00.000000Z");
                    for (int i = 0; i < 2; i++) {
                        Assert.assertEquals(expectedEmpty, rows.get("v_base_empty_" + i).longValue());
                        Assert.assertEquals(expectedPre1970, rows.get("v_base_zero_" + i).longValue());
                        Assert.assertEquals(expectedPre1970, rows.get("v_base_min_pos_" + i).longValue());
                        Assert.assertEquals(expectedNs, rows.get("v_base_ns_" + i).longValue());
                    }
                    // Each base -- including empty (Long.MIN_VALUE) and epoch zero (0L) -- must be cached after 1 borrow.
                    for (String base : bases) {
                        Assert.assertEquals("borrows for " + base, 1, borrows.borrowsFor(base));
                    }
                    Assert.assertEquals(4, borrows.totalBorrows());
                } finally {
                    engine.setPoolListener(previousListener);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPeriodSamplerKeyFieldsEachInvalidateIndividually() throws Exception {
        // Isolates every key field of cachedPeriodSampler (periodLength, periodLengthUnit) in 2-view
        // pairs guaranteed to visit both views adjacently in either DependentViewGraph hash order,
        // and verifies cache hits when the key matches across differing non-key view attributes.
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T08:00:00.000000Z"));
            try {
                execute("CREATE TABLE base_us (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE base_ns (sym SYMBOL, price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_us VALUES ('a', 1.0, '2024-09-10T11:30:00.000000Z')");
                execute("INSERT INTO base_ns VALUES ('a', 1.0, '2024-09-10T11:30:00.000000Z')");
                drainWalQueue();

                // 1a. Length differs (3h vs 6h), unit matches ('h'): both hash orders produce wrong
                // backfill_max_ts if cachedPeriodLength != periodLength is dropped.
                assertTwoViewPeriodSamplerCount(
                        "base_us", "PERIOD (LENGTH 3h)", "2024-09-10T09:00:00.000000Z",
                        "base_us", "PERIOD (LENGTH 6h)", "2024-09-10T06:00:00.000000Z",
                        2,
                        1
                );
                // 1b. Length differs (1h vs 6h), unit matches ('h').
                assertTwoViewPeriodSamplerCount(
                        "base_us", "PERIOD (LENGTH 1h)", "2024-09-10T10:00:00.000000Z",
                        "base_us", "PERIOD (LENGTH 6h)", "2024-09-10T06:00:00.000000Z",
                        2,
                        1
                );
                // 2. Unit differs (1h vs 1d), length matches (1): both hash orders produce wrong
                // backfill_max_ts if cachedPeriodLengthUnit != periodLengthUnit is dropped.
                assertTwoViewPeriodSamplerCount(
                        "base_us", "PERIOD (LENGTH 1h)", "2024-09-10T10:00:00.000000Z",
                        "base_us", "PERIOD (LENGTH 1d)", "2024-09-10T00:00:00.000000Z",
                        2,
                        1
                );
                // 3. Both key fields match (6h vs 6h) -> period sampler cache hit (1 allocation).
                // Detects deleting cachedPeriodLength = periodLength or cachedPeriodLengthUnit = periodLengthUnit.
                assertTwoViewPeriodSamplerCount(
                        "base_us", "PERIOD (LENGTH 6h)", "2024-09-10T06:00:00.000000Z",
                        "base_us", "PERIOD (LENGTH 6h)", "2024-09-10T06:00:00.000000Z",
                        1,
                        1
                );
                // 4. Period key matches (6h vs 6h) across TIMESTAMP vs TIMESTAMP_NS base tables ->
                // period sampler cache hit (micros grid is driver-independent), bucket sampler invalidates (2).
                assertTwoViewPeriodSamplerCount(
                        "base_us", "PERIOD (LENGTH 6h)", "2024-09-10T06:00:00.000000Z",
                        "base_ns", "PERIOD (LENGTH 6h)", "2024-09-10T06:00:00.000000Z",
                        1,
                        2
                );
                // 5. Period key matches (6h vs 6h) across differing TIME ZONE and DELAY ->
                // period sampler cache hit with distinct exact cutoffs (UTC 06:00 vs Berlin+4h delay 04:00).
                assertTwoViewPeriodSamplerCount(
                        "base_us", "PERIOD (LENGTH 6h)", "2024-09-10T06:00:00.000000Z",
                        "base_us", "PERIOD (LENGTH 6h TIME ZONE 'Europe/Berlin' DELAY 4h)", "2024-09-10T04:00:00.000000Z",
                        1,
                        1
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPeriodSamplerNotAllocatedForNonLimitOrWallClockViews() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T08:00:00.000000Z"));
            try {
                execute("CREATE TABLE base_us (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_us VALUES ('a', 1.0, '2024-09-10T11:30:00.000000Z')");
                drainWalQueue();
                execute("CREATE MATERIALIZED VIEW view_p6h REFRESH MANUAL DEFERRED PERIOD (LENGTH 6h) AS (SELECT sym, last(price) AS price, ts FROM base_us SAMPLE BY 1h) PARTITION BY DAY");
                execute("CREATE MATERIALIZED VIEW view_p1d REFRESH MANUAL DEFERRED PERIOD (LENGTH 1d) AS (SELECT sym, last(price) AS price, ts FROM base_us SAMPLE BY 1h) PARTITION BY DAY");
                drainWalAndMatViewQueues();

                setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z"));

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final AtomicInteger periodSamplerCreations = new AtomicInteger();
                final AtomicInteger bucketSamplerCreations = new AtomicInteger();
                final PoolListener previousListener = engine.getPoolListener();

                // Part A: PERIOD views without REFRESH LIMIT must skip period sampler, bucket sampler, and reader borrows.
                engine.setPoolListener(borrows);
                MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(periodSamplerCreations::incrementAndGet);
                MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(bucketSamplerCreations::incrementAndGet);
                try {
                    assertQuery("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name")
                            .noLeakCheck()
                            .returns("""
                                    view_name\tbackfill_max_ts
                                    view_p1d\t
                                    view_p6h\t
                                    """);
                    Assert.assertEquals(0, periodSamplerCreations.get());
                    Assert.assertEquals(0, bucketSamplerCreations.get());
                    Assert.assertEquals(0, borrows.totalBorrows());
                } finally {
                    MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(null);
                    MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(null);
                    engine.setPoolListener(previousListener);
                }
                assertUncachedValidatorOracle("view_p6h", Numbers.LONG_NULL);
                assertUncachedValidatorOracle("view_p1d", Numbers.LONG_NULL);

                // Part B: PERIOD views with REFRESH LIMIT and wall-clock escape hatch enabled must also skip all allocations.
                execute("ALTER MATERIALIZED VIEW view_p6h SET REFRESH LIMIT 1 HOUR");
                execute("ALTER MATERIALIZED VIEW view_p1d SET REFRESH LIMIT 1 HOUR");
                drainWalAndMatViewQueues();

                setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
                try {
                    borrows.reset();
                    periodSamplerCreations.set(0);
                    bucketSamplerCreations.set(0);
                    engine.setPoolListener(borrows);
                    MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(periodSamplerCreations::incrementAndGet);
                    MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(bucketSamplerCreations::incrementAndGet);
                    try {
                        assertQuery("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name")
                                .noLeakCheck()
                                .returns("""
                                        view_name\tbackfill_max_ts
                                        view_p1d\t
                                        view_p6h\t
                                        """);
                        Assert.assertEquals(0, periodSamplerCreations.get());
                        Assert.assertEquals(0, bucketSamplerCreations.get());
                        Assert.assertEquals(0, borrows.totalBorrows());
                    } finally {
                        MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(null);
                        MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(null);
                        engine.setPoolListener(previousListener);
                    }
                    assertUncachedValidatorOracle("view_p6h", Numbers.LONG_NULL);
                    assertUncachedValidatorOracle("view_p1d", Numbers.LONG_NULL);
                } finally {
                    setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "false");
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testReaderPoolExhaustionFallsBackOncePerPassAndRecovers() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T14:30:00.000000Z"));
            try {
                execute("CREATE TABLE base_full (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE base_ok (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_full VALUES ('a', 1.0, '2024-09-10T10:00:00.000000Z')");
                execute("INSERT INTO base_ok VALUES ('a', 2.0, '2024-09-10T12:00:00.000000Z')");
                drainWalQueue();

                int perBase = 0;
                while (perBase < 3 || countBaseSwitches() <= 1) {
                    execute("CREATE MATERIALIZED VIEW v_full_" + perBase + " REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_full SAMPLE BY 1h) PARTITION BY DAY");
                    execute("ALTER MATERIALIZED VIEW v_full_" + perBase + " SET REFRESH LIMIT 1 HOUR");
                    execute("CREATE MATERIALIZED VIEW v_ok_" + perBase + " REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_ok SAMPLE BY 1h) PARTITION BY DAY");
                    execute("ALTER MATERIALIZED VIEW v_ok_" + perBase + " SET REFRESH LIMIT 1 HOUR");
                    perBase++;
                }
                drainWalAndMatViewQueues();

                Assert.assertTrue("expected interleaved base tables in DependentViewGraph", countBaseSwitches() > 1);
                final int totalViews = perBase * 2;

                final TableToken fullBaseToken = engine.verifyTableName("base_full");
                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final PoolListener previousListener = engine.getPoolListener();

                // Exhaust the 2-reader pool on base_full.
                try (
                        TableReader ignored1 = engine.getReader(fullBaseToken);
                        TableReader ignored2 = engine.getReader(fullBaseToken)
                ) {
                    engine.setPoolListener(borrows);
                    try {
                        final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name");
                        Assert.assertEquals(totalViews, rows.size());
                        // base_full falls back to wall clock: 14:30 - 1h = 13:30 -> 13:00.
                        final long expectedFallback = parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z");
                        // base_ok succeeds: 12:00 - 1h = 11:00.
                        final long expectedOk = parseFloorPartialTimestamp("2024-09-10T11:00:00.000000Z");
                        for (int i = 0; i < perBase; i++) {
                            Assert.assertEquals(expectedFallback, rows.get("v_full_" + i).longValue());
                            Assert.assertEquals(expectedOk, rows.get("v_ok_" + i).longValue());
                        }
                        // Long.MIN_VALUE cached on first failure prevents repeated EV_FULL across interleaved views.
                        Assert.assertEquals(1, borrows.fullEventsFor("base_full"));
                        Assert.assertEquals(0, borrows.borrowsFor("base_full"));
                        Assert.assertEquals(1, borrows.borrowsFor("base_ok"));
                    } finally {
                        engine.setPoolListener(previousListener);
                    }
                }

                // After releasing the readers, the next pass recovers and reads base_full's real max(ts).
                borrows.reset();
                engine.setPoolListener(borrows);
                try {
                    final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name");
                    Assert.assertEquals(totalViews, rows.size());
                    final long expectedRecovered = parseFloorPartialTimestamp("2024-09-10T09:00:00.000000Z");
                    final long expectedOk = parseFloorPartialTimestamp("2024-09-10T11:00:00.000000Z");
                    for (int i = 0; i < perBase; i++) {
                        Assert.assertEquals(expectedRecovered, rows.get("v_full_" + i).longValue());
                        Assert.assertEquals(expectedOk, rows.get("v_ok_" + i).longValue());
                    }
                    Assert.assertEquals(0, borrows.fullEventsFor("base_full"));
                    Assert.assertEquals(1, borrows.borrowsFor("base_full"));
                    Assert.assertEquals(1, borrows.borrowsFor("base_ok"));
                } finally {
                    engine.setPoolListener(previousListener);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testSamplerInvalidationAcrossAllKeyDimensions() throws Exception {
        assertMemoryLeak(() -> {
            // Base max(ts) = 2024-09-10T14:45, now = 2024-09-10T15:00, REFRESH LIMIT 1 HOUR ->
            // boundary = 2024-09-10T13:45:00.000000Z. Each distinct grid snaps 13:45 to its own floor.
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T15:00:00.000000Z"));
            try {
                execute("CREATE TABLE base_us (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE base_ns (sym SYMBOL, price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_us VALUES ('a', 1.0, '2024-09-10T14:45:00.000000Z')");
                execute("INSERT INTO base_ns VALUES ('a', 1.0, '2024-09-10T14:45:00.000000Z')");
                drainWalQueue();

                final String[][] viewSpecs = {
                        // {viewName, baseTable, sampleClause, expectedBackfillMaxTs}
                        {"v_1h_utc_a", "base_us", "SAMPLE BY 1h", "2024-09-10T13:00:00.000000Z"},
                        {"v_1h_utc_b", "base_us", "SAMPLE BY 1h", "2024-09-10T13:00:00.000000Z"},
                        {"v_1h_ns", "base_ns", "SAMPLE BY 1h", "2024-09-10T13:00:00.000000Z"},
                        {"v_2h_utc", "base_us", "SAMPLE BY 2h", "2024-09-10T12:00:00.000000Z"},
                        {"v_30m_utc", "base_us", "SAMPLE BY 30m", "2024-09-10T13:30:00.000000Z"},
                        {"v_1d_utc", "base_us", "SAMPLE BY 1d", "2024-09-10T00:00:00.000000Z"},
                        {"v_1d_plus02", "base_us", "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE '+02:00'", "2024-09-09T22:00:00.000000Z"},
                        {"v_1d_ny", "base_us", "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York'", "2024-09-10T04:00:00.000000Z"},
                        {"v_1d_berlin", "base_us", "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'", "2024-09-09T22:00:00.000000Z"},
                        {"v_1h_off15", "base_us", "SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:15'", "2024-09-10T13:15:00.000000Z"},
                        {"v_1h_off30", "base_us", "SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:30'", "2024-09-10T13:30:00.000000Z"},
                };
                for (String[] spec : viewSpecs) {
                    execute("CREATE MATERIALIZED VIEW " + spec[0] + " REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM " + spec[1] + " " + spec[2] + ") PARTITION BY DAY");
                    execute("ALTER MATERIALIZED VIEW " + spec[0] + " SET REFRESH LIMIT 1 HOUR");
                }
                // Add an interleaved non-limit view as well.
                execute("CREATE MATERIALIZED VIEW v_nolimit REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_us SAMPLE BY 15m) PARTITION BY DAY");
                drainWalAndMatViewQueues();

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(borrows);
                try {
                    final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name");
                    Assert.assertEquals(viewSpecs.length + 1, rows.size());
                    for (String[] spec : viewSpecs) {
                        Assert.assertEquals(
                                "mismatch for " + spec[0],
                                parseFloorPartialTimestamp(spec[3]),
                                rows.get(spec[0]).longValue()
                        );
                    }
                    Assert.assertEquals(Numbers.LONG_NULL, rows.get("v_nolimit").longValue());
                    Assert.assertEquals(1, borrows.borrowsFor("base_us"));
                    Assert.assertEquals(1, borrows.borrowsFor("base_ns"));
                    Assert.assertEquals(2, borrows.totalBorrows());
                } finally {
                    engine.setPoolListener(previousListener);
                }

                // Cross-check every view against a single-view query (independent oracle with empty cache).
                for (String[] spec : viewSpecs) {
                    assertSingleViewOracle(spec[0], parseFloorPartialTimestamp(spec[3]));
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testSamplerKeyFieldsEachInvalidateIndividually() throws Exception {
        // Isolates every field in the 5-part cachedSampler key so each short-circuit branch
        // (driver, interval, unit, tzRules, fixedOffset, and full hit) is deterministically covered.
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T15:00:00.000000Z"));
            try {
                execute("CREATE TABLE base_us (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE base_ns (sym SYMBOL, price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_us VALUES ('a', 1.0, '2024-09-10T14:45:00.000000Z')");
                execute("INSERT INTO base_ns VALUES ('a', 1.0, '2024-09-10T14:45:00.000000Z')");
                drainWalQueue();

                // 1. Driver differs (MICROS vs NANOS), all other key fields match (1h, UTC, offset 0).
                assertTwoViewSamplerCount(
                        "base_us", "SAMPLE BY 1h", "2024-09-10T13:00:00.000000Z",
                        "base_ns", "SAMPLE BY 1h", "2024-09-10T13:00:00.000000Z",
                        2
                );
                // 2. Sampling interval differs (1h vs 2h), all other key fields match.
                assertTwoViewSamplerCount(
                        "base_us", "SAMPLE BY 1h", "2024-09-10T13:00:00.000000Z",
                        "base_us", "SAMPLE BY 2h", "2024-09-10T12:00:00.000000Z",
                        2
                );
                // 3. Sampling unit differs (1h vs 1d), driver and interval (1) match.
                assertTwoViewSamplerCount(
                        "base_us", "SAMPLE BY 1h", "2024-09-10T13:00:00.000000Z",
                        "base_us", "SAMPLE BY 1d", "2024-09-10T00:00:00.000000Z",
                        2
                );
                // 4. Timezone rules differ (UTC vs America/New_York), driver/interval/unit match.
                assertTwoViewSamplerCount(
                        "base_us", "SAMPLE BY 1d", "2024-09-10T00:00:00.000000Z",
                        "base_us", "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York'", "2024-09-10T04:00:00.000000Z",
                        2
                );
                // 4b. Two distinct non-null named timezones (America/New_York vs Europe/Berlin).
                assertTwoViewSamplerCount(
                        "base_us", "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York'", "2024-09-10T04:00:00.000000Z",
                        "base_us", "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'", "2024-09-09T22:00:00.000000Z",
                        2
                );
                // 5. Fixed offset differs (00:15 vs 00:30), driver/interval/unit/tzRules match.
                assertTwoViewSamplerCount(
                        "base_us", "SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:15'", "2024-09-10T13:15:00.000000Z",
                        "base_us", "SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:30'", "2024-09-10T13:30:00.000000Z",
                        2
                );
                // 6. All 5 key fields match -> sampler cache hit (only 1 allocation).
                assertTwoViewSamplerCount(
                        "base_us", "SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:15'", "2024-09-10T13:15:00.000000Z",
                        "base_us", "SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:15'", "2024-09-10T13:15:00.000000Z",
                        1
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testSamplerCacheHitWithNonNullNamedTimeZoneRules() throws Exception {
        // Protects storing cachedSamplerTzRules when non-null: two views sharing a named
        // timezone ('America/New_York', UTC-4 in September) reuse the cached sampler.
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T15:00:00.000000Z"));
            try {
                execute("CREATE TABLE base_us (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_us VALUES ('a', 1.0, '2024-09-10T14:45:00.000000Z')");
                drainWalQueue();

                // Anchor min(14:45, 15:00) = 14:45 -> -1h = 13:45 UTC = 09:45 EDT ->
                // 1d floor in America/New_York = 2024-09-10T00:00 EDT = 2024-09-10T04:00:00.000000Z.
                assertTwoViewSamplerCount(
                        "base_us", "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York'", "2024-09-10T04:00:00.000000Z",
                        "base_us", "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York'", "2024-09-10T04:00:00.000000Z",
                        1
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testScaleExceedsInitialMapCapacity() throws Exception {
        // 20 distinct base tables x 2 views = 40 views -> exceeds ObjIntHashMap initial capacity (16)
        // and LongList initial capacity (32), exercising rehash() and list growth.
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-20T00:00:00.000000Z"));
            try {
                final int baseCount = 20;
                final long baseStartUs = parseFloorPartialTimestamp("2024-09-10T00:00:00.000000Z");
                final long hourUs = 3_600_000_000L;
                final StringSink tsSink = new StringSink();

                for (int b = 0; b < baseCount; b++) {
                    final String base = "base_s_" + b;
                    execute("CREATE TABLE " + base + " (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    tsSink.clear();
                    MicrosFormatUtils.appendDateTimeUSec(tsSink, baseStartUs + (b + 1) * hourUs);
                    execute("INSERT INTO " + base + " VALUES ('a', 1.0, '" + tsSink + "')");
                }
                drainWalQueue();

                for (int b = 0; b < baseCount; b++) {
                    final String base = "base_s_" + b;
                    for (int v = 0; v < 2; v++) {
                        final String view = "view_s_" + b + "_" + v;
                        execute("CREATE MATERIALIZED VIEW " + view + " REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM " + base + " SAMPLE BY 1h) PARTITION BY DAY");
                        execute("ALTER MATERIALIZED VIEW " + view + " SET REFRESH LIMIT 1 HOUR");
                    }
                }
                drainWalAndMatViewQueues();

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(borrows);
                try {
                    final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views()");
                    Assert.assertEquals(baseCount * 2, rows.size());
                    for (int b = 0; b < baseCount; b++) {
                        final long expected = baseStartUs + b * hourUs;
                        Assert.assertEquals(expected, rows.get("view_s_" + b + "_0").longValue());
                        Assert.assertEquals(expected, rows.get("view_s_" + b + "_1").longValue());
                        Assert.assertEquals("borrows for base_s_" + b, 1, borrows.borrowsFor("base_s_" + b));
                    }
                    Assert.assertEquals(baseCount, borrows.totalBorrows());
                } finally {
                    engine.setPoolListener(previousListener);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testWallClockEnabledDoesNotAllocateSamplersOrBorrowReaders() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z"));
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            try {
                execute("CREATE TABLE base_a (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE base_b (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base_a VALUES ('a', 1.0, '2024-09-10T12:00:00.000000Z')");
                execute("INSERT INTO base_b VALUES ('a', 2.0, '2024-09-10T12:00:00.000000Z')");
                drainWalQueue();
                execute("CREATE MATERIALIZED VIEW view_a REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_a SAMPLE BY 1h) PARTITION BY DAY");
                execute("CREATE MATERIALIZED VIEW view_b REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_b SAMPLE BY 2h) PARTITION BY DAY");
                execute("CREATE MATERIALIZED VIEW view_c REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_a SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin') PARTITION BY DAY");
                execute("ALTER MATERIALIZED VIEW view_a SET REFRESH LIMIT 1 HOUR");
                execute("ALTER MATERIALIZED VIEW view_b SET REFRESH LIMIT 1 HOUR");
                execute("ALTER MATERIALIZED VIEW view_c SET REFRESH LIMIT 1 MONTH");
                drainWalAndMatViewQueues();

                final ReaderBorrowCounter borrows = new ReaderBorrowCounter();
                final AtomicInteger samplerCreations = new AtomicInteger();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener(borrows);
                MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(samplerCreations::incrementAndGet);
                try {
                    assertQuery("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name")
                            .noLeakCheck()
                            .returns("""
                                    view_name\tbackfill_max_ts
                                    view_a\t
                                    view_b\t
                                    view_c\t
                                    """);
                    Assert.assertEquals(0, samplerCreations.get());
                    Assert.assertEquals(0, borrows.totalBorrows());
                } finally {
                    MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(null);
                    engine.setPoolListener(previousListener);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "false");
                setCurrentMicros(-1);
            }
        });
    }

    private void assertSingleViewOracle(String viewName, long expectedBackfillMaxTs) throws Exception {
        final Map<String, Long> rows = scanBackfillMaxTs(
                "SELECT view_name, backfill_max_ts FROM materialized_views() WHERE view_name = '" + viewName + "'"
        );
        Assert.assertEquals(1, rows.size());
        Assert.assertEquals("oracle mismatch for " + viewName, expectedBackfillMaxTs, rows.get(viewName).longValue());
    }

    private void assertTwoViewPeriodSamplerCount(
            String base1,
            String period1,
            String expected1,
            String base2,
            String period2,
            String expected2,
            int expectedPeriodSamplerCreations,
            int expectedBucketSamplerCreations
    ) throws Exception {
        setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T08:00:00.000000Z"));
        execute("CREATE MATERIALIZED VIEW pair_p1 REFRESH MANUAL DEFERRED " + period1 + " AS (SELECT sym, last(price) AS price, ts FROM " + base1 + " SAMPLE BY 1h) PARTITION BY DAY");
        execute("CREATE MATERIALIZED VIEW pair_p2 REFRESH MANUAL DEFERRED " + period2 + " AS (SELECT sym, last(price) AS price, ts FROM " + base2 + " SAMPLE BY 1h) PARTITION BY DAY");
        execute("ALTER MATERIALIZED VIEW pair_p1 SET REFRESH LIMIT 1 HOUR");
        execute("ALTER MATERIALIZED VIEW pair_p2 SET REFRESH LIMIT 1 HOUR");
        drainWalAndMatViewQueues();

        setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z"));

        final long expectedTs1 = parseFloorPartialTimestamp(expected1);
        final long expectedTs2 = parseFloorPartialTimestamp(expected2);
        final AtomicInteger periodSamplerCreations = new AtomicInteger();
        final AtomicInteger bucketSamplerCreations = new AtomicInteger();
        MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(periodSamplerCreations::incrementAndGet);
        MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(bucketSamplerCreations::incrementAndGet);
        try {
            final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views()");
            Assert.assertEquals(2, rows.size());
            Assert.assertEquals(expectedTs1, rows.get("pair_p1").longValue());
            Assert.assertEquals(expectedTs2, rows.get("pair_p2").longValue());
            Assert.assertEquals(expectedPeriodSamplerCreations, periodSamplerCreations.get());
            Assert.assertEquals(expectedBucketSamplerCreations, bucketSamplerCreations.get());

            assertUncachedValidatorOracle("pair_p1", expectedTs1);
            assertUncachedValidatorOracle("pair_p2", expectedTs2);
        } finally {
            MatViewsFunctionFactory.setOnPeriodSamplerCreatedForTesting(null);
            MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(null);
            execute("DROP MATERIALIZED VIEW pair_p1");
            execute("DROP MATERIALIZED VIEW pair_p2");
            drainWalQueue();
        }
    }

    private void assertTwoViewSamplerCount(
            String base1,
            String sample1,
            String expected1,
            String base2,
            String sample2,
            String expected2,
            int expectedSamplerCreations
    ) throws Exception {
        execute("CREATE MATERIALIZED VIEW pair_v1 REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM " + base1 + " " + sample1 + ") PARTITION BY DAY");
        execute("CREATE MATERIALIZED VIEW pair_v2 REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM " + base2 + " " + sample2 + ") PARTITION BY DAY");
        execute("ALTER MATERIALIZED VIEW pair_v1 SET REFRESH LIMIT 1 HOUR");
        execute("ALTER MATERIALIZED VIEW pair_v2 SET REFRESH LIMIT 1 HOUR");
        drainWalAndMatViewQueues();

        final AtomicInteger samplerCreations = new AtomicInteger();
        MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(samplerCreations::incrementAndGet);
        try {
            final Map<String, Long> rows = scanBackfillMaxTs("SELECT view_name, backfill_max_ts FROM materialized_views()");
            Assert.assertEquals(2, rows.size());
            Assert.assertEquals(parseFloorPartialTimestamp(expected1), rows.get("pair_v1").longValue());
            Assert.assertEquals(parseFloorPartialTimestamp(expected2), rows.get("pair_v2").longValue());
            Assert.assertEquals(expectedSamplerCreations, samplerCreations.get());
        } finally {
            MatViewsFunctionFactory.setOnBucketSamplerCreatedForTesting(null);
            execute("DROP MATERIALIZED VIEW pair_v1");
            execute("DROP MATERIALIZED VIEW pair_v2");
            drainWalQueue();
        }
    }

    private void assertUncachedValidatorOracle(String viewName, long expectedBackfillMaxTs) {
        final TableToken viewToken = engine.verifyTableName(viewName);
        final MatViewDefinition def = engine.getDependentViewGraph().getViewDefinition(viewToken);
        Assert.assertNotNull("missing definition for " + viewName, def);
        final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
        final long floor = MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state);
        final long actual = floor == Numbers.LONG_NULL
                ? Numbers.LONG_NULL
                : def.getBaseTableTimestampDriver().toMicros(floor);
        Assert.assertEquals("uncached validator oracle mismatch for " + viewName, expectedBackfillMaxTs, actual);
    }

    private int countBaseSwitches() {
        final ObjList<TableToken> tokens = new ObjList<>();
        engine.getDependentViewGraph().getViews(tokens);
        String prevBase = null;
        int switches = 0;
        for (int i = 0, n = tokens.size(); i < n; i++) {
            final MatViewDefinition def = engine.getDependentViewGraph().getViewDefinition(tokens.getQuick(i));
            if (def != null) {
                final String base = def.getBaseTableName();
                if (prevBase != null && !prevBase.equals(base)) {
                    switches++;
                }
                prevBase = base;
            }
        }
        return switches;
    }

    private Map<String, Long> scanBackfillMaxTs(String sql) throws Exception {
        final Map<String, Long> result = new HashMap<>();
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                result.put(Chars.toString(record.getStrA(0)), record.getTimestamp(1));
            }
        }
        return result;
    }

    private static final class ReaderBorrowCounter implements PoolListener {
        private final ObjIntHashMap<String> borrowsByTable = new ObjIntHashMap<>();
        private final ObjIntHashMap<String> fullByTable = new ObjIntHashMap<>();
        private int totalBorrows;

        @Override
        public synchronized void onEvent(byte factoryType, long thread, TableToken tableToken, short event, short segment, short position) {
            if (factoryType != PoolListener.SRC_READER || tableToken == null) {
                return;
            }
            if (event == PoolListener.EV_CREATE || event == PoolListener.EV_GET) {
                final String name = tableToken.getTableName();
                final int idx = borrowsByTable.keyIndex(name);
                if (idx < 0) {
                    borrowsByTable.putAt(idx, name, borrowsByTable.valueAt(idx) + 1);
                } else {
                    borrowsByTable.putAt(idx, name, 1);
                }
                totalBorrows++;
            } else if (event == PoolListener.EV_FULL) {
                final String name = tableToken.getTableName();
                final int idx = fullByTable.keyIndex(name);
                if (idx < 0) {
                    fullByTable.putAt(idx, name, fullByTable.valueAt(idx) + 1);
                } else {
                    fullByTable.putAt(idx, name, 1);
                }
            }
        }

        private synchronized int borrowsFor(String tableName) {
            final int val = borrowsByTable.get(tableName);
            return val < 0 ? 0 : val;
        }

        private synchronized int fullEventsFor(String tableName) {
            final int val = fullByTable.get(tableName);
            return val < 0 ? 0 : val;
        }

        private synchronized void reset() {
            borrowsByTable.clear();
            fullByTable.clear();
            totalBorrows = 0;
        }

        private synchronized int totalBorrows() {
            return totalBorrows;
        }
    }
}
