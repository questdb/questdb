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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.wal.WalPreCommitValidator;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import static io.questdb.test.tools.TestUtils.assertContains;

/**
 * Direct unit coverage for {@link MatViewBackfillValidator} passthrough
 * branches and bucket-whole enforcement. The MatViewTest suite exercises the
 * validator end-to-end through SQL; this class targets the passthrough paths
 * (non-DATA txn type, REPLACE_RANGE dedup mode, empty txn, sampler setup)
 * which are coverage-dead through SQL, the refusal of user commits into a view
 * without a frozen zone (no REFRESH LIMIT, or the wall-clock escape hatch on),
 * and the write handles that outlive ALTER ... SET REFRESH LIMIT 0.
 */
public class MatViewBackfillValidatorTest extends AbstractCairoTest {
    // the backfill gate's refusal, which the commit-time check repeats for a view without a frozen zone
    private static final String GATE_MESSAGE = "cannot modify materialized view [view=price_1h]";
    // the failed remap of a WAL page of Files.PAGE_SIZE that RollbackFaultFacade injects, as the WAL writer reports it
    private static final String MMAP_FAULT_REGEX = "io\\.questdb\\.cairo\\.CairoException: \\[-?\\d+] could not mmap column \\[fd=\\d+, size="
            + Files.PAGE_SIZE + ']';
    // the refusal of a view without a frozen zone that gains one once its WAL applies a SET REFRESH LIMIT
    private static final String PENDING_LIMIT_MESSAGE = "cannot modify materialized view until its REFRESH LIMIT applies [view=price_1h]";

    @Test
    public void testValidateAcceptsBucketBelowBoundary() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base_price VALUES('a', 9.0, '2024-09-10T12:00')");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();

            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");

            final MatViewBackfillValidator validator = newValidator();
            // Boundary: anchor=min(12:00,12:30)=12:00; LIMIT=1h => raw=11:00,
            // snapped to 1h bucket floor = 11:00. Row at 09:00 sits in bucket
            // [09:00, 10:00); bucket end = 10:00 <= 11:00 => accepted.
            validator.validate(
                    WalTxnType.DATA,
                    WalUtils.WAL_DEDUP_MODE_DEFAULT,
                    parseFloorPartialTimestamp("2024-09-10T09:00:00.000000Z"),
                    parseFloorPartialTimestamp("2024-09-10T09:00:00.000000Z")
            );
        });
    }

    @Test
    public void testValidatePassthroughOnEmptyTxn() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();

            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            final MatViewBackfillValidator validator = newValidator();

            // Empty txn sentinels: txnMaxTs < 0 short-circuits before any
            // state lookup. No exception expected.
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, Long.MAX_VALUE, -1);
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, Long.MAX_VALUE, Long.MIN_VALUE);
        });
    }

    @Test
    public void testPrecheckRecordsNothingAndAppliesRunningFloor() throws Exception {
        // An ingestion protocol's pre-check runs the commit's check without recording: a request refused after it
        // leaves no accepted-backfill frontier behind. The commit records. Both cap at the running refresh floor, and a
        // refusal at it records nothing either.
        assertMemoryLeak(() -> {
            createRefreshedView();
            // own floor: min(12:00, 12:30) - 1h = 11:00
            setRefreshLimit("1 HOUR");
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("price_1h"))) {
                appendViewRow(walWriter, 2.0, "2024-09-10T09:00");
                walWriter.validateUncommittedUserRows();
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());
                walWriter.commit();
                // bucket end 10:00 + 1h
                Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T11:00"), state.getAcceptedBackfillFrontier());

                Assert.assertTrue(state.tryLock());
                try {
                    state.setRunningRefreshFrozenBoundaryFloor(parseFloorPartialTimestamp("2024-09-10T09:00"));
                    // bucket [09:00, 10:00) ends past the running floor
                    appendViewRow(walWriter, 3.0, "2024-09-10T09:30");
                    final String runningFloorRefusal = managedZoneMessage("2024-09-10T09:30:00", "2024-09-10T09:00:00", "2024-09-10T10:00:00", "2024-09-10T09:00:00");
                    try {
                        walWriter.validateUncommittedUserRows();
                        Assert.fail("expected the pre-check to refuse the row past the running floor");
                    } catch (CairoException e) {
                        TestUtils.assertEquals(runningFloorRefusal, e.getFlyweightMessage());
                        // the running floor goes with the refresh's unlock: a later write of the row can pass
                        Assert.assertTrue(e.isManagedZoneRefusal());
                        Assert.assertFalse(e.isSchemaMismatch());
                    }
                    Assert.assertFalse(walWriter.isDistressed());
                    Assert.assertEquals(1, walWriter.getUncommittedRowCount());
                    try {
                        walWriter.commit();
                        Assert.fail("expected the commit to refuse the row past the running floor");
                    } catch (CairoException e) {
                        TestUtils.assertEquals(runningFloorRefusal, e.getFlyweightMessage());
                    }
                    Assert.assertEquals(0, walWriter.getUncommittedRowCount());
                    Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T11:00"), state.getAcceptedBackfillFrontier());
                    // bucket [08:00, 09:00) ends at the running floor
                    appendViewRow(walWriter, 4.0, "2024-09-10T08:30");
                    walWriter.validateUncommittedUserRows();
                    walWriter.commit();
                    Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T11:00"), state.getAcceptedBackfillFrontier());
                } finally {
                    state.unlock();
                }
            }
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t4.0\t2024-09-10T08:30:00.000000Z
                    a\t2.0\t2024-09-10T09:00:00.000000Z
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testManagedZoneRefusalIsTransientAndNoFrozenZoneRefusalIsPermanent() throws Exception {
        // A row past the frozen zone is refused only until the boundary moves past its bucket. Base rows, the clock and
        // refreshes move it without any user action, so the same rows can pass a later write: the refusal carries the
        // managed-zone marker, which the protocols answer as one the client retries. A view without REFRESH LIMIT, or
        // with the wall-clock escape hatch on, gains no frozen zone without a DDL or a config change: that refusal
        // repeats at every write and carries the schema-mismatch marker. Neither is critical.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            final MatViewBackfillValidator validator = newValidator();
            // the anchor min(12:00, 12:30) less 1 hour puts the boundary floor at 11:00
            assertRejectedInManagedZone(validator, "2024-09-10T11:30:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T11:00:00");

            // a base row at 13:10 and the clock at 13:30 move the anchor to 13:10 and the boundary floor to 12:00, the
            // end of the row's bucket, and the refresh commits that floor
            execute("INSERT INTO base_price VALUES ('a', 10.0, '2024-09-10T13:10')");
            drainWalQueue();
            currentMicros = parseFloorPartialTimestamp("2024-09-10T13:30");
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            final long managedTs = parseFloorPartialTimestamp("2024-09-10T11:30");
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, managedTs, managedTs);

            setRefreshLimit("0 HOUR");
            assertRejectedByGate(validator, managedTs, managedTs);
            setRefreshLimit("1 HOUR");
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, managedTs, managedTs);
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            assertRejectedByGate(validator, managedTs, managedTs);
        });
    }

    @Test
    public void testNoFrozenZoneRefusalIsTransientWhileRefreshLimitPending() throws Exception {
        // A write handle that outlives SET REFRESH LIMIT 0, or one past the gate before the view's first refresh, meets
        // the commit-time check, which refuses its rows for want of a frozen zone. While a SET REFRESH LIMIT to a
        // non-zero limit waits in the view's WAL, the WAL apply gives the view one without user action, so the refusal
        // says so and carries the managed-zone marker, at the check and at the pre-check alike; without one on its way it
        // carries the schema-mismatch marker. A limit in months counts as one in hours, and the wall-clock escape hatch
        // keeps the view without a frozen zone whatever its WAL holds.
        assertMemoryLeak(() -> {
            createBaseAndView();
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            final MatViewBackfillValidator validator = newValidator();
            final long frozenTs = parseFloorPartialTimestamp("2024-09-10T08:00");
            assertRejectedByGate(validator, frozenTs, frozenTs);

            // the view has not refreshed yet
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            assertRejectedWhileLimitPending(validator, frozenTs);
            drainWalAndMatViewQueues();
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
            validator.precheck(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, frozenTs, frozenTs);
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, frozenTs, frozenTs);

            setRefreshLimit("0 HOUR");
            assertRejectedByGate(validator, frozenTs, frozenTs);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 MONTHS");
            assertRejectedWhileLimitPending(validator, frozenTs);
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            assertRejectedByGate(validator, frozenTs, frozenTs);
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "false");
            assertRejectedWhileLimitPending(validator, frozenTs);
            drainWalAndMatViewQueues();
            Assert.assertEquals(-2, engine.getMatViewStateStore().getViewState(viewToken).getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
        });
    }

    @Test
    public void testStaleInsertRetriableWhileRefreshLimitPending() throws Exception {
        // A compiled INSERT, as pg-wire keeps one prepared, passed the backfill gate when it compiled. Executed while a
        // SET REFRESH LIMIT waits in the view's WAL after the limit was removed, its commit is refused with the
        // refusal a later execution can pass, each time, and lands no row; once the limit applies, the same INSERT
        // lands. A fresh compile meets the SQL gate, which reads the applied definition, at the view's name.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try (InsertOperation insert = compileInsert(compiler)) {
                    executeInsert(insert, 1.0, "2024-09-10T09:00");
                    drainWalAndMatViewQueues();
                    setRefreshLimit("0 HOUR");
                    execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                    assertExceptionNoLeakCheck(
                            "INSERT INTO price_1h VALUES ('a', 2.0, '2024-09-10T08:00')",
                            12,
                            GATE_MESSAGE,
                            sqlExecutionContext
                    );
                    final long viewSeqTxn = viewSeqTxn();
                    for (int i = 0; i < 2; i++) {
                        try {
                            executeInsert(insert, 2.0, "2024-09-10T08:00");
                            Assert.fail("expected the commit to be refused while the limit waits in the view's WAL");
                        } catch (CairoException e) {
                            TestUtils.assertEquals(PENDING_LIMIT_MESSAGE, e.getFlyweightMessage());
                            Assert.assertTrue(e.isManagedZoneRefusal());
                            Assert.assertFalse(e.isSchemaMismatch());
                        }
                    }
                    Assert.assertEquals(viewSeqTxn, viewSeqTxn());
                    drainWalAndMatViewQueues();
                    executeInsert(insert, 2.0, "2024-09-10T08:00");
                }
            }
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t2.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRejectionFollowsAppliedRefreshLimit() throws Exception {
        // A commit is checked under the view definition that the view's WAL has applied. While SET REFRESH LIMIT 0
        // waits for its apply, the old limit holds for a compiled INSERT as it does for the backfill gate; once it
        // applies, the compiled INSERT is refused.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try (InsertOperation insert = compileInsert(compiler)) {
                    execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOUR");
                    // sequenced, not applied: the gate and the commit-time check still read the limit of 1 hour
                    Assert.assertTrue(engine.isBackfillableMatView(viewToken));
                    executeInsert(insert, 2.0, "2024-09-10T08:00");
                    final CompiledQuery freshInsert = compiler.compile("INSERT INTO price_1h VALUES ('a', 3.0, '2024-09-10T07:30')", sqlExecutionContext);
                    Assert.assertEquals(CompiledQuery.INSERT, freshInsert.getType());
                    freshInsert.popInsertOperation().close();

                    // the apply runs the ALTER, then the backfill sequenced after it
                    drainWalQueue();
                    Assert.assertFalse(engine.isBackfillableMatView(viewToken));
                    assertInsertRejectedByGate(insert, 4.0, "2024-09-10T07:00");
                }
            }
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t2.0\t2024-09-10T08:00:00.000000Z
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testStaleInsertAsSelectRejectedAfterRefreshLimitRemoved() throws Exception {
        // An INSERT AS SELECT keeps its compiled plan the way an INSERT does, and its commit meets the same check:
        // once SET REFRESH LIMIT 0 has applied, it lands no row.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            execute("CREATE TABLE src (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO src VALUES ('a', 1.0, '2024-09-10T09:00')");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT INTO price_1h SELECT sym, price, ts FROM src", sqlExecutionContext);
                Assert.assertEquals(CompiledQuery.INSERT_AS_SELECT, cq.getType());
                try (InsertOperation insert = cq.popInsertOperation()) {
                    insert.execute(sqlExecutionContext);
                    drainWalAndMatViewQueues();

                    setRefreshLimit("0 HOUR");
                    execute("INSERT INTO src VALUES ('a', 2.0, '2024-09-10T08:00')");
                    final long viewSeqTxn = viewSeqTxn();
                    try {
                        insert.execute(sqlExecutionContext);
                        Assert.fail("expected the commit to be refused without REFRESH LIMIT");
                    } catch (CairoException e) {
                        TestUtils.assertEquals(GATE_MESSAGE, e.getFlyweightMessage());
                    }
                    Assert.assertEquals(viewSeqTxn, viewSeqTxn());
                }
            }
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testStaleInsertRejectedAfterRefreshLimitRemoved() throws Exception {
        // A compiled INSERT passes the backfill gate once, when it compiles; pg-wire keeps it prepared and in its
        // insert cache. Executed again after SET REFRESH LIMIT 0 has applied, its commit is refused with the gate's
        // message, and the view keeps its rows through the next refresh. Once the limit is back, the same INSERT
        // backfills the frozen zone again.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try (InsertOperation insert = compileInsert(compiler)) {
                    executeInsert(insert, 1.0, "2024-09-10T09:00");
                    drainWalAndMatViewQueues();

                    setRefreshLimit("0 HOUR");
                    // a fresh compile meets the backfill gate
                    assertExceptionNoLeakCheck(
                            "INSERT INTO price_1h VALUES ('a', 2.0, '2024-09-10T12:00')",
                            12,
                            GATE_MESSAGE,
                            sqlExecutionContext
                    );
                    final long viewSeqTxn = viewSeqTxn();
                    assertInsertRejectedByGate(insert, 77.0, "2024-09-10T12:00");
                    assertInsertRejectedByGate(insert, 2.0, "2024-09-10T08:00");
                    Assert.assertEquals(viewSeqTxn, viewSeqTxn());
                    drainWalAndMatViewQueues();
                    assertViewRows("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T09:00:00.000000Z
                            a\t8.0\t2024-09-10T10:00:00.000000Z
                            a\t9.0\t2024-09-10T12:00:00.000000Z
                            """);

                    execute("INSERT INTO base_price VALUES ('a', 5.0, '2024-09-10T13:05')");
                    drainWalQueue();
                    execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
                    drainWalAndMatViewQueues();
                    assertViewRows("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T09:00:00.000000Z
                            a\t8.0\t2024-09-10T10:00:00.000000Z
                            a\t9.0\t2024-09-10T12:00:00.000000Z
                            a\t5.0\t2024-09-10T13:00:00.000000Z
                            """);
                    // the view holds what its SQL gives on the base, and the backfill accepted under the limit
                    assertSqlCursors(
                            "SELECT sym::STRING sym, price, ts FROM (" +
                                    "SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h " +
                                    "UNION ALL SELECT 'a', 1.0, '2024-09-10T09:00'::TIMESTAMP" +
                                    ") ORDER BY ts",
                            "SELECT sym::STRING sym, price, ts FROM price_1h ORDER BY ts"
                    );
                    assertQuery("SELECT view_status FROM materialized_views()")
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns("view_status\nvalid\n");

                    setRefreshLimit("1 HOUR");
                    executeInsert(insert, 2.0, "2024-09-10T08:00");
                    // the anchor min(13:05, 12:30) = 12:30 less 1 hour is 11:30, which floors to the 11:00 bucket
                    try {
                        executeInsert(insert, 77.0, "2024-09-10T12:00");
                        Assert.fail("expected the bucket-whole rejection");
                    } catch (CairoException e) {
                        TestUtils.assertEquals(
                                managedZoneMessage("2024-09-10T12:00:00", "2024-09-10T12:00:00", "2024-09-10T13:00:00", "2024-09-10T11:00:00"),
                                e.getFlyweightMessage()
                        );
                    }
                }
            }
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t2.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    a\t5.0\t2024-09-10T13:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testSafeBackfillAnchor() {
        // The smallest anchor whose boundary under the limit reaches the bucket end, so the refresh keeps the bucket.
        final TimestampDriver driver = MicrosTimestampDriver.INSTANCE;
        final long bucketEnd = driver.parseFloorLiteral("2024-07-31T00:00:00.000000Z");
        Assert.assertEquals(
                driver.parseFloorLiteral("2024-07-31T05:00:00.000000Z"),
                MatViewBackfillValidator.safeBackfillAnchor(driver, bucketEnd, 5)
        );
        // addMonths(07-31, 2) clamps to 09-30, whose inverse 07-30 falls short of 07-31: one day on, 10-01 maps to 08-01
        Assert.assertEquals(
                driver.parseFloorLiteral("2024-10-01T00:00:00.000000Z"),
                MatViewBackfillValidator.safeBackfillAnchor(driver, bucketEnd, -2)
        );
        // no clamp, no day bump
        Assert.assertEquals(
                driver.parseFloorLiteral("2024-09-15T00:00:00.000000Z"),
                MatViewBackfillValidator.safeBackfillAnchor(driver, driver.parseFloorLiteral("2024-07-15T00:00:00.000000Z"), -2)
        );
        // the anchor overflows: the whole view stays frozen
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(driver, Long.MAX_VALUE - driver.fromHours(1), 2));
        // a year on from 294247-01-05 lies past the largest timestamp, in months as well
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(driver, Long.MAX_VALUE - driver.fromHours(5 * 24), -12));
    }

    @Test
    public void testLargeRefreshLimitDoesNotOverflowOrWrapBoundary() throws Exception {
        final TimestampDriver nanos = NanosTimestampDriver.INSTANCE;
        final TimestampDriver micros = MicrosTimestampDriver.INSTANCE;
        final long nanosAnchor = nanos.parseFloorLiteral("2024-09-10T12:00:00.000000000Z");
        final long microsAnchor = micros.parseFloorLiteral("2024-09-10T12:00:00.000000Z");

        // Hours overflow & 2^64 positive wrap on TIMESTAMP_NS (5_124_096 hours = 213_504 days wraps mod 2^64 to +25m26s)
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosAnchor, 4_000_000));
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosAnchor, 5_124_096));
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosAnchor, Integer.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(nanos, nanosAnchor, 4_000_000));
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(nanos, nanosAnchor, 5_124_096));
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(nanos, nanosAnchor, Integer.MAX_VALUE));

        // Months underflow & 2^64 positive wrap (400 years and 600 years on nanos; 300k and 600k years on micros)
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosAnchor, -400 * 12));
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosAnchor, -600 * 12));
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosAnchor, Integer.MIN_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(nanos, nanosAnchor, -400 * 12));
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(nanos, nanosAnchor, -600 * 12));
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(nanos, nanosAnchor, Integer.MIN_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(micros, microsAnchor, -300_000 * 12));
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(micros, microsAnchor, -600_000 * 12));
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(micros, microsAnchor, -300_000 * 12));
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(micros, microsAnchor, -600_000 * 12));

        // Year clamping band right at the minimum representable year:
        // Nanos.yearNanos(<=1677) and Micros.yearMicros(<=-290308) clamp to Long.MIN_VALUE before addMonths()
        // adds month/day offsets. Every year in the clamping band must saturate monotonically to Long.MIN_VALUE.
        final long nanosMid2026 = nanos.parseFloorLiteral("2026-06-15T00:00:00.000000000Z");
        final long nanosFeb2026 = nanos.parseFloorLiteral("2026-02-01T00:00:00.000000000Z");
        final long nanosJan2026 = nanos.parseFloorLiteral("2026-01-01T00:00:00.000000000Z");
        Assert.assertEquals(
                nanos.parseFloorLiteral("1678-06-15T00:00:00.000000000Z"),
                MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosMid2026, -348 * 12)
        );
        Assert.assertEquals(
                nanos.parseFloorLiteral("1678-02-01T00:00:00.000000000Z"),
                MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosFeb2026, -348 * 12)
        );
        for (int years = 349; years <= 355; years++) {
            Assert.assertEquals("nanos mid-2026 years=" + years, Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosMid2026, -years * 12));
            Assert.assertEquals("nanos feb-2026 years=" + years, Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosFeb2026, -years * 12));
            Assert.assertEquals("nanos jan-2026 years=" + years, Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosJan2026, -years * 12));
        }
        final long microsMid2026 = micros.parseFloorLiteral("2026-06-15T00:00:00.000000Z");
        Assert.assertTrue(MatViewBackfillValidator.boundaryFromAnchor(micros, microsMid2026, -292_276 * 12) > Long.MIN_VALUE);
        for (int years = 292_334; years <= 292_500; years += 10) {
            Assert.assertEquals("micros years=" + years, Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(micros, microsMid2026, -years * 12));
        }
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(micros, microsMid2026, -292_500 * 12));

        // Saturation / edge anchors
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, Long.MIN_VALUE, 1));
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, Long.MIN_VALUE + nanos.fromHours(1), 2));
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanos.parseFloorLiteral("1678-06-01T00:00:00.000000000Z"), -12));
        Assert.assertEquals(Long.MIN_VALUE, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanos.parseFloorLiteral("1678-09-01T00:00:00.000000000Z"), -12));
        Assert.assertEquals(nanosAnchor, MatViewBackfillValidator.boundaryFromAnchor(nanos, nanosAnchor, 0));
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(nanos, Long.MAX_VALUE, 1));
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(nanos, nanos.parseFloorLiteral("2262-01-01T00:00:00.000000000Z"), -12));
        Assert.assertEquals(Long.MAX_VALUE, MatViewBackfillValidator.safeBackfillAnchor(nanos, nanos.parseFloorLiteral("2261-05-01T00:00:00.000000000Z"), -12));
        Assert.assertEquals(nanosAnchor, MatViewBackfillValidator.safeBackfillAnchor(nanos, nanosAnchor, 0));

        // safeRoundBoundary never wraps Long.MIN_VALUE or Long.MIN_VALUE + 1 to year 2262/294247 and never returns LONG_NULL
        final TimestampSampler nanosHour = TimestampSamplerFactory.getInstance(nanos, 1, 'h', 0);
        final TimestampSampler microsHour = TimestampSamplerFactory.getInstance(micros, 1, 'h', 0);
        Assert.assertEquals(Long.MIN_VALUE + 1, MatViewBackfillValidator.safeRoundBoundary(nanosHour, Long.MIN_VALUE));
        Assert.assertEquals(Long.MIN_VALUE + 1, MatViewBackfillValidator.safeRoundBoundary(nanosHour, Long.MIN_VALUE + 1));
        Assert.assertEquals(Long.MIN_VALUE + 1, MatViewBackfillValidator.safeRoundBoundary(nanosHour, Long.MIN_VALUE + 1000));
        Assert.assertEquals(Long.MIN_VALUE + 1, MatViewBackfillValidator.safeRoundBoundary(microsHour, Long.MIN_VALUE));
        Assert.assertEquals(Long.MIN_VALUE + 1, MatViewBackfillValidator.safeRoundBoundary(microsHour, Long.MIN_VALUE + 1));
        Assert.assertEquals(Long.MIN_VALUE + 1, MatViewBackfillValidator.safeRoundBoundary(microsHour, Long.MIN_VALUE + 1000));

        // End-to-end SQL: TIMESTAMP_NS with 4_000_000 HOURS, 5_124_096 HOURS, and 400 YEARS on Jan 1,
        // and TIMESTAMP with 300_000 YEARS on Jan 1. None may accept managed-zone backfill or freeze live refreshes.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-01T12:30:00.000000Z");
            execute("CREATE TABLE base_ns (sym SYMBOL, price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_ns VALUES ('a', 1.0, '2024-01-01T12:00:00.000000000Z')");
            execute("CREATE MATERIALIZED VIEW mv_ns REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_ns SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();

            for (String limit : new String[]{"4000000 HOURS", "5124096 HOURS", "400 YEARS"}) {
                execute("ALTER MATERIALIZED VIEW mv_ns SET REFRESH LIMIT " + limit);
                drainWalAndMatViewQueues();

                // Backfill 1 hour old must be refused (never wrapped to year 2262 or now - 30m)
                try {
                    execute("INSERT INTO mv_ns VALUES ('b', 99.0, '2024-01-01T10:00:00.000000000Z')");
                    Assert.fail("expected managedZoneRefusal for limit " + limit);
                } catch (CairoException e) {
                    Assert.assertTrue("limit=" + limit + ": " + e.getFlyweightMessage(), e.isManagedZoneRefusal());
                }

                // 1st refresh and subsequent live base insert + incremental refresh must both materialize
                execute("REFRESH MATERIALIZED VIEW mv_ns INCREMENTAL");
                drainWalAndMatViewQueues();
                final MatViewState nsState = engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv_ns"));
                Assert.assertEquals("limit=" + limit, Long.MIN_VALUE + 1, nsState.getLastRefreshFrozenBoundaryFloor());
            }

            execute("INSERT INTO base_ns VALUES ('a', 2.0, '2024-01-01T13:00:00.000000000Z')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW mv_ns INCREMENTAL");
            drainWalAndMatViewQueues();
            assertQuery("SELECT sym, price, ts FROM mv_ns ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts
                    a\t1.0\t2024-01-01T12:00:00.000000000Z
                    a\t2.0\t2024-01-01T13:00:00.000000000Z
                    """);

            // TIMESTAMP (micros) with 300_000 YEARS on Jan 1
            execute("CREATE TABLE base_us (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_us VALUES ('a', 1.0, '2024-01-01T12:00:00.000000Z')");
            execute("CREATE MATERIALIZED VIEW mv_us REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_us SAMPLE BY 1h) PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW mv_us SET REFRESH LIMIT 300000 YEARS");
            drainWalAndMatViewQueues();
            try {
                execute("INSERT INTO mv_us VALUES ('b', 99.0, '2024-01-01T10:00:00.000000Z')");
                Assert.fail("expected managedZoneRefusal for 300000 YEARS");
            } catch (CairoException e) {
                Assert.assertTrue(e.isManagedZoneRefusal());
            }
            execute("REFRESH MATERIALIZED VIEW mv_us INCREMENTAL");
            drainWalAndMatViewQueues();
            Assert.assertEquals(
                    Long.MIN_VALUE + 1,
                    engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv_us")).getLastRefreshFrozenBoundaryFloor()
            );
            execute("INSERT INTO base_us VALUES ('a', 3.0, '2024-01-01T13:00:00.000000Z')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW mv_us INCREMENTAL");
            drainWalAndMatViewQueues();
            assertQuery("SELECT sym, price, ts FROM mv_us ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts
                    a\t1.0\t2024-01-01T12:00:00.000000Z
                    a\t3.0\t2024-01-01T13:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testValidateAcceptsFrozenRowWithRefreshLimitInMonths() throws Exception {
        // A REFRESH LIMIT in months is stored as a negative count. The view still has a frozen zone, so a user commit
        // takes the bucket-whole check rather than the refusal of a view without REFRESH LIMIT.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 MONTH");
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
            Assert.assertEquals(-1, state.getViewDefinition().getRefreshLimitHoursOrMonths());
            final MatViewBackfillValidator validator = newValidator();

            // the anchor min(12:00, 12:30) = 2024-09-10T12:00 less one month puts the boundary floor at 2024-08-10T12:00
            final long frozenTs = parseFloorPartialTimestamp("2024-08-01T00:00");
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, frozenTs, frozenTs);
            assertRejectedInManagedZone(validator, "2024-09-01T00:00:00", "2024-09-01T00:00:00", "2024-09-01T01:00:00", "2024-08-10T12:00:00");
        });
    }

    @Test
    public void testValidateRecordsAcceptedFrontier() throws Exception {
        // An accepted backfill raises the accepted-backfill frontier to its bucket end plus the limit, before the
        // commit; a refused row, a lower row, a pre-check and a refresh commit leave it as it is.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base_price VALUES('a', 9.0, '2024-09-10T14:00')");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            // own floor: min(14:00, 14:30) - 1h = 13:00
            currentMicros = parseFloorPartialTimestamp("2024-09-10T14:30:00.000000Z");
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
            final MatViewBackfillValidator validator = newValidator();
            final long rowTs = parseFloorPartialTimestamp("2024-09-10T11:20");
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, rowTs, rowTs);
            final long frontier = parseFloorPartialTimestamp("2024-09-10T13:00");
            Assert.assertEquals(frontier, state.getAcceptedBackfillFrontier());

            assertRejectedInManagedZone(validator, "2024-09-10T13:20:00", "2024-09-10T13:00:00", "2024-09-10T14:00:00", "2024-09-10T13:00:00");
            Assert.assertEquals(frontier, state.getAcceptedBackfillFrontier());
            final long lowerTs = parseFloorPartialTimestamp("2024-09-10T09:20");
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, lowerTs, lowerTs);
            Assert.assertEquals(frontier, state.getAcceptedBackfillFrontier());
            // bucket end 13:00 would record 14:00
            final long floorBucketTs = parseFloorPartialTimestamp("2024-09-10T12:20");
            validator.precheck(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, floorBucketTs, floorBucketTs);
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, floorBucketTs, floorBucketTs);
            validator.validate(WalTxnType.MAT_VIEW_DATA, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, floorBucketTs, floorBucketTs);
            Assert.assertEquals(frontier, state.getAcceptedBackfillFrontier());
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, floorBucketTs, floorBucketTs);
            Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T14:00"), state.getAcceptedBackfillFrontier());
        });
    }

    @Test
    public void testValidateRecordsAcceptedFrontierUnderMonthsLimit() throws Exception {
        // Under REFRESH LIMIT 2 MONTHS a backfill in the bucket that ends on 07-31 records 10-01: addMonths(07-31, 2)
        // clamps to 09-30, whose inverse 07-30 falls short of the bucket end.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_price VALUES('a', 9.0, '2024-10-05T10:00')");
            execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1d) PARTITION BY MONTH");
            execute("ALTER MATERIALIZED VIEW price_1d SET REFRESH LIMIT 2 MONTHS");
            drainWalAndMatViewQueues();
            // own floor: addMonths(10-05T10:00, -2) = 08-05T10:00 -> 08-05
            currentMicros = parseFloorPartialTimestamp("2024-10-05T12:00:00.000000Z");
            final TableToken viewToken = engine.verifyTableName("price_1d");
            final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
            final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
            final long rowTs = parseFloorPartialTimestamp("2024-07-30T05:00");
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, rowTs, rowTs);
            Assert.assertEquals(parseFloorPartialTimestamp("2024-10-01"), state.getAcceptedBackfillFrontier());
        });
    }

    @Test
    public void testValidatePassesNonUserCommitsWithoutRefreshLimit() throws Exception {
        // Only a DATA commit with the default dedup mode and rows is a user write. Refresh and row-expiry commits, DDL
        // and state events, the other dedup modes and empty commits reach a view without REFRESH LIMIT unchecked.
        assertMemoryLeak(() -> {
            createRefreshedView();
            final MatViewBackfillValidator validator = newValidator();
            final long ts = parseFloorPartialTimestamp("2024-09-10T12:00");
            validator.validate(WalTxnType.MAT_VIEW_DATA, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, ts, ts);
            validator.validate(WalTxnType.MAT_VIEW_DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts, ts);
            validator.validate(WalTxnType.SQL, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts, ts);
            validator.validate(WalTxnType.TRUNCATE, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts, ts);
            validator.validate(WalTxnType.MAT_VIEW_INVALIDATE, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts, ts);
            validator.validate(WalTxnType.MAT_VIEW_DEFINITION, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts, ts);
            validator.validate(WalTxnType.VIEW_DEFINITION, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts, ts);
            validator.validate(WalTxnType.LIVE_VIEW_DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts, ts);
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, ts, ts);
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_NO_DEDUP, ts, ts);
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_UPSERT_NEW, ts, ts);
            // empty commits: no row moved the max timestamp off its sentinel
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, Long.MAX_VALUE, -1);
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, Long.MAX_VALUE, Long.MIN_VALUE);
        });
    }

    @Test
    public void testValidatePassthroughOnNonDataTxn() throws Exception {
        // Refresh-job writes carry MAT_VIEW_DATA; the validator must not
        // gate them with the bucket-whole rule because the refresh job
        // owns the managed zone by definition. Same for SQL/TRUNCATE/etc.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base_price VALUES('a', 9.0, '2024-09-10T12:00')");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();

            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            final MatViewBackfillValidator validator = newValidator();

            // A row at 11:30 would be rejected on DATA+DEFAULT (bucket
            // [11:00,12:00) end 12:00 > boundary floor 11:00). With a
            // non-DATA txn type, the validator short-circuits.
            final long managedZoneTs = parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z");
            validator.validate(WalTxnType.MAT_VIEW_DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, managedZoneTs, managedZoneTs);
            validator.validate(WalTxnType.SQL, WalUtils.WAL_DEDUP_MODE_DEFAULT, managedZoneTs, managedZoneTs);
            validator.validate(WalTxnType.TRUNCATE, WalUtils.WAL_DEDUP_MODE_DEFAULT, managedZoneTs, managedZoneTs);
        });
    }

    @Test
    public void testValidatePassthroughOnReplaceRangeDedup() throws Exception {
        // The refresh job's range commits use DATA + REPLACE_RANGE; that
        // combination must pass through the validator because refresh owns
        // the managed zone.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base_price VALUES('a', 9.0, '2024-09-10T12:00')");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();

            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            final MatViewBackfillValidator validator = newValidator();

            // Managed-zone bucket that would be rejected on DEFAULT dedup
            // mode passes through on REPLACE_RANGE.
            final long managedZoneTs = parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z");
            validator.validate(
                    WalTxnType.DATA,
                    WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE,
                    managedZoneTs,
                    managedZoneTs
            );
        });
    }

    @Test
    public void testValidateRejectsUserCommitUnderWallClockEscapeHatch() throws Exception {
        // With the wall-clock escape hatch on, the frozen-zone feature is off and the view accepts no user write, as
        // the backfill gate says: the commit-time check refuses it with the gate's message instead of checking its
        // bucket against a boundary the feature no longer publishes. Commits other than a user write pass, and the
        // view takes backfill again once the hatch is off.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            final MatViewBackfillValidator validator = newValidator();
            final long frozenTs = parseFloorPartialTimestamp("2024-09-10T09:00");
            final long managedTs = parseFloorPartialTimestamp("2024-09-10T11:30");

            // hatch off: the anchor min(12:00, 12:30) less 1 hour puts the boundary floor at 11:00
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, frozenTs, frozenTs);
            assertRejectedInManagedZone(validator, "2024-09-10T11:30:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T11:00:00");

            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            assertRejectedByGate(validator, frozenTs, frozenTs);
            assertRejectedByGate(validator, managedTs, managedTs);
            validator.validate(WalTxnType.MAT_VIEW_DATA, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, managedTs, managedTs);
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, managedTs, managedTs);
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, Long.MAX_VALUE, -1);

            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "false");
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, frozenTs, frozenTs);
        });
    }

    @Test
    public void testValidateRejectsUserCommitWithoutRefreshLimit() throws Exception {
        // Without REFRESH LIMIT the view has no frozen zone and accepts no user write: a commit from a handle that
        // passed the backfill gate before ALTER ... SET REFRESH LIMIT 0 is refused with the gate's message, wherever
        // its rows fall.
        assertMemoryLeak(() -> {
            createRefreshedView();
            final MatViewBackfillValidator validator = newValidator();
            // the epoch, the earliest designated timestamp a row can have
            assertRejectedByGate(validator, 0, 0);
            final long frozenTs = parseFloorPartialTimestamp("2024-09-10T09:00");
            assertRejectedByGate(validator, frozenTs, frozenTs);
            final long managedTs = parseFloorPartialTimestamp("2024-09-10T12:00");
            assertRejectedByGate(validator, managedTs, managedTs);
            // the latest designated timestamp a row can have
            final long latestTs = parseFloorPartialTimestamp("9999-12-31T23:59:59.999999");
            assertRejectedByGate(validator, latestTs, latestTs);
            assertRejectedByGate(validator, 0, managedTs);
        });
    }

    @Test
    public void testWalWriterLogsNoRollbackFaultLineForCleanRefusal() throws Exception {
        // A refusal whose rollback succeeds is the sender's bad data: the writer rolls back a refused transaction that
        // spans two WAL append pages, which remaps the first, stays healthy and logs no critical line, through commit()
        // and prepareCommit(). A validator fault other than a CairoException distresses the writer before the rollback,
        // which the writer then skips, so it logs no critical line either.
        setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, Files.PAGE_SIZE);
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            final String refusal = managedZoneMessage("2024-09-10T11:30:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T11:00:00");
            final LogCapture capture = new LogCapture();
            try {
                for (boolean isPrepared : new boolean[]{false, true}) {
                    capture.start();
                    final long viewSeqTxn = viewSeqTxn();
                    try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                        appendTwoPageTransaction(walWriter);
                        try {
                            commitOrPrepare(walWriter, isPrepared);
                            Assert.fail("expected the managed-zone row to be refused [isPrepared=" + isPrepared + ']');
                        } catch (CairoException e) {
                            TestUtils.assertEquals(refusal, e.getFlyweightMessage());
                            Assert.assertEquals(0, e.getSuppressed().length);
                        }
                        Assert.assertFalse(walWriter.isDistressed());
                        Assert.assertFalse(walWriter.isCommitPrepared());
                        Assert.assertEquals(0, walWriter.getUncommittedRowCount());
                        appendViewRow(walWriter, isPrepared ? 6.0 : 5.0, "2024-09-10T10:00");
                        walWriter.commit();
                    }
                    Assert.assertEquals(viewSeqTxn + 1, viewSeqTxn());
                    capture.drain();
                    assertDiscardedTwoPageTransaction(capture, refusal);
                    assertLogCount(capture, "Z C i\\.q\\.c\\.w\\.WalWriter ", 0);
                }

                for (boolean isPrepared : new boolean[]{false, true}) {
                    capture.start();
                    final long viewSeqTxn = viewSeqTxn();
                    try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                        walWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                            throw new RuntimeException("simulated validator fault");
                        });
                        appendTwoPageTransaction(walWriter);
                        try {
                            commitOrPrepare(walWriter, isPrepared);
                            Assert.fail("expected the validator's runtime exception to propagate [isPrepared=" + isPrepared + ']');
                        } catch (RuntimeException e) {
                            Assert.assertEquals("simulated validator fault", e.getMessage());
                            Assert.assertEquals(0, e.getSuppressed().length);
                        }
                        Assert.assertTrue(walWriter.isDistressed());
                        Assert.assertFalse(walWriter.isCommitPrepared());
                    }
                    Assert.assertEquals(viewSeqTxn, viewSeqTxn());
                    capture.drain();
                    assertLogCount(capture, "pre-commit check refused the transaction", 0);
                    assertLogCount(capture, "Z C i\\.q\\.c\\.w\\.WalWriter ", 0);
                }
            } finally {
                capture.stop();
            }
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t5.0\t2024-09-10T10:00:00.000000Z
                    a\t6.0\t2024-09-10T10:00:00.000000Z
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testWalWriterLogsRefusedTransactionRollbackFaultAsCritical() throws Exception {
        // The writer refuses a transaction for its pre-commit validator and rolls it back, and the rollback fails: the
        // files facade fails the mmap that remaps the transaction's first WAL page, as its 16-byte WAL timestamps span
        // two pages. The writer is distressed, a server fault that a caller which logs only the refusal's message would
        // leave out of the log: the writer logs the fault as one critical line with its stack trace, keeps it as
        // suppressed on the refusal and rethrows the refusal. Through commit() and prepareCommit(), for a row past the
        // frozen zone, and for a write handle that outlives SET REFRESH LIMIT 0. The pool expels the distressed writer,
        // and a new one commits a frozen-zone row.
        setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, Files.PAGE_SIZE);
        final RollbackFaultFacade ff = new RollbackFaultFacade();
        assertMemoryLeak(ff, () -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            final String managedZoneRefusal = managedZoneMessage("2024-09-10T11:30:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T11:00:00");
            final RollbackFaultCase[] cases = {
                    new RollbackFaultCase(false, false, managedZoneRefusal),
                    new RollbackFaultCase(true, false, managedZoneRefusal),
                    new RollbackFaultCase(false, true, GATE_MESSAGE)
            };
            final LogCapture capture = new LogCapture();
            try {
                for (int i = 0; i < cases.length; i++) {
                    final RollbackFaultCase rollbackFaultCase = cases[i];
                    capture.start();
                    final int walId;
                    final long viewSeqTxn;
                    try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                        walId = walWriter.getWalId();
                        walWriter.setPreCommitValidator(newRollbackFaultValidator(viewToken, ff));
                        appendTwoPageTransaction(walWriter);
                        if (rollbackFaultCase.isRefreshLimitRemoved()) {
                            setRefreshLimit("0 HOUR");
                        }
                        viewSeqTxn = viewSeqTxn();
                        try {
                            commitOrPrepare(walWriter, rollbackFaultCase.isPrepared());
                            Assert.fail("expected the refusal " + rollbackFaultCase);
                        } catch (CairoException e) {
                            TestUtils.assertEquals(rollbackFaultCase.refusal(), e.getFlyweightMessage());
                            Assert.assertFalse(e.isCritical());
                            Assert.assertEquals(rollbackFaultCase.isRefreshLimitRemoved(), e.isSchemaMismatch());
                            Assert.assertEquals(!rollbackFaultCase.isRefreshLimitRemoved(), e.isManagedZoneRefusal());
                            final Throwable[] suppressed = e.getSuppressed();
                            Assert.assertEquals(1, suppressed.length);
                            Assert.assertTrue(suppressed[0] instanceof CairoException);
                            final CairoException fault = (CairoException) suppressed[0];
                            Assert.assertTrue(fault.isCritical());
                            Assert.assertTrue(
                                    fault.getMessage(),
                                    Pattern.matches("could not mmap column \\[fd=\\d+, size=" + Files.PAGE_SIZE + ']', fault.getFlyweightMessage())
                            );
                        }
                        Assert.assertEquals(i + 1, ff.faultCount.get());
                        Assert.assertTrue(walWriter.isDistressed());
                        Assert.assertFalse(walWriter.isCommitPrepared());
                    }
                    Assert.assertEquals(viewSeqTxn, viewSeqTxn());
                    capture.drain();
                    assertDiscardedTwoPageTransaction(capture, rollbackFaultCase.refusal());
                    assertRollbackFaultCriticalLine(capture, "price_1h", walId, MMAP_FAULT_REGEX);

                    // the pool expelled the distressed writer, and a new one takes the next frozen-zone row
                    if (rollbackFaultCase.isRefreshLimitRemoved()) {
                        setRefreshLimit("1 HOUR");
                    }
                    final long followUpSeqTxn = viewSeqTxn();
                    try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                        Assert.assertNotEquals(walId, walWriter.getWalId());
                        appendViewRow(walWriter, 5.0 + i, "2024-09-10T10:00");
                        walWriter.commit();
                    }
                    Assert.assertEquals(followUpSeqTxn + 1, viewSeqTxn());
                }
            } finally {
                capture.stop();
            }
            drainWalAndMatViewQueues();
            // none of the refused rows landed
            assertViewRows("""
                    sym\tprice\tts
                    a\t5.0\t2024-09-10T10:00:00.000000Z
                    a\t6.0\t2024-09-10T10:00:00.000000Z
                    a\t7.0\t2024-09-10T10:00:00.000000Z
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testWalWriterMarksDistressedOnNonCairoExceptionFromValidator() throws Exception {
        // WalWriter.commit0 contract: a validator that throws anything other
        // than CairoException is treated as an internal validator fault. The
        // writer marks itself distressed (so the pool expels this tenant on
        // next acquisition), attempts rollback, and rethrows. This pins that
        // contract so a future refactor of commit0 cannot silently downgrade
        // a corrupted validator into "writer keeps serving traffic".
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE base_price (" +
                            "  sym SYMBOL, price DOUBLE, ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY WAL"
            );
            drainWalAndMatViewQueues();

            final TableToken baseToken = engine.verifyTableName("base_price");
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                walWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    throw new RuntimeException("simulated validator fault");
                });

                final TableWriter.Row row = walWriter.newRow(MicrosTimestampDriver.floor("2024-09-10T12:00"));
                row.putSym(0, "a");
                row.putDouble(1, 1.0);
                row.append();

                try {
                    walWriter.commit();
                    Assert.fail("expected the validator's runtime exception to propagate");
                } catch (RuntimeException expected) {
                    Assert.assertEquals("simulated validator fault", expected.getMessage());
                }
                Assert.assertTrue(
                        "writer must be marked distressed after non-CairoException validator fault",
                        walWriter.isDistressed()
                );
            }
        });
    }

    @Test
    public void testWalWriterValidateUserRowsDistressesOnValidatorFault() throws Exception {
        // validateUserRows() runs the pre-commit validator without committing, under the validator's contract: a
        // throw other than CairoException is a validator fault, which distresses the writer so the pool expels it.
        // The check leaves the rows where they are; the caller owns them.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("base_price"))) {
                walWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    throw new RuntimeException("simulated validator fault");
                });
                appendViewRow(walWriter, 1.0, "2024-09-10T12:00");
                final long ts = parseFloorPartialTimestamp("2024-09-10T12:00");
                try {
                    walWriter.validateUserRows(ts, ts);
                    Assert.fail("expected the validator's runtime exception to propagate");
                } catch (RuntimeException expected) {
                    Assert.assertEquals("simulated validator fault", expected.getMessage());
                }
                Assert.assertTrue(walWriter.isDistressed());
                Assert.assertEquals(1, walWriter.getUncommittedRowCount());
            }
        });
    }

    @Test
    public void testWalWriterValidateUserRowsIsNoOpWithoutValidator() throws Exception {
        // A writer of anything but a materialized view has no pre-commit validator: the check passes every row and
        // changes nothing.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            final TableToken baseToken = engine.verifyTableName("base_price");
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                appendViewRow(walWriter, 1.0, "2024-09-10T12:00");
                walWriter.validateUserRows(0, parseFloorPartialTimestamp("9999-12-31T23:59:59.999999"));
                walWriter.validateUncommittedUserRows();
                Assert.assertFalse(walWriter.isDistressed());
                Assert.assertEquals(1, walWriter.getUncommittedRowCount());
                walWriter.commit();
            }
            Assert.assertEquals(1, engine.getTableSequencerAPI().lastTxn(baseToken));
        });
    }

    @Test
    public void testWalWriterValidateUserRowsRunsDefaultPrecheck() throws Exception {
        // A validator that records nothing keeps WalPreCommitValidator's default pre-check, which runs its validate()
        // with the user rows' bounds, so the pre-check refuses what the commit would. The commit runs validate() again.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            final LongList calls = new LongList();
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("base_price"))) {
                walWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    calls.add(txnType);
                    calls.add(dedupMode);
                    calls.add(txnMinTs);
                    calls.add(txnMaxTs);
                });
                appendViewRow(walWriter, 1.0, "2024-09-10T12:00");
                appendViewRow(walWriter, 2.0, "2024-09-10T10:00");
                walWriter.validateUncommittedUserRows();
                walWriter.commit();
            }
            final LongList expected = new LongList();
            for (int i = 0; i < 2; i++) {
                expected.add(WalTxnType.DATA);
                expected.add(WalUtils.WAL_DEDUP_MODE_DEFAULT);
                expected.add(parseFloorPartialTimestamp("2024-09-10T10:00"));
                expected.add(parseFloorPartialTimestamp("2024-09-10T12:00"));
            }
            Assert.assertEquals(expected, calls);
        });
    }

    @Test
    public void testWalWriterValidateUserRowsRefusesWithoutRollingBack() throws Exception {
        // The view's writer checks rows against the frozen zone before any table of a request commits. The check
        // runs the validator the commit runs, on the given bounds or on the transaction's own, and refuses as the
        // commit would; unlike the commit, it rolls nothing back and leaves the writer healthy.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            final long viewSeqTxn = viewSeqTxn();
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("price_1h"))) {
                // no rows: the transaction's bounds are the empty sentinels
                walWriter.validateUncommittedUserRows();
                appendViewRow(walWriter, 2.0, "2024-09-10T09:00");
                walWriter.validateUncommittedUserRows();
                appendViewRow(walWriter, 3.0, "2024-09-10T11:30");
                final String managedZoneMessage = managedZoneMessage("2024-09-10T11:30:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T11:00:00");
                try {
                    walWriter.validateUncommittedUserRows();
                    Assert.fail("expected the managed-zone row to be refused");
                } catch (CairoException e) {
                    TestUtils.assertEquals(managedZoneMessage, e.getFlyweightMessage());
                    Assert.assertTrue(e.isManagedZoneRefusal());
                    Assert.assertFalse(e.isSchemaMismatch());
                }
                // the bounds of one block, not of the transaction
                final long frozenTs = parseFloorPartialTimestamp("2024-09-10T09:00");
                walWriter.validateUserRows(frozenTs, frozenTs);
                final long managedTs = parseFloorPartialTimestamp("2024-09-10T11:30");
                try {
                    walWriter.validateUserRows(frozenTs, managedTs);
                    Assert.fail("expected the managed-zone bounds to be refused");
                } catch (CairoException e) {
                    TestUtils.assertEquals(managedZoneMessage, e.getFlyweightMessage());
                }
                Assert.assertFalse(walWriter.isDistressed());
                Assert.assertEquals(2, walWriter.getUncommittedRowCount());
                Assert.assertEquals(viewSeqTxn, viewSeqTxn());

                walWriter.rollback();
                appendViewRow(walWriter, 4.0, "2024-09-10T09:00");
                walWriter.validateUncommittedUserRows();
                walWriter.commit();
                Assert.assertEquals(viewSeqTxn + 1, viewSeqTxn());
            }
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t4.0\t2024-09-10T09:00:00.000000Z
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testWalWriterPreparedCommitMarksDistressedOnNonCairoExceptionFromValidator() throws Exception {
        // prepareCommit() runs the validator as commit0 does: a fault other than CairoException distresses the
        // writer, which prepares nothing.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            final long viewSeqTxn = viewSeqTxn();
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("price_1h"))) {
                walWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    throw new RuntimeException("simulated validator fault");
                });
                appendViewRow(walWriter, 2.0, "2024-09-10T09:00");
                try {
                    walWriter.prepareCommit();
                    Assert.fail("expected the validator's runtime exception to propagate");
                } catch (RuntimeException expected) {
                    Assert.assertEquals("simulated validator fault", expected.getMessage());
                }
                Assert.assertTrue(walWriter.isDistressed());
                Assert.assertFalse(walWriter.isCommitPrepared());
            }
            Assert.assertEquals(viewSeqTxn, viewSeqTxn());
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testWalWriterPreparedCommitRejectsManagedZoneRow() throws Exception {
        // A QWP commit batch under SYNC or ADAPTIVE prepares each table's commit before it sequences it. The prepare
        // runs the check a plain commit runs: it refuses a managed-zone row and rolls the transaction back, nothing
        // reaches the view's WAL, and the writer stays healthy and prepares a frozen-zone row next.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("price_1h"))) {
                appendViewRow(walWriter, 2.0, "2024-09-10T09:00");
                appendViewRow(walWriter, 3.0, "2024-09-10T11:30");
                final long viewSeqTxn = viewSeqTxn();
                try {
                    walWriter.prepareCommit();
                    Assert.fail("expected the prepare to refuse a managed-zone row");
                } catch (CairoException e) {
                    TestUtils.assertEquals(
                            managedZoneMessage("2024-09-10T11:30:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T11:00:00"),
                            e.getFlyweightMessage()
                    );
                    Assert.assertFalse(e.isCritical());
                }
                Assert.assertFalse(walWriter.isDistressed());
                Assert.assertFalse(walWriter.isCommitPrepared());
                Assert.assertEquals(0, walWriter.getUncommittedRowCount());
                Assert.assertEquals(viewSeqTxn, viewSeqTxn());

                appendViewRow(walWriter, 4.0, "2024-09-10T09:00");
                walWriter.prepareCommit();
                Assert.assertTrue(walWriter.isCommitPrepared());
                walWriter.commit();
                Assert.assertEquals(viewSeqTxn + 1, viewSeqTxn());
            }
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t4.0\t2024-09-10T09:00:00.000000Z
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testWalWriterRejectsCommitAfterRefreshLimitRemoved() throws Exception {
        // A transaction that a writer opened while the view had REFRESH LIMIT commits under the definition applied at
        // commit: once SET REFRESH LIMIT 0 has applied, the commit is refused with the gate's message and rolled
        // back, and nothing reaches the view's WAL. The writer stays healthy and commits again once the limit is back.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("price_1h"))) {
                appendViewRow(walWriter, 2.0, "2024-09-10T09:00");
                setRefreshLimit("0 HOUR");
                final long viewSeqTxn = viewSeqTxn();
                try {
                    walWriter.commit();
                    Assert.fail("expected the commit to be refused without REFRESH LIMIT");
                } catch (CairoException e) {
                    TestUtils.assertEquals(GATE_MESSAGE, e.getFlyweightMessage());
                }
                Assert.assertFalse(walWriter.isDistressed());
                Assert.assertEquals(0, walWriter.getUncommittedRowCount());
                Assert.assertEquals(viewSeqTxn, viewSeqTxn());

                setRefreshLimit("1 HOUR");
                appendViewRow(walWriter, 3.0, "2024-09-10T09:00");
                walWriter.commit();
            }
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t3.0\t2024-09-10T09:00:00.000000Z
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testWalWriterRollsBackAndStaysHealthyOnCairoExceptionFromValidator() throws Exception {
        // The companion to the distressed-writer test: a CairoException is
        // the sanctioned rejection channel. The writer rolls back the
        // pending txn but stays healthy and can be reused.
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE base_price (" +
                            "  sym SYMBOL, price DOUBLE, ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY WAL"
            );
            drainWalAndMatViewQueues();

            final TableToken baseToken = engine.verifyTableName("base_price");
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                walWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    throw CairoException.nonCritical().put("sanctioned validator reject");
                });

                final TableWriter.Row row = walWriter.newRow(MicrosTimestampDriver.floor("2024-09-10T12:00"));
                row.putSym(0, "a");
                row.putDouble(1, 1.0);
                row.append();

                try {
                    walWriter.commit();
                    Assert.fail("expected the validator's CairoException to propagate");
                } catch (CairoException expected) {
                    assertContains(expected.getFlyweightMessage(), "sanctioned validator reject");
                }
                Assert.assertFalse(
                        "writer must stay healthy after a sanctioned CairoException reject",
                        walWriter.isDistressed()
                );

                // Clear the validator and verify the writer remains usable.
                walWriter.setPreCommitValidator(null);
                final TableWriter.Row goodRow = walWriter.newRow(MicrosTimestampDriver.floor("2024-09-10T12:00"));
                goodRow.putSym(0, "a");
                goodRow.putDouble(1, 2.0);
                goodRow.append();
                walWriter.commit();
            }
        });
    }

    @Test
    public void testValidateRejectsBucketStraddleAtBoundary() throws Exception {
        // Bucket-whole rule: a row whose containing sample-by bucket ends
        // past the boundary's bucket floor must be rejected, even if the
        // row's own timestamp is below the boundary.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base_price VALUES('a', 9.0, '2024-09-10T12:00')");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();

            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            final MatViewBackfillValidator validator = newValidator();

            // Boundary floor=11:00; row at 11:30 sits in bucket [11:00,12:00)
            // -> bucket end 12:00 > 11:00 -> rejected.
            try {
                final long managedZoneTs = parseFloorPartialTimestamp("2024-09-10T11:30:00.000000Z");
                validator.validate(
                        WalTxnType.DATA,
                        WalUtils.WAL_DEDUP_MODE_DEFAULT,
                        managedZoneTs,
                        managedZoneTs
                );
                Assert.fail("expected bucket-whole rejection");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone");
            }
        });
    }

    @Test
    public void testBoundaryFromAnchorNeverExceedsAnchorAndNeverThrows() {
        final TimestampDriver driver = MicrosTimestampDriver.INSTANCE;
        final long anchor = driver.parseFloorLiteral("2024-09-10T12:00:00.000000Z");

        // Normal cases: boundary = anchor - LIMIT, strictly below the anchor.
        Assert.assertEquals(anchor - driver.fromHours(1), MatViewBackfillValidator.boundaryFromAnchor(driver, anchor, 1));
        Assert.assertTrue("months boundary must be before the anchor",
                MatViewBackfillValidator.boundaryFromAnchor(driver, anchor, -3) < anchor);

        // Safety contract that replaces the old assert: a REFRESH LIMIT only ever moves the
        // boundary back from the anchor, so boundaryFromAnchor must NEVER return a value
        // after the anchor and must NEVER throw -- even for absurd/corrupted limits whose
        // duration arithmetic overflows. (An AssertionError here would be a non-CairoException
        // that permanently distresses the mat-view WAL writer on a user commit.) When the
        // arithmetic overflows it saturates to Long.MIN_VALUE -- the whole view frozen, the
        // conservative direction.
        for (int limit : new int[]{Integer.MAX_VALUE, Integer.MIN_VALUE, 1_000_000_000, -1_000_000_000, 100_000, -100_000}) {
            final long boundary = MatViewBackfillValidator.boundaryFromAnchor(driver, anchor, limit);
            Assert.assertTrue("boundary must be at-or-before the anchor for limit=" + limit, boundary <= anchor);
        }
    }

    @Test
    public void testComputeFrozenBoundaryBucketFloorStaticOverloads() throws Exception {
        // Direct coverage for the public static computeFrozenBoundaryBucketFloor overloads.
        // Production only calls the 5-arg overload from the materialized_views() cursor, so
        // the 3-arg/4-arg entry points and their LIMIT==0 / escape-hatch guard branches are
        // reachable only from a direct caller. The 3-arg overload builds the sampler and opens
        // the base reader; the 4-arg applies the guards before delegating.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base_price VALUES('a', 9.0, '2024-09-10T12:00')");
            drainWalAndMatViewQueues();
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");

            final TableToken viewToken = engine.verifyTableName("price_1h");
            final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);

            // No REFRESH LIMIT yet: the 3-arg overload builds a sampler, then the 4-arg
            // overload short-circuits on LIMIT == 0. The 5-arg overload's own LIMIT==0 guard
            // does the same when a caller reuses a sampler.
            MatViewDefinition def = state.getViewDefinition();
            final TimestampSampler noLimitSampler = MatViewBackfillValidator.createBucketSampler(def);
            Assert.assertNotNull(noLimitSampler);
            Assert.assertEquals(
                    Numbers.LONG_NULL,
                    MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state)
            );
            Assert.assertEquals(
                    Numbers.LONG_NULL,
                    MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state, noLimitSampler, Long.MIN_VALUE)
            );

            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            def = state.getViewDefinition();

            // LIMIT 1h, anchor = min(max(base_ts)=12:00, now=12:30) = 12:00, boundary = 11:00,
            // snapped to the 1h bucket floor = 11:00 (base driver units == micros here). The
            // 3-arg overload opens the base reader itself to read max(base_ts).
            final long expectedFloor = parseFloorPartialTimestamp("2024-09-10T11:00:00.000000Z");
            Assert.assertEquals(
                    expectedFloor,
                    MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state)
            );

            // 5-arg overload with a caller-managed sampler + max(base_ts) snapshot: same floor.
            final TimestampSampler sampler = MatViewBackfillValidator.createBucketSampler(def);
            Assert.assertNotNull(sampler);
            final long maxBaseTs = parseFloorPartialTimestamp("2024-09-10T12:00:00.000000Z");
            Assert.assertEquals(
                    expectedFloor,
                    MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state, sampler, maxBaseTs)
            );

            // Escape hatch on: every overload surfaces LONG_NULL so the gate and the metadata
            // stay consistent, no matter the LIMIT.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            Assert.assertEquals(
                    Numbers.LONG_NULL,
                    MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state)
            );
            Assert.assertEquals(
                    Numbers.LONG_NULL,
                    MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state, sampler, maxBaseTs)
            );
        });
    }

    @Test
    public void testComputeFrozenBoundaryBucketFloorCapsAtRunningFloor() throws Exception {
        // materialized_views().backfill_max_ts and the commit-time check take the smallest of the own floor, the floor
        // the last refresh committed and the floor of the refresh that holds the latch, in every overload; the release
        // of the latch clears the running floor.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base_price VALUES('a', 9.0, '2024-09-10T12:00')");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            // own floor: min(12:00, 12:30) - 1h = 11:00
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
            Assert.assertTrue(state.tryLock());
            try {
                state.setRunningRefreshFrozenBoundaryFloor(parseFloorPartialTimestamp("2024-09-10T10:00"));
                assertFrozenBoundaryBucketFloor(state, "2024-09-10T10:00");
                state.setLastRefreshFrozenBoundaryFloor(parseFloorPartialTimestamp("2024-09-10T09:00"), 1);
                assertFrozenBoundaryBucketFloor(state, "2024-09-10T09:00");
                state.setLastRefreshFrozenBoundaryFloor(parseFloorPartialTimestamp("2024-09-10T10:00"), 1);
                state.setRunningRefreshFrozenBoundaryFloor(parseFloorPartialTimestamp("2024-09-10T08:00"));
                assertFrozenBoundaryBucketFloor(state, "2024-09-10T08:00");
                // a running floor above the own floor changes nothing
                state.setLastRefreshFrozenBoundaryFloor(Numbers.LONG_NULL, 0);
                state.setRunningRefreshFrozenBoundaryFloor(parseFloorPartialTimestamp("2024-09-10T12:00"));
                assertFrozenBoundaryBucketFloor(state, "2024-09-10T11:00");
                state.setRunningRefreshFrozenBoundaryFloor(parseFloorPartialTimestamp("2024-09-10T07:00"));
            } finally {
                state.unlock();
            }
            assertFrozenBoundaryBucketFloor(state, "2024-09-10T11:00");
        });
    }

    @Test
    public void testComputeFrozenBoundaryBucketFloorCapsPeriodView() throws Exception {
        // A view with a PERIOD caps the floor at the bucket floor of the earlier of lastPeriodHi and the start of the
        // period that holds now - DELAY, in every overload. MANUAL PERIOD (LENGTH 6h DELAY 1h), created at 08:00, so
        // its periods start at 00:00, 06:00, 12:00, 18:00. At 12:30 the own floor is min(12:00, 12:30) - 1h = 11:00
        // and the incomplete period's start is that of 11:30, 06:00.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T08:00:00.000000Z");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED PERIOD (LENGTH 6h DELAY 1h) AS " +
                    "(SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
            execute("INSERT INTO base_price VALUES('a', 9.0, '2024-09-10T12:00')");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30:00.000000Z");
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
            final MatViewDefinition def = state.getViewDefinition();
            Assert.assertEquals(Numbers.LONG_NULL, state.getLastPeriodHi());
            assertFrozenBoundaryBucketFloor(state, "2024-09-10T06:00");
            // without the state, the incomplete period's start alone
            Assert.assertEquals(
                    parseFloorPartialTimestamp("2024-09-10T06:00"),
                    MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, null)
            );
            Assert.assertTrue(state.tryLock());
            try {
                // a lagging lastPeriodHi, mid-bucket, rounds down to its bucket
                state.setLastPeriodHi(parseFloorPartialTimestamp("2024-09-10T00:30"));
                assertFrozenBoundaryBucketFloor(state, "2024-09-10T00:00");
                // a lastPeriodHi past the incomplete period's start, as an ALTER of the period leaves it
                state.setLastPeriodHi(parseFloorPartialTimestamp("2024-09-10T12:00"));
                assertFrozenBoundaryBucketFloor(state, "2024-09-10T06:00");
            } finally {
                state.unlock();
            }
            // the overload with a caller's period sampler, which the catalogue caches per LENGTH: none means no cap
            final TimestampSampler sampler = MatViewBackfillValidator.createBucketSampler(def);
            final TimestampSampler periodSampler = MatViewBackfillValidator.createPeriodSampler(def);
            Assert.assertNotNull(periodSampler);
            final long maxBaseTs = parseFloorPartialTimestamp("2024-09-10T12:00");
            Assert.assertEquals(
                    parseFloorPartialTimestamp("2024-09-10T06:00"),
                    MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state, sampler, periodSampler, maxBaseTs)
            );
            Assert.assertEquals(
                    parseFloorPartialTimestamp("2024-09-10T11:00"),
                    MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state, sampler, null, maxBaseTs)
            );
            Assert.assertEquals(
                    Numbers.LONG_NULL,
                    MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def.updateRefreshLimit(0), state, sampler, periodSampler, maxBaseTs)
            );
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            Assert.assertEquals(
                    Numbers.LONG_NULL,
                    MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state, sampler, periodSampler, maxBaseTs)
            );
        });
    }

    @Test
    public void testCreatePeriodSampler() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            drainWalQueue();
            final MatViewDefinition def = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h")).getViewDefinition();
            // no period, no sampler
            Assert.assertNull(MatViewBackfillValidator.createPeriodSampler(def));
            // a fresh sampler per call: the definition's own belongs to the holder of the view latch
            final MatViewDefinition periodDef = def.updateRefreshParams(MatViewDefinition.REFRESH_TYPE_MANUAL, 0, (char) 0, 0, null, 6, 'h', 0, (char) 0);
            final TimestampSampler periodSampler = MatViewBackfillValidator.createPeriodSampler(periodDef);
            Assert.assertNotNull(periodSampler);
            Assert.assertNotSame(periodSampler, MatViewBackfillValidator.createPeriodSampler(periodDef));
            Assert.assertEquals(6 * 3_600_000_000L, periodSampler.getApproxBucketSize());
            // a definition whose period no statement could set refuses rather than skips the cap
            final MatViewDefinition damagedDef = def.updateRefreshParams(MatViewDefinition.REFRESH_TYPE_MANUAL, 0, (char) 0, 0, null, 6, 'x', 0, (char) 0);
            try {
                MatViewBackfillValidator.createPeriodSampler(damagedDef);
                Assert.fail("expected a refusal");
            } catch (CairoException e) {
                TestUtils.assertEquals("invalid materialized view period length and/or unit [view=price_1h, length=6, unit=x]", e.getFlyweightMessage());
                Assert.assertTrue(e.isCritical());
            }
        });
    }

    @Test
    public void testIsMatViewBackfillOpening() throws Exception {
        // CairoEngine.isMatViewBackfillOpening: a plain table never; a mat view while it has a REFRESH LIMIT or one
        // waits in its WAL, unless the wall-clock escape hatch is on; a dropped view never.
        assertMemoryLeak(() -> {
            createBaseAndView();
            drainWalAndMatViewQueues();
            final TableToken baseToken = engine.verifyTableName("base_price");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            Assert.assertFalse(engine.isMatViewBackfillOpening(baseToken));
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));

            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            Assert.assertFalse(engine.isBackfillableMatView(viewToken));
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            drainWalAndMatViewQueues();
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "false");

            setRefreshLimit("0 HOUR");
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 HOURS");
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            execute("DROP MATERIALIZED VIEW price_1h");
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            drainWalAndMatViewQueues();
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
        });
    }

    @Test
    public void testIsMatViewBackfillOpeningReadsDefinition() throws Exception {
        // A caller asks whether the view gains a limit after its own read found none. The WAL apply can install the
        // limit in between, before any record says so: the answer reads the view's definition again.
        assertMemoryLeak(() -> {
            createBaseAndView();
            drainWalAndMatViewQueues();
            final TableToken viewToken = engine.verifyTableName("price_1h");
            final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
            final MatViewDefinition definition = state.getViewDefinition();
            Assert.assertFalse(engine.isBackfillableMatView(viewToken));
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            final MatViewDefinition updated = definition.updateRefreshLimit(1);
            engine.getDependentViewGraph().updateViewDefinition(viewToken, updated);
            state.setViewDefinition(updated);
            try {
                Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
                Assert.assertEquals(-1, state.getPendingRefreshLimitSeqTxnForTesting());
            } finally {
                engine.getDependentViewGraph().updateViewDefinition(viewToken, definition);
                state.setViewDefinition(definition);
            }
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
        });
    }

    @Test
    public void testIsBackfillableMatViewGate() throws Exception {
        // Entry-point gate contract (CairoEngine.isBackfillableMatView): a plain table is never
        // backfillable-as-a-mat-view; a mat view is backfillable only with a non-zero REFRESH
        // LIMIT and the wall-clock escape hatch off.
        assertMemoryLeak(() -> {
            createBaseAndView();
            drainWalAndMatViewQueues();

            final TableToken baseToken = engine.verifyTableName("base_price");
            final TableToken viewToken = engine.verifyTableName("price_1h");

            // Non-mat-view token -> false.
            Assert.assertFalse(engine.isBackfillableMatView(baseToken));
            // Mat view without REFRESH LIMIT -> false.
            Assert.assertFalse(engine.isBackfillableMatView(viewToken));

            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            // Mat view with a non-zero REFRESH LIMIT -> true.
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));

            // Escape hatch on -> false regardless of LIMIT.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            Assert.assertFalse(engine.isBackfillableMatView(viewToken));
        });
    }

    // The three overloads of computeFrozenBoundaryBucketFloor, with the base's newest row at 12:00.
    private static void assertFrozenBoundaryBucketFloor(MatViewState state, String expectedFloor) {
        final MatViewDefinition def = state.getViewDefinition();
        final long expected = parseFloorPartialTimestamp(expectedFloor);
        Assert.assertEquals(expected, MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state));
        final TimestampSampler sampler = MatViewBackfillValidator.createBucketSampler(def);
        Assert.assertNotNull(sampler);
        Assert.assertEquals(expected, MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, def, state, sampler));
        Assert.assertEquals(expected, MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(
                engine,
                def,
                state,
                sampler,
                parseFloorPartialTimestamp("2024-09-10T12:00")
        ));
    }

    private void assertViewRows(String expected) throws Exception {
        assertQuery("price_1h ORDER BY ts, price").timestamp("ts").noLeakCheck().expectSize().returns(expected);
    }

    // The base holds rows at 10:10 and 12:00 on 2024-09-10, the FULL refresh builds the view's 10:00 and 12:00
    // buckets, and the clock reads 12:30: with REFRESH LIMIT 1 HOUR the frozen zone ends at the 11:00 bucket floor.
    private void createRefreshedView() throws Exception {
        createBaseAndView();
        execute("INSERT INTO base_price VALUES ('a', 8.0, '2024-09-10T10:10'), ('a', 9.0, '2024-09-10T12:00')");
        drainWalQueue();
        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        drainWalAndMatViewQueues();
        assertViewRows("""
                sym\tprice\tts
                a\t8.0\t2024-09-10T10:00:00.000000Z
                a\t9.0\t2024-09-10T12:00:00.000000Z
                """);
        currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30");
    }

    // Appends a transaction that spans two WAL append pages of Files.PAGE_SIZE, as a WAL timestamp takes 16 bytes:
    // Files.PAGE_SIZE / 16 + 1 frozen-zone rows a microsecond apart from 09:00, then a row at 11:30, past the frozen zone.
    private static void appendTwoPageTransaction(WalWriter walWriter) {
        final long frozenLo = parseFloorPartialTimestamp("2024-09-10T09:00");
        for (int i = 0, n = (int) (Files.PAGE_SIZE / 16 + 1); i < n; i++) {
            final TableWriter.Row row = walWriter.newRow(frozenLo + i);
            row.putSym(0, "a");
            row.putDouble(1, i);
            row.append();
        }
        appendViewRow(walWriter, 95.0, "2024-09-10T11:30");
    }

    private static void appendViewRow(WalWriter walWriter, double price, String ts) {
        final TableWriter.Row row = walWriter.newRow(parseFloorPartialTimestamp(ts));
        row.putSym(0, "a");
        row.putDouble(1, price);
        row.append();
    }

    // The view's writer refused the transaction that appendTwoPageTransaction() appended for the reason, and logged the
    // rows that it discarded once.
    private static void assertDiscardedTwoPageTransaction(LogCapture capture, String reason) {
        assertLogCount(capture, "pre-commit check refused the transaction", 1);
        assertLogCount(
                capture,
                "Z E i\\.q\\.c\\.w\\.WalWriter pre-commit check refused the transaction, discarding its rows \\[table=price_1h~\\d+, "
                        + Pattern.quote("rows=" + (Files.PAGE_SIZE / 16 + 2) + ", minTs=2024-09-10T09:00:00.000000Z, maxTs=2024-09-10T11:30:00.000000Z, reason="
                        + reason + ']'),
                1
        );
    }

    private static void assertInsertRejectedByGate(InsertOperation insert, double price, String ts) throws SqlException {
        try {
            executeInsert(insert, price, ts);
            Assert.fail("expected the commit to be refused without REFRESH LIMIT [ts=" + ts + ']');
        } catch (CairoException e) {
            TestUtils.assertEquals(GATE_MESSAGE, e.getFlyweightMessage());
        }
    }

    private static void assertLogCount(LogCapture capture, String regex, int expectedCount) {
        Assert.assertEquals(regex, expectedCount, capture.countLoggedRE(regex));
    }

    // The refusal of a view without a frozen zone repeats at every write: it carries the schema-mismatch marker.
    private static void assertRejectedByGate(MatViewBackfillValidator validator, long txnMinTs, long txnMaxTs) {
        try {
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, txnMinTs, txnMaxTs);
            Assert.fail("expected the commit to be refused without a frozen zone [txnMaxTs=" + txnMaxTs + ']');
        } catch (CairoException e) {
            TestUtils.assertEquals(GATE_MESSAGE, e.getFlyweightMessage());
            Assert.assertFalse(e.isCritical());
            Assert.assertTrue(e.isSchemaMismatch());
            Assert.assertFalse(e.isManagedZoneRefusal());
        }
    }

    // The refusal of a view without a frozen zone while a SET REFRESH LIMIT waits in its WAL, at the commit-time check and
    // at the pre-check: the WAL apply gives the view a frozen zone without user action, so the refusal carries the
    // managed-zone marker.
    private static void assertRejectedWhileLimitPending(MatViewBackfillValidator validator, long ts) {
        for (int i = 0; i < 2; i++) {
            try {
                if (i == 0) {
                    validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts, ts);
                } else {
                    validator.precheck(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts, ts);
                }
                Assert.fail("expected the commit to be refused while the limit waits in the view's WAL");
            } catch (CairoException e) {
                TestUtils.assertEquals(PENDING_LIMIT_MESSAGE, e.getFlyweightMessage());
                Assert.assertFalse(e.isCritical());
                Assert.assertTrue(e.isManagedZoneRefusal());
                Assert.assertFalse(e.isSchemaMismatch());
            }
        }
    }

    // Timestamps without the fraction and zone suffix, which the message prints as .000000Z. The boundary can move past
    // the row without user action: the refusal carries the managed-zone marker.
    private static void assertRejectedInManagedZone(
            MatViewBackfillValidator validator,
            String maxRowTs,
            String rowBucketLo,
            String rowBucketHi,
            String boundaryBucketFloor
    ) {
        final long ts = parseFloorPartialTimestamp(maxRowTs);
        try {
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts, ts);
            Assert.fail("expected the bucket-whole rejection [maxRowTs=" + maxRowTs + ']');
        } catch (CairoException e) {
            TestUtils.assertEquals(managedZoneMessage(maxRowTs, rowBucketLo, rowBucketHi, boundaryBucketFloor), e.getFlyweightMessage());
            Assert.assertFalse(e.isCritical());
            Assert.assertTrue(e.isManagedZoneRefusal());
            Assert.assertFalse(e.isSchemaMismatch());
        }
    }

    // The view's WAL writer logged the failed rollback of a refused transaction once, as the only critical line it
    // logged: the view, the writer's WAL id and the fault that faultRegex matches, with the fault's stack trace.
    private static void assertRollbackFaultCriticalLine(LogCapture capture, String viewName, int walId, String faultRegex) {
        assertLogCount(capture, "Z C i\\.q\\.c\\.w\\.WalWriter ", 1);
        assertLogCount(
                capture,
                "Z C i\\.q\\.c\\.w\\.WalWriter could not roll back the refused transaction, WAL writer will be closed \\[table="
                        + Pattern.quote(viewName) + "~\\d+, walId=" + walId + ", ex=" + faultRegex + "\\r?\\n(\\tat [^\\n]*\\n)+]\\r?\\n",
                1
        );
    }

    // Commits the writer's transaction, or prepares its commit, as a QWP commit batch does under SYNC and ADAPTIVE.
    private static void commitOrPrepare(WalWriter walWriter, boolean isPrepared) {
        if (isPrepared) {
            walWriter.prepareCommit();
        } else {
            walWriter.commit();
        }
    }

    // INSERT with the price and the timestamp as bind variables, which each execution reads anew.
    private static InsertOperation compileInsert(SqlCompiler compiler) throws SqlException {
        bindVariableService.clear();
        bindVariableService.setDouble("price", 0.0);
        bindVariableService.setTimestamp("ts", 0);
        final CompiledQuery cq = compiler.compile("INSERT INTO price_1h VALUES ('a', :price, :ts)", sqlExecutionContext);
        Assert.assertEquals(CompiledQuery.INSERT, cq.getType());
        return cq.popInsertOperation();
    }

    private static void createBaseAndView() throws Exception {
        execute(
                "CREATE TABLE base_price (" +
                        "  sym SYMBOL, price DOUBLE, ts TIMESTAMP" +
                        ") TIMESTAMP(ts) PARTITION BY DAY WAL"
        );
        execute(
                "CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS " +
                        "(SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) " +
                        "PARTITION BY DAY"
        );
    }

    private static void executeInsert(InsertOperation insert, double price, String ts) throws SqlException {
        bindVariableService.setDouble("price", price);
        bindVariableService.setTimestamp("ts", parseFloorPartialTimestamp(ts));
        insert.execute(sqlExecutionContext);
    }

    private static String managedZoneMessage(String maxRowTs, String rowBucketLo, String rowBucketHi, String boundaryBucketFloor) {
        return "backfill row falls in or past the managed zone of materialized view [view=price_1h, maxRowTs=" + maxRowTs
                + ".000000Z, rowBucket=[" + rowBucketLo + ".000000Z, " + rowBucketHi + ".000000Z), boundaryBucketFloor="
                + boundaryBucketFloor + ".000000Z]; backfill bucket end must be at-or-before the boundary bucket floor";
    }

    // The view's own validator, which arms the files facade to fail the thread's next mmap when it refuses: the remap
    // of the refused transaction's first WAL page as the writer rolls the transaction back.
    private static WalPreCommitValidator newRollbackFaultValidator(TableToken viewToken, RollbackFaultFacade ff) {
        final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
        return (txnType, dedupMode, txnMinTs, txnMaxTs) -> {
            try {
                validator.validate(txnType, dedupMode, txnMinTs, txnMaxTs);
            } catch (CairoException e) {
                ff.faultThread = Thread.currentThread();
                throw e;
            }
        };
    }

    private static MatViewBackfillValidator newValidator() {
        final TableToken viewToken = engine.verifyTableName("price_1h");
        return new MatViewBackfillValidator(engine, viewToken);
    }

    private static void setRefreshLimit(String limit) throws Exception {
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + limit);
        drainWalAndMatViewQueues();
    }

    private static long viewSeqTxn() {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("price_1h"));
    }

    // A refused transaction whose rollback fails: committed or prepared, and refused for a row past the frozen zone or,
    // once SET REFRESH LIMIT 0 has applied, for want of a frozen zone, with the refusal's message.
    private record RollbackFaultCase(boolean isPrepared, boolean isRefreshLimitRemoved, String refusal) {
    }

    // Fails the next mmap of the thread that a test arms it for, once, and counts the failures.
    private static class RollbackFaultFacade extends TestFilesFacadeImpl {
        private final AtomicInteger faultCount = new AtomicInteger();
        private volatile Thread faultThread;

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            if (faultThread == Thread.currentThread()) {
                faultThread = null;
                faultCount.incrementAndGet();
                return FilesFacade.MAP_FAILED;
            }
            return super.mmap(fd, len, offset, flags, memoryTag);
        }
    }
}
