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

package io.questdb.test.cairo.lv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.lv.LiveViewCheckpointContracts;
import io.questdb.cairo.lv.LiveViewCheckpointFunctionDirectory;
import io.questdb.cairo.lv.LiveViewCheckpointFunctionRoot;
import io.questdb.cairo.lv.LiveViewCheckpointGenerationPin;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointLifecycle;
import io.questdb.cairo.lv.LiveViewCheckpointMetaStore;
import io.questdb.cairo.lv.LiveViewCheckpointPageRef;
import io.questdb.cairo.lv.LiveViewCheckpointPartitionMapReader;
import io.questdb.cairo.lv.LiveViewCheckpointRecoveryPhase;
import io.questdb.cairo.lv.LiveViewCheckpointRepairMarker;
import io.questdb.cairo.lv.LiveViewCheckpointRepairRoute;
import io.questdb.cairo.lv.LiveViewCheckpointRoot;
import io.questdb.cairo.lv.LiveViewCheckpointRowPositionDeltaReader;
import io.questdb.cairo.lv.LiveViewCheckpointSegmentDirectoryReader;
import io.questdb.cairo.lv.LiveViewCheckpointStateCodec;
import io.questdb.cairo.lv.LiveViewCheckpointStatePageRef;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineEntry;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineReader;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineStoreWriter;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.cairo.lv.LiveViewInMemoryTier;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshStats;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.lv.LiveViewRecordCursor;
import io.questdb.griffin.engine.lv.LiveViewRecordCursorFactory;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.mp.Job;
import io.questdb.std.Chars;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.nanotime.NanosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongPredicate;

/**
 * Shared driver helpers for the live view tests. Every test in this package advances a live view by
 * hand-driving a {@link LiveViewRefreshJob} rather than running a worker pool, so each of them needs
 * the same three loops. They used to be copy-pasted into ten test classes, where the seed bound
 * had drifted to three different values (500 / 1000 / 2000).
 * <p>
 * The important part is not the dedup: it is that {@link #driveRefreshToQuiescence} and
 * {@link #driveSeedToCompletion} now <b>fail</b> when they exhaust their pass budget. The
 * copy-pasted versions fell out of the loop silently and let the test carry on against a view that
 * had never converged, so a refresh that stalled surfaced hundreds of lines later as an unexplained
 * row-content mismatch - or, if the stalled view happened to hold the right rows already, as a pass.
 */
public abstract class AbstractLiveViewTest extends AbstractCairoTest {

    // Longer than the 100ms FLUSH EVERY the tests declare, so one pass always crosses a flush
    // deadline rather than leaving the view waiting on the clock.
    protected static final long CLOCK_ADVANCE_MICROS = 250_000;
    // Past the default five-minute checkpoint duration cadence, so the next commit after the
    // clock moves this far seals a root at its newest row.
    protected static final long DURATION_CADENCE_ELAPSED_MICROS = 6 * 60 * 1_000_000L;
    // How a zero-row end-of-table head-miss rebuild derives the state at the view's new frontier:
    // its replay already holds it, it restores the newest root below the frontier and folds the
    // base rows above it, or it folds the base rows from the frontier's dependency floor up.
    // See assertZeroRowDepartureSealsTheFrontier.
    protected static final int FRONTIER_STATE_RESTORE = 1;
    protected static final int FRONTIER_STATE_SKIP = 0;
    protected static final int FRONTIER_STATE_WARM_UP = 2;
    // A filtered view whose one-minute RANGE frame lets a localized rebuild warm its state from
    // one minute below a correction. Under the default checkpoint cadence its roots are sparse,
    // so a correction of its newest rows prices that rebuild below a resume from the root under
    // them, and the rebuild runs to the end of the base table: a head-miss end-of-table splice.
    protected static final String HEAD_MISS_DEPARTURE_VIEW_SQL = "SELECT ts, sym, x, sum(x) OVER (PARTITION BY sym ORDER BY ts "
            + "RANGE BETWEEN '1' MINUTE PRECEDING AND CURRENT ROW) s FROM base WHERE x > 0";
    protected static final int REFRESH_QUIESCENCE_PASSES = 512;
    // The refresh-retry backoff LiveViewRefreshJob documents: after a faulting turn no worker
    // re-drives the view for the first wait, each consecutive faulting turn doubles it, and no wait
    // exceeds the cap. Mirrored here, rather than read from the job, so a change to the schedule
    // shows up as a failing expectation instead of passing silently.
    protected static final long REFRESH_RETRY_BACKOFF_BASE_MICROS = 100_000;
    protected static final long REFRESH_RETRY_BACKOFF_MAX_MICROS = 5_000_000;
    // How long a paced writer waits for the refresh driver's next tick before giving up on
    // it. Generous: it bounds a stalled driver, it does not pace anything itself.
    protected static final long REFRESH_TICK_WAIT_NANOS = 30_000_000_000L;
    // Bounds drainJobThroughRetryBackoff. A streak ends within this many waits under any budget the
    // tests set: the default count budget allows 5 faulting turns, and the 60s default duration
    // budget about 18 at the capped wait.
    protected static final int RETRY_BACKOFF_WAITS = 64;
    // The rows of the damaged ring index and ring value cases, one commit each: a row of 'a', then one of 'b' a second
    // later. The first commit alone sits on the base's first day. Every px is 1 modulo 3, so the sum of three of them
    // divides by 3 and both the variance and the covariance of a full ROWS frame are exact.
    protected static final String[] RING_INDEX_COMMITS = {
            "('2026-01-01T00:00:00.000000Z', 'a', 1.0, 2.0), ('2026-01-01T00:00:01.000000Z', 'b', 100.0, 7.0)",
            "('2026-01-02T00:00:00.000000Z', 'a', 4.0, 5.0), ('2026-01-02T00:00:01.000000Z', 'b', 130.0, 3.0)",
            "('2026-01-02T01:00:00.000000Z', 'a', 1.0, 0.0), ('2026-01-02T01:00:01.000000Z', 'b', 160.0, 1.0)",
            "('2026-01-02T02:00:00.000000Z', 'a', 7.0, 3.0), ('2026-01-02T02:00:01.000000Z', 'b', 100.0, 9.0)",
            "('2026-01-02T03:00:00.000000Z', 'a', 10.0, 6.0), ('2026-01-02T03:00:01.000000Z', 'b', 400.0, 2.0)",
            "('2026-01-02T04:00:00.000000Z', 'a', 4.0, 1.0), ('2026-01-02T04:00:01.000000Z', 'b', 130.0, 8.0)",
            "('2026-01-02T05:00:00.000000Z', 'a', 13.0, 4.0), ('2026-01-02T05:00:01.000000Z', 'b', 700.0, 4.0)",
            "('2026-01-02T06:00:00.000000Z', 'a', 1.0, 7.0), ('2026-01-02T06:00:01.000000Z', 'b', 100.0, 5.0)"
    };
    // The frame of the damaged ring index cases: a ring of two cells, addressed by the indexes 0 and 1.
    protected static final String RING_INDEX_FRAME = "PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW";
    protected static final int RING_INDEX_RING_SIZE = 2;
    // The frame of the damaged ring value cases. Over RING_INDEX_COMMITS it holds each second-day row and the one an
    // hour below it.
    protected static final String RING_VALUE_FRAME = "PARTITION BY sym ORDER BY ts RANGE BETWEEN '1' HOUR PRECEDING AND CURRENT ROW";
    // Enough passes for the slowest seed in the suite (the parquet base test, which used 2000
    // when the helper was still copy-pasted). The loop exits as soon as the view leaves the
    // SEEDING state, so a generous bound costs nothing on the tests that converge quickly.
    protected static final int SEED_COMPLETION_PASSES = 2000;
    // How long a test waits for a thread it started to reach a point or to finish; only a broken run waits it out.
    protected static final long THREAD_JOIN_MILLIS = 60_000;
    // The view of the tie-group cases, over the base createTieBase makes.
    protected static final String TIE_SELECT = "SELECT ts, sym, x, sum(x) OVER (PARTITION BY sym ORDER BY ts "
            + "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS v FROM base";
    // The timestamp most tie-group cases put their rows at.
    protected static final String TIE_TS = "2026-01-01T12:00:00.000000Z";
    // Hosted Windows CI agents run these suites about 15-20x slower than Linux/mac (measured
    // against build 280635: LiveViewConcurrencyTest 205s vs 9.5s, LiveViewCheckpointKeyedScanTest
    // 235s vs 15s). The soak tests are pure redundancy: each extra row only deepens race exposure,
    // and every soak checks its view against a full recompute oracle that holds at any volume.
    // isReducedWindowsLoad lets those tests keep their full depth on Linux/mac while taking a
    // lighter pass on Windows, where the depth is a time sink rather than cover. (Fuzz runs stay
    // at full count on every platform: their counts feed route-coverage assertions, so a shorter
    // run could leave a route unreached.)
    protected static final boolean isReducedWindowsLoad = Os.type == Os.WINDOWS;

    // What assertTierReadConsistent compared the routed read with.
    protected static final int TIER_READ_RECOMPUTE = 1;
    protected static final int TIER_READ_SKIPPED = 0;
    protected static final int TIER_READ_TABLE_ONLY = 2;
    // The designated timestamp's type of the base createTieBase made, which insertTieRows casts to.
    private String tieTimestampType = "TIMESTAMP";


    /**
     * Appends one {@code (ts, x)} row through a WalWriter without committing, so the caller
     * decides the commit mode. A plain INSERT cannot produce a REPLACE_RANGE commit; only the
     * WalWriter API can, so any test that needs one builds its rows this way. Assumes the base
     * table's second column is a LONG named x.
     */
    protected static void appendRow(WalWriter walWriter, long ts, long x) {
        TableWriter.Row row = walWriter.newRow(ts);
        row.putLong(1, x);
        row.append();
    }

    /**
     * Scales a soak redundancy count down on Windows (see {@link #isReducedWindowsLoad}),
     * never below {@code min}, and leaves it untouched on every other platform. Only pure
     * redundancy counts, such as the rows a soak churns, pass through here; a count a test
     * asserts against or a threshold it must cross never does.
     */
    protected static int reducedOnWindows(int full, int min) {
        return isReducedWindowsLoad ? Math.max(min, full / 2) : full;
    }

    /**
     * Waits for the refresh driver to complete one more tick than it had when called.
     * Bounded: a driver that has stopped ticking must fail the run loudly rather than
     * silently drop the paced writer's intended refresh/writer overlap. The caller runs on
     * a writer thread whose try/catch routes any throw into the shared errors queue, so a
     * timeout surfaces as a test failure instead of a vacuous pass (or a hang).
     */
    protected static void awaitRefreshTick(AtomicLong refreshTicks, ConcurrentLinkedQueue<Throwable> errors) {
        final long seen = refreshTicks.get();
        final long deadlineNanos = System.nanoTime() + REFRESH_TICK_WAIT_NANOS;
        while (refreshTicks.get() == seen && errors.isEmpty()) {
            if (System.nanoTime() >= deadlineNanos) {
                throw new AssertionError("refresh driver did not tick within "
                        + (REFRESH_TICK_WAIT_NANOS / 1_000_000_000L)
                        + "s; the paced writer lost its intended refresh/writer overlap");
            }
            Os.pause();
        }
    }

    /**
     * Releases the worker-thread-local scratch a test thread may have picked up, and the pairing every
     * hand-rolled thread in this package owes {@code assertMemoryLeak}. A production worker gets both
     * halves from {@code WorkerPool} on halt; a bare {@code new Thread(...)} gets neither, so its
     * {@code finally} has to run them itself.
     * <p>
     * {@link Path#clearThreadLocals()} alone is not enough. Any thread that drains the WAL queue can
     * land in {@code O3PartitionJob}, whose per-worker contexts hold native buffers of their own - a
     * composite plan's two {@link Path}s, its {@code PartitionGeometry} and its column-version views,
     * and the parquet merge context's native state. Those are freed by
     * {@code O3PartitionJob.THREAD_LOCAL_CLEANER}, and a thread that exits without it leaks them.
     * Harmless on a thread that never reached either context: both cleaners no-op when the
     * carrier-local was never set.
     */
    protected static void clearWorkerThreadLocals() {
        Path.clearThreadLocals();
        Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
    }

    /**
     * Runs the job until it reports no more work, up to a bounded burst. Unlike the two drive*
     * helpers this is not an await - the caller loops over it - so exhausting the bound is not a
     * failure.
     * <p>
     * It leaves the clock alone, so a view backing off after a faulting turn stays put: a caller
     * that means to drive such a view on uses {@link #drainJobThroughRetryBackoff}.
     */
    protected static boolean drainJob(Job job) {
        boolean any = false;
        for (int i = 0; i < 64 && job.run(); i++) {
            any = true;
        }
        return any;
    }

    /**
     * {@link #drainJob} that does not stop at a refresh-retry backoff: whenever the burst ends with
     * a view waiting out the backoff a faulting turn armed, it moves the simulated clock to that
     * view's deadline and drains again. So a fault that clears ends with the view refreshed, and one
     * that does not ends with the view invalidated once a flush-retry budget runs out, as a worker
     * would leave it; nothing else moves the clock. Fails if the waits do not end within
     * {@link #RETRY_BACKOFF_WAITS}.
     */
    protected static boolean drainJobThroughRetryBackoff(Job job) {
        boolean any = drainJob(job);
        for (int i = 0; i < RETRY_BACKOFF_WAITS; i++) {
            final long retryUs = nextRefreshRetryMicros();
            if (retryUs == Numbers.LONG_NULL) {
                return any;
            }
            setCurrentMicros(retryUs);
            any |= drainJob(job);
        }
        Assert.fail("live view refresh still backing off after " + RETRY_BACKOFF_WAITS + " waits");
        return any;
    }

    /**
     * The earliest refresh-retry deadline still ahead of the engine's clock among the registered
     * views that can refresh, or {@link Numbers#LONG_NULL} when none is backing off after a
     * faulting turn. A deadline the clock already passed is not a wait: the view is due, and
     * whether the job drives it is the job's answer.
     */
    protected static long nextRefreshRetryMicros() {
        final ObjList<LiveViewInstance> views = new ObjList<>();
        engine.getLiveViewRegistry().getViews(views);
        final long nowUs = engine.getConfiguration().getMicrosecondClock().getTicks();
        long nextUs = Numbers.LONG_NULL;
        for (int i = 0, n = views.size(); i < n; i++) {
            final LiveViewInstance instance = views.getQuick(i);
            if (instance.isStub() || instance.isDropped() || instance.isInvalid()) {
                continue;
            }
            final long retryUs = instance.getRefreshRetryNotBeforeUs();
            if (retryUs != Numbers.LONG_NULL && retryUs > nowUs && (nextUs == Numbers.LONG_NULL || retryUs < nextUs)) {
                nextUs = retryUs;
            }
        }
        return nextUs;
    }

    /**
     * How long after the first faulting turn of a streak its {@code turn}-th (counted from 1) runs,
     * when every turn runs at the deadline the one before it armed.
     */
    protected static long refreshRetryStreakMicros(int turn) {
        long offsetUs = 0;
        for (int i = 0; i < turn - 1; i++) {
            offsetUs += Math.min(REFRESH_RETRY_BACKOFF_MAX_MICROS, REFRESH_RETRY_BACKOFF_BASE_MICROS << Math.min(i, 32));
        }
        return offsetUs;
    }

    /**
     * How many faulting turns a streak charged to the duration budget alone runs, each at the
     * deadline the one before it armed, before the budget of {@code maxDurationMicros} runs out:
     * the turn that finds the budget spent is the last.
     */
    protected static int refreshRetryTurnsUntilDurationExhausts(long maxDurationMicros) {
        int turn = 1;
        while (refreshRetryStreakMicros(turn) < maxDurationMicros) {
            turn++;
        }
        return turn;
    }

    /**
     * Confirms {@code SELECT * FROM viewName} routes through the in-memory tier (Mode B), not
     * disk-only: opens the inner {@link LiveViewRecordCursor}, drains it, and asserts the fence
     * engaged and the tier served rows. Single-threaded, after quiescence.
     */
    protected static void assertModeBEngaged(String viewName) throws SqlException {
        try (RecordCursorFactory factory = select("SELECT * FROM " + viewName)) {
            final RecordCursorFactory lvFactory = liveViewFactoryOf(factory);
            try (LiveViewRecordCursor cursor = (LiveViewRecordCursor) lvFactory.getCursor(sqlExecutionContext)) {
                println(lvFactory.getMetadata(), cursor, new StringSink());
                Assert.assertTrue("read-back must route through Mode B", cursor.isRoutingEligible());
                Assert.assertTrue("Mode B must serve in-mem rows", cursor.inMemRowsServed() > 0);
            }
        }
    }

    /**
     * Runs {@code sql} with the tier on (Mode B) and again with the fence forced off
     * (disk-only, see {@link #printDiskOnly}), and asserts the two outputs are byte-identical.
     * Mirrors the differential oracle in {@code LiveViewInMemReadTest}; single-threaded only.
     */
    protected static void assertModeBMatchesDiskOnly(String viewName, String sql) throws SqlException {
        final StringSink modeB = new StringSink();
        printSql(sql, modeB);
        final StringSink diskOnly = new StringSink();
        printDiskOnly(viewName, sql, diskOnly);
        Assert.assertEquals("Mode B vs disk-only mismatch for: " + sql, diskOnly.toString(), modeB.toString());
    }

    /**
     * Asserts the view's SYMBOL column {@code keyColumn} names each row by one label only. A
     * filter on the symbol resolves a label to an id through the view's own symbol table, a
     * filter on its text compares labels, and a grouped count keys on the id, so all three
     * agree unless the table lists one label under two ids, or an id the rows carry under no
     * label. Needs no recompute, so it holds at any point a reader can open the view, an
     * un-flushed lead or a recovery's discarded ids included.
     *
     * @param keys every label the run's rows carry, NULL aside
     */
    /**
     * Asserts that {@code instance}'s restart recovery restored its window state from a published
     * timeline root, and that nothing rebuilt or reset on the way there. Static so a test that
     * runs a real server, and so reaches the instance through that server's engine, asserts the
     * same witness.
     * <p>
     * {@code isCheckpointRestoreSucceeded()} alone cannot carry this assertion. Both restart routes
     * report it: {@code tryRestoreFromTimeline} falls through to the applied-base rebuild on every
     * restore failure a retry would meet again, and the rebuild recomputes the whole window,
     * produces correct rows, faults no refresh cycle and fails no seal. A recompute oracle, the
     * fault count and the seal-failure count are all green over that fallback, so a test that
     * asserts only the flag proves the view has state - not that the roots it published are the
     * state it came back on.
     */
    protected static void assertRestoredFromTimeline(String viewName, LiveViewInstance instance) {
        assertRestoreRoute(viewName, LiveViewCheckpointRecoveryPhase.ROUTE_TIMELINE_RESTORE, instance);
        Assert.assertEquals(
                "live view '" + viewName + "' restored, but only after rebuilding from the applied base first",
                0L,
                instance.getCheckpointRebuildAttempts()
        );
        Assert.assertEquals(
                "live view '" + viewName + "' restored, but retired the timeline it restored from;"
                        + " the roots the previous process published are gone",
                0L,
                instance.getCheckpointTimelineResets()
        );
        Assert.assertTrue(
                "live view '" + viewName + "' restored without naming the root it came back on",
                instance.getCheckpointRestoreCheckpointId() != Numbers.LONG_NULL
                        && instance.getCheckpointRestoreGeneration() != Numbers.LONG_NULL
        );
    }

    protected static void assertSymbolLabelsConsistent(String viewName, String keyColumn, ObjList<String> keys) throws SqlException {
        final StringSink bySymbol = new StringSink();
        final StringSink byText = new StringSink();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final String key = keys.getQuick(i);
            bySymbol.clear();
            byText.clear();
            printSql("SELECT count() FROM " + viewName + " WHERE " + keyColumn + " = '" + key + "'", bySymbol);
            printSql("SELECT count() FROM " + viewName + " WHERE " + keyColumn + "::varchar = '" + key + "'", byText);
            TestUtils.assertEquals("view '" + viewName + "' filters key '" + key + "' by id unlike by label", byText, bySymbol);
        }
        bySymbol.clear();
        byText.clear();
        printSql("SELECT count() FROM " + viewName + " WHERE " + keyColumn + " IS NULL", bySymbol);
        printSql("SELECT count() FROM " + viewName + " WHERE " + keyColumn + "::varchar IS NULL", byText);
        TestUtils.assertEquals("view '" + viewName + "' filters the NULL key by id unlike by label", byText, bySymbol);
        bySymbol.clear();
        byText.clear();
        printSql("SELECT " + keyColumn + ", count() FROM " + viewName + " ORDER BY 1", bySymbol);
        printSql("SELECT " + keyColumn + "::varchar " + keyColumn + ", count() FROM " + viewName + " ORDER BY 1", byText);
        TestUtils.assertEquals("view '" + viewName + "' groups its key by id unlike by label", byText, bySymbol);
    }

    /**
     * Asserts what a read through the view's in-memory tier returns, at any point of a run: an
     * un-flushed lead resident, a repair parked, a view WAL block committed but not applied.
     * Returns which of the checks below ran.
     * <ul>
     *     <li>While the view's WAL holds a block its table has not applied, reads stay on the
     *     table as it stands, so the routed read must equal the forced disk-only read
     *     ({@link #TIER_READ_TABLE_ONLY}). A read that served a lead on top of the table
     *     without the pending block's rows equals neither that nor the recompute.</li>
     *     <li>Once the view has refreshed every commit the base applied, with no repair parked
     *     and no retry pending, the routed read - the table plus any un-flushed lead - must
     *     already equal the recompute ({@link #TIER_READ_RECOMPUTE}).</li>
     *     <li>Otherwise the view stands at a base commit the test cannot recompute, and nothing
     *     is checked ({@link #TIER_READ_SKIPPED}). So is a view with no tier, whose un-flushed
     *     rows no reader sees.</li>
     * </ul>
     *
     * @param orderBy an ORDER BY list naming every output column, so tied rows sort alike
     */
    protected static int assertTierReadConsistent(
            String viewName,
            String baseName,
            String oracleSql,
            String orderBy
    ) throws SqlException {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
        Assert.assertNotNull("live view '" + viewName + "' is not registered", instance);
        if (instance.getInMemoryTier() == null || instance.isInvalid()) {
            return TIER_READ_SKIPPED;
        }
        final String viewRead = "(" + viewName + ") ORDER BY " + orderBy;
        final TableToken viewToken = instance.getLiveViewToken();
        final long viewWalTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
        final long viewAppliedTxn = engine.getTableSequencerAPI().getTxnTracker(viewToken).getWriterTxn();
        if (viewWalTxn > viewAppliedTxn) {
            final StringSink routed = new StringSink();
            printSql(viewRead, routed);
            final StringSink tableOnly = new StringSink();
            printDiskOnly(viewName, viewRead, tableOnly);
            TestUtils.assertEquals(
                    "view '" + viewName + "' served a read past a WAL block its table has not applied [viewWalTxn="
                            + viewWalTxn + ", viewAppliedTxn=" + viewAppliedTxn + ']',
                    tableOnly,
                    routed
            );
            return TIER_READ_TABLE_ONLY;
        }
        final long baseSeqTxn;
        try (TableReader reader = getReader(baseName)) {
            baseSeqTxn = reader.getSeqTxn();
        }
        if (instance.getRefreshReachedSeqTxn() != baseSeqTxn
                || instance.getSuspendedRepair() != null
                || instance.getRefreshRetryNotBeforeUs() != Numbers.LONG_NULL) {
            return TIER_READ_SKIPPED;
        }
        try {
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, "(" + oracleSql + ") ORDER BY " + orderBy, viewRead, LOG, true);
        } catch (AssertionError e) {
            throw new AssertionError("view '" + viewName + "' read through its tier at base seqTxn " + baseSeqTxn
                    + " [leadRows=" + instance.getLeadRowCount()
                    + ", lastProcessedSeqTxn=" + instance.getLastProcessedSeqTxn() + "]: " + e.getMessage(), e);
        }
        return TIER_READ_RECOMPUTE;
    }

    /**
     * Asserts the view's table holds its row at {@code timestamp} in a composite partition, at a
     * file row at or past the partition's live row count. A walk of the partition's file rows
     * {@code [0, liveRows)} never reaches such a row; only a walk of the partition's pieces does.
     * A case that covers the piece walk asserts this premise first, so a change to where the
     * writer lays out pieces cannot leave the case passing without reaching the row.
     */
    protected static void assertViewRowPastLiveFilePrefix(String viewName, String timestamp) {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
        Assert.assertNotNull("live view '" + viewName + "' is not registered", instance);
        final long rowTimestamp = ts(timestamp);
        try (TableReader reader = engine.getReader(instance.getLiveViewToken())) {
            final int partitionIndex = reader.getPartitionIndexByTimestamp(rowTimestamp);
            Assert.assertTrue("the view's table holds no partition for " + timestamp, partitionIndex > -1);
            Assert.assertTrue(
                    "the view's partition holding " + timestamp + " must be composite",
                    reader.getTxFile().isPartitionComposite(partitionIndex)
            );
            final long liveRows = reader.openPartition(partitionIndex);
            final MemoryCR timestamps = reader.getColumn(TableReader.getPrimaryColumnIndex(
                    reader.getColumnBase(partitionIndex),
                    reader.getMetadata().getTimestampIndex()
            ));
            final PartitionGeometry geometry = reader.getGeometry();
            for (int piece = 0, n = geometry.getPieceCount(partitionIndex); piece < n; piece++) {
                final long rowLo = geometry.getPieceRowOffset(partitionIndex, piece);
                final long rowHi = rowLo + geometry.getPieceRowCount(partitionIndex, piece);
                for (long row = rowLo; row < rowHi; row++) {
                    if (timestamps.getLong(row << 3) == rowTimestamp) {
                        Assert.assertTrue(
                                "the view's row at " + timestamp + " sits at file row " + row
                                        + ", inside the partition's first " + liveRows + " file rows",
                                row >= liveRows
                        );
                        return;
                    }
                }
            }
            Assert.fail("the view's table holds no live row at " + timestamp);
        }
    }

    /**
     * Asserts a keyed {@code WINDOW JOIN} from the view onto its base returns what the same
     * join from a plain table copy of the view returns, on the sync and the parallel plan,
     * each with the JIT filter on and off. The join maps each base key to the view's key for
     * it through the view's symbol table, so a table that lists a label under an id no row
     * carries leaves rows without a match - NULL aggregates - where the copy, with a symbol
     * table of its own, matches them.
     */
    protected static void assertViewWindowJoinMatchesCopy(
            String viewName,
            String baseName,
            String keyColumn,
            String baseValueColumn,
            String filter
    ) throws SqlException {
        final String copyName = viewName + "_wj_copy";
        execute("DROP TABLE IF EXISTS " + copyName);
        execute("CREATE TABLE " + copyName + " AS (SELECT * FROM " + viewName + ") TIMESTAMP(ts) PARTITION BY DAY");
        final boolean wasParallel = sqlExecutionContext.isParallelWindowJoinEnabled();
        final int jitMode = sqlExecutionContext.getJitMode();
        try {
            for (int mode = 0; mode < 4; mode++) {
                sqlExecutionContext.setParallelWindowJoinEnabled((mode & 1) != 0);
                sqlExecutionContext.setJitMode((mode & 2) != 0 ? SqlJitMode.JIT_MODE_DISABLED : SqlJitMode.JIT_MODE_ENABLED);
                try {
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            windowJoinSql(copyName, baseName, keyColumn, baseValueColumn, filter),
                            windowJoinSql(viewName, baseName, keyColumn, baseValueColumn, filter),
                            LOG,
                            true
                    );
                } catch (AssertionError e) {
                    throw new AssertionError("WINDOW JOIN from view '" + viewName + "' differs from its copy [parallel="
                            + ((mode & 1) != 0) + ", jit=" + ((mode & 2) == 0) + "]: " + e.getMessage(), e);
                }
            }
        } finally {
            sqlExecutionContext.setParallelWindowJoinEnabled(wasParallel);
            sqlExecutionContext.setJitMode(jitMode);
            execute("DROP TABLE " + copyName);
        }
    }

    /**
     * Prints {@code sql} with the seqTxn fence forced off - both slot stamps moved to a value
     * the disk reader never reports - so the view's reads fall back to the disk-only path and
     * serve its table as it stands. Restores the stamps afterwards; single-threaded only.
     */
    protected static void printDiskOnly(String viewName, String sql, StringSink sink) throws SqlException {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
        Assert.assertNotNull("live view '" + viewName + "' is not registered", instance);
        final LiveViewInMemoryTier tier = instance.getInMemoryTier();
        Assert.assertNotNull("live view '" + viewName + "' has no in-memory tier", tier);
        final long s0 = tier.getSlot(0).lvSeqTxn();
        final long s1 = tier.getSlot(1).lvSeqTxn();
        tier.getSlot(0).setLvSeqTxn(fenceMismatch(s0));
        tier.getSlot(1).setLvSeqTxn(fenceMismatch(s1));
        try {
            printSql(sql, sink);
        } finally {
            tier.getSlot(0).setLvSeqTxn(s0);
            tier.getSlot(1).setLvSeqTxn(s1);
        }
    }

    /**
     * Spins until the checkpoint agent blocks on the view's monitor, which the caller holds. The agent publishes
     * the freeze intent before it waits for the refresh latch, and {@code startCheckpoint} enters the monitor only
     * once it holds the latch, so from here on every free that CASes the latch loses until the caller lets the
     * monitor go.
     */
    protected static void awaitAgentBlockedHoldingTheLatch(Thread agent, LiveViewInstance instance) {
        final long deadlineNanos = System.nanoTime() + THREAD_JOIN_MILLIS * 1_000_000L;
        while (!(instance.isFreezeArmed() && agent.getState() == Thread.State.BLOCKED)) {
            if (agent.getState() == Thread.State.TERMINATED || System.nanoTime() > deadlineNanos) {
                Assert.fail("the checkpoint agent never blocked holding the refresh latch [state=" + agent.getState() + ']');
            }
            Os.pause();
        }
    }

    /**
     * Waits until {@code instance} has been marked dropped, then returns. This is the deterministic
     * fence a concurrent {@code engine.dropLiveView} crosses: {@code markDroppedAndAwaitCheckpoint}
     * publishes {@code dropped = true} (a volatile) BEFORE it commits to its blocking branch - the
     * {@code waitForUnfrozen} park under a checkpoint freeze, or the {@code fenceRefresh} spin behind
     * a held refresh latch. Keying off the view's own published drop state - rather than probing the
     * dropper thread's stack for a private method name - makes the fence immune to method renames,
     * JIT frame materialization and scheduling; the {@code deadlineNanos} guard is only a safety net,
     * never the load-bearing timing. Once this returns the dropper cannot complete the drop until the
     * blocker (freeze / latch) is released, so callers may assert the drop is still in progress.
     */
    protected static void awaitDropped(LiveViewInstance instance, long timeoutMs) {
        final long deadlineNanos = System.nanoTime() + timeoutMs * 1_000_000L;
        while (!instance.isDropped()) {
            if (System.nanoTime() >= deadlineNanos) {
                Assert.fail("live view was never marked dropped within " + timeoutMs + "ms");
            }
            Os.pause();
        }
    }

    /**
     * Spins until the thread parks on a monitor's {@code wait()}: a checkpoint freeze's {@code waitForUnfrozen()} in
     * the tests that call it.
     */
    protected static void awaitWaiting(Thread thread) {
        final long deadlineNanos = System.nanoTime() + THREAD_JOIN_MILLIS * 1_000_000L;
        while (thread.getState() != Thread.State.WAITING) {
            if (thread.getState() == Thread.State.TERMINATED || System.nanoTime() > deadlineNanos) {
                Assert.fail(thread.getName() + " never parked [state=" + thread.getState() + ']');
            }
            Os.pause();
        }
    }

    /**
     * Is the thread blocked entering the monitor of the object?
     */
    protected static boolean isBlockedOn(Thread thread, Object monitor) {
        if (thread.getState() != Thread.State.BLOCKED) {
            return false;
        }
        final ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
        if (info == null) {
            return false;
        }
        final LockInfo lock = info.getLockInfo();
        return lock != null && lock.getIdentityHashCode() == System.identityHashCode(monitor);
    }

    /**
     * Joins a thread a test started, whose body records what it threw in {@code error}, and fails when the
     * thread is still running after {@link #THREAD_JOIN_MILLIS} or threw.
     */
    protected static void joinWithoutError(Thread thread, AtomicReference<Throwable> error) throws InterruptedException {
        thread.join(THREAD_JOIN_MILLIS);
        Assert.assertFalse(thread.getName() + " must complete", thread.isAlive());
        if (error.get() != null) {
            throw new AssertionError(thread.getName() + " failed", error.get());
        }
    }

    /**
     * A thread, not started yet, that runs {@code startCheckpoint} on the view, as {@code DatabaseCheckpointAgent}
     * does for CHECKPOINT CREATE, and records whether it published the freeze in {@code isFrozen} and what it
     * threw in {@code error}.
     */
    protected static Thread newCheckpointAgentThread(
            LiveViewInstance instance,
            AtomicBoolean isFrozen,
            AtomicReference<Throwable> error
    ) {
        return new Thread(() -> {
            try {
                isFrozen.set(instance.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
            } catch (Throwable th) {
                error.set(th);
            } finally {
                clearWorkerThreadLocals();
            }
        }, "lv-checkpoint-agent");
    }

    /**
     * Starts a thread named {@code name} that runs {@code body} and records what it threw in {@code error}, for
     * {@link #joinWithoutError} to report.
     */
    protected static Thread startThread(String name, AtomicReference<Throwable> error, Runnable body) {
        final Thread thread = new Thread(() -> {
            try {
                body.run();
            } catch (Throwable th) {
                error.set(th);
            } finally {
                clearWorkerThreadLocals();
            }
        }, name);
        thread.start();
        return thread;
    }

    /**
     * One WAL segment per base commit, so the count {@link #purgeBaseWalAndCountSegments} returns
     * reads the purge floor, and a purge job that runs whenever that helper drives it.
     */
    protected static void configureWalPurge() {
        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 1);
        // WalPurgeJob is interval-gated off the simulated clock.
        setProperty(PropertyKey.CAIRO_WAL_PURGE_INTERVAL, 0);
    }

    /**
     * Runs the purge job over the table {@code base} with every hold but the views' lifted, and
     * returns the WAL segments its WAL directories still hold.
     */
    protected static long purgeBaseWalAndCountSegments() {
        return purgeBaseWalAndCountSegments("base");
    }

    /**
     * Runs the purge job over the table {@code baseTableName} with every hold but the views' lifted,
     * and returns the WAL segments its WAL directories still hold.
     */
    protected static long purgeBaseWalAndCountSegments(String baseTableName) {
        releaseSavePointHolds(baseTableName);
        engine.releaseInactive();
        setCurrentMicros(currentMicros + 60_000_000L);
        try (WalPurgeJob purgeJob = new WalPurgeJob(engine)) {
            purgeJob.drain(0);
        }
        final File tableDir = new File(engine.getConfiguration().getDbRoot(), engine.verifyTableName(baseTableName).getDirName());
        final File[] walDirs = tableDir.listFiles(f -> f.isDirectory() && f.getName().startsWith(WalUtils.WAL_NAME_BASE));
        if (walDirs == null) {
            return 0;
        }
        long segments = 0;
        for (File walDir : walDirs) {
            final File[] segmentDirs = walDir.listFiles(File::isDirectory);
            if (segmentDirs != null) {
                segments += segmentDirs.length;
            }
        }
        return segments;
    }

    /**
     * The refresh job's checkpoint timeline writer, for the tests that read what a seal or a
     * repair left behind in it.
     */
    protected static LiveViewCheckpointTimelineStoreWriter checkpointTimelineStoreWriter(LiveViewRefreshJob job) {
        final LiveViewCheckpointTimelineStoreWriter writer = job.getCheckpointTimelineStoreWriterForTest();
        Assert.assertNotNull("the job must have sealed through its timeline writer", writer);
        return writer;
    }

    /**
     * Asserts every repair root {@code instance} tracks is one of the two newest roots of its
     * published timeline: the store writer removes the second-newest root only when it is one,
     * so a tracked id below them would never go, and one the timeline does not hold names a root
     * of another history.
     */
    protected static void assertRepairRootsAmongTheTwoNewest(LiveViewInstance instance) {
        final LongList repairRootIds = instance.getCheckpointRepairRootIds();
        if (repairRootIds.size() == 0) {
            return;
        }
        final LongList ids = checkpointTimelineIds(instance);
        final int n = ids.size();
        for (int i = 0, m = repairRootIds.size(); i < m; i++) {
            final long id = repairRootIds.getQuick(i);
            Assert.assertTrue(
                    "live view '" + instance.getDefinition().getViewName() + "' tracks repair root " + id
                            + ", which is not one of the two newest roots of " + ids,
                    (n > 0 && ids.getQuick(n - 1) == id) || (n > 1 && ids.getQuick(n - 2) == id)
            );
        }
    }

    /**
     * The checkpoint ids of {@code instance}'s published timeline, in key order.
     */
    protected static LongList checkpointTimelineIds(LiveViewInstance instance) {
        final LongList ids = new LongList();
        try (
                Path dir = checkpointsDir(instance);
                LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration);
                LiveViewCheckpointTimelineReader reader = new LiveViewCheckpointTimelineReader(configuration)
        ) {
            store.of(dir);
            reader.of(dir);
            try (LiveViewCheckpointGenerationPin pin = store.pin()) {
                reader.iterateAll(pin.getTimelineRootRef(), entry -> ids.add(entry.checkpointId));
            }
        }
        return ids;
    }

    /**
     * The test hooks installed on {@code job}, installing them first if the job runs none.
     */
    protected static LiveViewTestRefreshHooks hooks(LiveViewRefreshJob job) {
        return LiveViewTestRefreshHooks.install(job);
    }

    /**
     * Allocates past what {@code tracker}, a view's, has left of its refresh memory limit, which
     * takes back the memory of the checkpoint a rebuild has staged. Returns whether the allocation
     * fit: it does not when that checkpoint holds no memory, and no allocation is made when none is
     * staged.
     */
    protected static boolean reclaimRefreshMemory(MemoryTracker tracker) {
        if (tracker.getReclaimerCount() == 0) {
            return false;
        }
        final long used = tracker.getUsed();
        final long size = tracker.getLimit() - used + 1;
        final long address;
        try {
            address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT, tracker);
        } catch (CairoException e) {
            // A checkpoint stores only the finite values of a RANGE frame, so one whose rows are all NULL in the
            // view's arguments has no page to give back, and this allocation alone fails. A checkpoint that gave
            // memory back must have made room for it.
            if (!e.isOutOfMemory() || tracker.getUsed() != used) {
                throw e;
            }
            return false;
        }
        Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT, tracker);
        return true;
    }

    /**
     * The view rows the head-miss departure fixture leaves: when {@code isDayRowKept}, the row
     * {@code 2025-12-31T23:55 a 0.5} that the base may since have lost, then a row of {@code a}
     * a minute from {@code 2026-01-01T00:00} to {@code 00:lastMinute}, each of {@code x = 1.0}.
     * The one-minute frame of each holds itself and the row a minute below it, and the 23:55 row
     * sits five minutes under the first: {@code s} is 1.0 at 00:00 and 2.0 above it.
     */
    protected static String headMissDepartureRows(boolean isDayRowKept, int lastMinute) {
        final StringSink sink = new StringSink();
        sink.put("ts\tsym\tx\ts\n");
        if (isDayRowKept) {
            sink.put("2025-12-31T23:55:00.000000Z\ta\t0.5\t0.5\n");
        }
        for (int minute = 0; minute <= lastMinute; minute++) {
            sink.put("2026-01-01T00:").put(minute < 10 ? "0" : "").put(minute).put(":00.000000Z\ta\t1.0\t")
                    .put(minute == 0 ? "1.0" : "2.0").put('\n');
        }
        return sink.toString();
    }

    /**
     * Repairs the head-miss executor published on {@code job}: every route but the two resumes
     * from a sealed anchor.
     */
    protected static long countHeadMissRepairs(LiveViewRefreshJob job) {
        long repairs = 0;
        for (int route = 0; route < LiveViewCheckpointRepairRoute.ROUTE_COUNT; route++) {
            if (route != LiveViewCheckpointRepairRoute.ROUTE_RESUME_FROM_ANCHOR
                    && route != LiveViewCheckpointRepairRoute.ROUTE_KEYED_RESUME_FROM_ANCHOR) {
                repairs += job.getStatsForTest().getRouteCount(route);
            }
        }
        return repairs;
    }

    /**
     * Rows of {@code a}, one a minute from {@code 2026-01-01T00:fromMinute} to
     * {@code 00:toMinute}, each holding {@code x}, as the VALUES list of one INSERT.
     */
    protected static String minuteRowsOfA(int fromMinute, int toMinute, String x) {
        final StringSink sink = new StringSink();
        for (int minute = fromMinute; minute <= toMinute; minute++) {
            if (minute > fromMinute) {
                sink.put(", ");
            }
            sink.put("('2026-01-01T00:").put(minute < 10 ? "0" : "").put(minute).put(":00.000000Z', 'a', ").put(x).put(')');
        }
        return sink.toString();
    }

    /**
     * Every catalogued segment the selected generation still references must have its file,
     * whichever directory its kind puts it in. This is the assertion a reference count that
     * retired one page too early fails.
     */
    protected static void assertCatalogueMatchesDisk(LiveViewInstance instance) {
        final Set<Long> metaFiles = metaSegmentIds(instance);
        try (
                Path dir = checkpointsDir(instance);
                LiveViewCheckpointMetaStore metaStore = new LiveViewCheckpointMetaStore(configuration)
        ) {
            metaStore.of(dir);
            Assert.assertTrue("the generation must be readable", metaStore.isValid());
            try (
                    LiveViewCheckpointGenerationPin pin = metaStore.pin();
                    LiveViewCheckpointSegmentDirectoryReader directory =
                            new LiveViewCheckpointSegmentDirectoryReader(configuration)
            ) {
                directory.of(dir, pin.getSegmentDirectoryRootRef());
                final List<String> missing = new ArrayList<>();
                directory.iterateAll(entry -> {
                    if (entry.referenceCount <= 0) {
                        return;
                    }
                    final boolean exists = entry.isMetadata()
                            ? metaFiles.contains(entry.segmentId)
                            : dataSegmentFileExists(instance, entry.segmentId);
                    if (!exists) {
                        missing.add((entry.isMetadata() ? "m." : "d.") + entry.segmentId);
                    }
                });
                Assert.assertEquals(
                        "the selected generation references unlinked segments " + missing,
                        0,
                        missing.size()
                );
                // The root the superblock names is the one page nothing may have
                // reclaimed; a pending directory segment is not catalogued at all,
                // so the check above cannot speak for it.
                final long pending = metaStore.getSuperblock().pendingDirectorySegmentId;
                if (pending != Numbers.LONG_NULL) {
                    Assert.assertTrue(
                            "the unregistered directory segment must survive, segmentId=" + pending,
                            metaFiles.contains(pending)
                    );
                }
            }
        }
    }

    /**
     * The catalogued segment ids of the selected generation, whatever their kind.
     */
    protected static Set<Long> catalogue(LiveViewInstance instance) {
        final Set<Long> ids = new HashSet<>();
        try (
                Path dir = checkpointsDir(instance);
                LiveViewCheckpointMetaStore metaStore = new LiveViewCheckpointMetaStore(configuration)
        ) {
            metaStore.of(dir);
            try (
                    LiveViewCheckpointGenerationPin pin = metaStore.pin();
                    LiveViewCheckpointSegmentDirectoryReader directory =
                            new LiveViewCheckpointSegmentDirectoryReader(configuration)
            ) {
                directory.of(dir, pin.getSegmentDirectoryRootRef());
                directory.iterateAll(entry -> ids.add(entry.segmentId));
            }
        }
        return ids;
    }

    /**
     * The number of entries the selected generation's segment catalogue holds.
     */
    protected static long catalogueSize(LiveViewInstance instance) {
        try (
                Path dir = checkpointsDir(instance);
                LiveViewCheckpointMetaStore metaStore = new LiveViewCheckpointMetaStore(configuration)
        ) {
            metaStore.of(dir);
            try (
                    LiveViewCheckpointGenerationPin pin = metaStore.pin();
                    LiveViewCheckpointSegmentDirectoryReader directory = new LiveViewCheckpointSegmentDirectoryReader(configuration)
            ) {
                directory.of(dir, pin.getSegmentDirectoryRootRef());
                return directory.size();
            }
        }
    }

    /**
     * The files under the view's checkpoint directory, counted through every subdirectory.
     */
    protected static int checkpointFileCount(LiveViewInstance instance) {
        return countFiles(new File(
                new File(configuration.getDbRoot(), instance.getLiveViewToken().getDirName()),
                LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME
        ));
    }

    protected static boolean dataSegmentFileExists(LiveViewInstance instance, long segmentId) {
        try (Path checkpointsDir = checkpointsDir(instance); Path path = new Path()) {
            LiveViewCheckpointLayout.dataSegmentPath(path, checkpointsDir, segmentId);
            return configuration.getFilesFacade().exists(path.$());
        }
    }

    /**
     * Catalogued segments with no file on disk. Every one is dead weight: a sweep
     * has already unlinked what the entry names, so nothing can ever read it and
     * no count decides anything about it.
     */
    protected static Set<Long> deadCatalogueEntries(LiveViewInstance instance) {
        final Set<Long> metaFiles = metaSegmentIds(instance);
        final Set<Long> dead = new HashSet<>();
        try (
                Path dir = checkpointsDir(instance);
                LiveViewCheckpointMetaStore metaStore = new LiveViewCheckpointMetaStore(configuration)
        ) {
            metaStore.of(dir);
            Assert.assertTrue("the generation must be readable", metaStore.isValid());
            try (
                    LiveViewCheckpointGenerationPin pin = metaStore.pin();
                    LiveViewCheckpointSegmentDirectoryReader directory =
                            new LiveViewCheckpointSegmentDirectoryReader(configuration)
            ) {
                directory.of(dir, pin.getSegmentDirectoryRootRef());
                directory.iterateAll(entry -> {
                    final boolean exists = entry.isMetadata()
                            ? metaFiles.contains(entry.segmentId)
                            : dataSegmentFileExists(instance, entry.segmentId);
                    if (!exists) {
                        dead.add(entry.segmentId);
                    }
                });
            }
        }
        return dead;
    }

    /**
     * The metadata segment ids with a final-name file on disk. A purge unlinks the
     * file but leaves the catalogue entry, so on-disk presence is the reclaim test.
     */
    protected static Set<Long> metaSegmentIds(LiveViewInstance instance) {
        final Set<Long> ids = new HashSet<>();
        try (Path checkpointsDir = checkpointsDir(instance); Path metaDir = new Path()) {
            LiveViewCheckpointLayout.metaDirPath(metaDir, checkpointsDir);
            final String[] names = new File(metaDir.toString()).list();
            if (names != null) {
                for (String name : names) {
                    if (name.endsWith(LiveViewCheckpointLayout.TMP_SUFFIX)
                            || !Chars.startsWith(name, LiveViewCheckpointLayout.META_SEGMENT_PREFIX)) {
                        continue;
                    }
                    try {
                        ids.add(Long.parseLong(name.substring(LiveViewCheckpointLayout.META_SEGMENT_PREFIX.length())));
                    } catch (NumberFormatException ignore) {
                        // A name that is not m.<number> is not a segment we track.
                    }
                }
            }
        }
        return ids;
    }

    /**
     * Overwrites a word of the first state page of {@code key}, which for a function that keeps its whole state in one
     * page is that state. See {@link #overwriteCheckpointStateWord(LiveViewInstance, long, int, String, int, int, long)}.
     */
    protected static long overwriteCheckpointStateWord(
            LiveViewInstance instance,
            long belowTs,
            int functionIndex,
            String key,
            int word,
            long bits
    ) throws IOException {
        return overwriteCheckpointStateWord(instance, belowTs, functionIndex, key, 0, word, bits);
    }

    /**
     * Overwrites one 8-byte word of a state page {@code key} holds in the newest root below {@code belowTs}, the way
     * silent storage corruption would: the data segment keeps its length, and it carries no checksum. Other roots share
     * the page for as long as the partition gets no rows, and a long ring's older chunks for longer.
     * {@code functionIndex} counts the view's window functions in the order a restore reads them. A root's partition map
     * walks its keys in the byte order of their encoding, so of the keys 'a', 'b' and 'c' a restore reads 'a' first and
     * 'c' last. The page must be stored raw: in an encoded one the word is not a value of the state.
     *
     * @param page the page's index in the partition's entry, see {@link #ringValuePage(int)} for a ring's
     * @return the word's value before the overwrite
     */
    protected static long overwriteCheckpointStateWord(
            LiveViewInstance instance,
            long belowTs,
            int functionIndex,
            String key,
            int page,
            int word,
            long bits
    ) throws IOException {
        final WindowFunction windowFunction = unwrapWindowFunctions(instance).getQuick(functionIndex);
        final long[] pageSite = {-1, -1};
        try (
                Path dir = checkpointsDir(instance);
                Path segment = new Path();
                LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration);
                LiveViewCheckpointTimelineReader timeline = new LiveViewCheckpointTimelineReader(configuration);
                LiveViewCheckpointRoot root = new LiveViewCheckpointRoot(configuration);
                LiveViewCheckpointFunctionDirectory functions = new LiveViewCheckpointFunctionDirectory(configuration);
                LiveViewCheckpointFunctionRoot function = new LiveViewCheckpointFunctionRoot(configuration);
                LiveViewCheckpointPartitionMapReader partitions = new LiveViewCheckpointPartitionMapReader(configuration)
        ) {
            store.of(dir);
            timeline.of(dir);
            partitions.of(dir);
            try (LiveViewCheckpointGenerationPin pin = store.pin()) {
                final LiveViewCheckpointTimelineEntry entry = new LiveViewCheckpointTimelineEntry();
                Assert.assertTrue("no root below " + belowTs, timeline.predecessor(pin.getTimelineRootRef(), belowTs, entry));
                root.of(dir, entry.rootRef);
                final LiveViewCheckpointPageRef ref = new LiveViewCheckpointPageRef();
                root.getFunctionDirectoryRef(ref);
                functions.of(dir, ref);
                Assert.assertTrue(
                        "the root does not hold " + windowFunction.getName(),
                        functions.find(windowFunction.checkpointFunctionIdentity().getEncoded(), ref)
                );
                function.of(dir, ref);
                function.getPartitionMapRootRef(ref);
                partitions.iterateAll(ref, partition -> {
                    if (Chars.equalsNc(key, partition.getKeyMemory().getStrA(0))) {
                        Assert.assertTrue("the partition has no page " + page, page < partition.getStatePageCount());
                        final LiveViewCheckpointStatePageRef pageRef = partition.getStatePageRef(page);
                        Assert.assertEquals("the page must be stored raw", LiveViewCheckpointStateCodec.RAW_64, pageRef.getCodec());
                        Assert.assertTrue("the page ends below the word", (word + 1L) * Long.BYTES <= pageRef.getStoredLength());
                        pageSite[0] = pageRef.getSegmentId();
                        pageSite[1] = pageRef.getOffset();
                    }
                });
            }
            Assert.assertTrue("the root holds no partition of '" + key + "'", pageSite[0] >= 0);
            LiveViewCheckpointLayout.dataSegmentPath(segment, dir, pageSite[0]);
            try (RandomAccessFile file = new RandomAccessFile(segment.toString(), "rw")) {
                // The segment is little-endian, and RandomAccessFile big-endian.
                final long wordOffset = pageSite[1] + (long) word * Long.BYTES;
                file.seek(wordOffset);
                final long oldBits = Long.reverseBytes(file.readLong());
                Assert.assertNotEquals("the overwrite must change the word", bits, oldBits);
                file.seek(wordOffset);
                file.writeLong(Long.reverseBytes(bits));
                return oldBits;
            }
        }
    }

    /**
     * The generation the superblock of {@code instance}'s checkpoint timeline names.
     */
    protected static long publishedCheckpointGeneration(LiveViewInstance instance) {
        try (
                Path checkpointsDir = new Path().of(configuration.getDbRoot())
                        .concat(instance.getLiveViewToken())
                        .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
                LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration)
        ) {
            store.of(checkpointsDir);
            return store.getSuperblock().generation;
        }
    }

    /**
     * The length of the view's durable retirement queue, {@code _retirements}, or -1 when the
     * view has none.
     */
    protected static long retirementQueueBytes(LiveViewInstance instance) {
        final File retirements = retirementQueueFile(instance);
        return retirements.exists() ? retirements.length() : -1;
    }

    /**
     * The segment ids of the work items the view's durable retirement queue holds: after a
     * 32-byte header, whose int at offset 12 counts the items, one 32-byte item each, whose first
     * long is the segment id.
     */
    protected static Set<Long> retirementQueueSegmentIds(LiveViewInstance instance) throws IOException {
        final Set<Long> ids = new HashSet<>();
        final File retirements = retirementQueueFile(instance);
        if (retirements.exists()) {
            final ByteBuffer queue = ByteBuffer.wrap(Files.readAllBytes(retirements.toPath())).order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0, n = queue.getInt(12); i < n; i++) {
                ids.add(queue.getLong(32 + i * 32));
            }
        }
        return ids;
    }

    /**
     * The index, in a RANGE ring's partition entry, of the page that holds the values of chunk {@code chunk}, counted
     * from the oldest: the entry holds a timestamp page and a value page per chunk.
     */
    protected static int ringValuePage(int chunk) {
        return 2 * chunk + 1;
    }

    /**
     * Five rows each of 'a', 'b' and 'c', ten minutes apart in the given hour. The values are integers no two keys
     * share, so every running sum is exact and a ring cell of one key read for another's changes its output.
     */
    protected static String threeKeyRows(String hour, int firstRow) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 5; i++) {
            final int row = firstRow + i;
            for (int k = 0; k < 3; k++) {
                sb.append(sb.isEmpty() ? "('" : ", ('").append(hour).append(':').append(i).append("0:0").append(k)
                        .append(".000000Z', '").append((char) ('a' + k)).append("', ")
                        .append(1_000 * (k + 1) + row * row % 89).append(".0, ")
                        .append(100 * (k + 1) + row * 7 % 31).append(".0)");
            }
        }
        return sb.toString();
    }

    /**
     * Catalogued segments no root of the selected generation references any more,
     * whose file is nevertheless still on disk. Each one is collectable garbage
     * waiting for a sweep - modulo the handful the fallback slot or a reader pin
     * still protects, which is what keeps the bound above zero rather than at it.
     */
    protected static int uncollectedSegmentCount(LiveViewInstance instance) {
        final Set<Long> metaFiles = metaSegmentIds(instance);
        final int[] count = {0};
        try (
                Path dir = checkpointsDir(instance);
                LiveViewCheckpointMetaStore metaStore = new LiveViewCheckpointMetaStore(configuration)
        ) {
            metaStore.of(dir);
            Assert.assertTrue("the generation must be readable", metaStore.isValid());
            try (
                    LiveViewCheckpointGenerationPin pin = metaStore.pin();
                    LiveViewCheckpointSegmentDirectoryReader directory =
                            new LiveViewCheckpointSegmentDirectoryReader(configuration)
            ) {
                directory.of(dir, pin.getSegmentDirectoryRootRef());
                directory.iterateAll(entry -> {
                    if (entry.referenceCount != 0) {
                        return;
                    }
                    final boolean exists = entry.isMetadata()
                            ? metaFiles.contains(entry.segmentId)
                            : dataSegmentFileExists(instance, entry.segmentId);
                    if (exists) {
                        count[0]++;
                    }
                });
            }
        }
        return count[0];
    }

    /**
     * Commits a REPLACE_RANGE over {@code [lo, hi)} on the base table {@code (ts, sym, x)},
     * holding one row {@code (lo, 'a', keptX)}, or none for a NaN {@code keptX}: what a
     * materialized view's incremental refresh writes over a bucket range. The commit is left to
     * the WAL apply job.
     */
    protected static void replaceBaseRange(long lo, long hi, double keptX) {
        try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("base"))) {
            if (!Double.isNaN(keptX)) {
                final TableWriter.Row row = walWriter.newRow(lo);
                row.putSym(1, "a");
                row.putDouble(2, keptX);
                row.append();
            }
            walWriter.commitWithParams(lo, hi, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
        }
    }

    /**
     * The LiveViewRecordCursorFactory under any wrapper the plan put on top of it.
     */
    protected static RecordCursorFactory liveViewFactoryOf(RecordCursorFactory factory) {
        RecordCursorFactory f = factory;
        while (f != null && !(f instanceof LiveViewRecordCursorFactory)) {
            f = f.getBaseFactory();
        }
        Assert.assertNotNull("expected a LiveViewRecordCursorFactory in the plan", f);
        return f;
    }

    /**
     * Parses a microsecond timestamp literal, for the tests that hand raw timestamps to a
     * WalWriter or compare against a live view's persisted START FROM boundary.
     */
    protected static long ts(String timestamp) {
        return MicrosTimestampDriver.floor(timestamp);
    }

    /**
     * Returns the view's window function list, which is how a test reaches a non-anchored
     * window - {@code LiveViewInstance.getAnchorWindow()} does not surface one.
     * <p>
     * Reads the decomposed plan rather than walking the factory tree here. A SELECT that
     * wraps its window function in an expression puts a projection above the window
     * factory, so a hand-rolled walk that peels only {@code QueryProgress} stops one node
     * short and reports the view has no window at all.
     */
    protected static ObjList<WindowFunction> unwrapWindowFunctions(LiveViewInstance instance) {
        final LiveViewCompiledPlan plan = instance.getCompiledPlan();
        if (plan == null) {
            throw new IllegalStateException("live view has no compiled plan; refresh it first");
        }
        return plan.getWindowFactory().getWindowFunctions();
    }

    /**
     * Whether the engine's {@code MillisecondClock} follows the simulated microsecond clock. Probed
     * rather than declared: moves {@code currentMicros} to a stamp no wall clock reads, asks the
     * engine's own configuration for the time, then puts the clock back. A derived clock answers
     * with the stamp; a pinned real one answers with wall time.
     */
    private static void assertRestoreRoute(String viewName, int expected, LiveViewInstance instance) {
        Assert.assertEquals(
                "live view '" + viewName + "' took the wrong restart recovery route",
                LiveViewCheckpointRecoveryPhase.routeName(expected),
                LiveViewCheckpointRecoveryPhase.routeName(instance.getCheckpointRestoreRoute())
        );
    }

    private static Path checkpointsDir(LiveViewInstance instance) {
        return new Path().of(configuration.getDbRoot())
                .concat(instance.getLiveViewToken())
                .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
    }

    private static MapValue createStringKeyValue(WindowFunction function, String key) {
        final MapKey mapKey = function.getPartitionMap().withKey();
        mapKey.putStr(key);
        return mapKey.createValue();
    }

    // Writes the state image of a bounded ROWS function: the running sums, which fill the words ahead of the row count,
    // the count itself in the word ahead of the ring index, the index, and the ring with a NaN in every third word.
    private static void putRingStateImage(MemoryCARWImpl image, int indexWord, long index, int ringWords) {
        image.jumpTo(0);
        for (int i = 0; i < indexWord - 1; i++) {
            image.putDouble(i + 1.25);
        }
        image.putLong(ringWords);
        image.putLong(index);
        for (int i = 0; i < ringWords; i++) {
            image.putDouble(i % 3 == 1 ? Double.NaN : i + 100.5);
        }
    }

    private static File retirementQueueFile(LiveViewInstance instance) {
        return new File(
                new File(new File(configuration.getDbRoot(), instance.getLiveViewToken().getDirName()), LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME),
                LiveViewCheckpointLayout.RETIREMENT_QUEUE_FILE_NAME
        );
    }

    private static int countFiles(File dir) {
        final File[] files = dir.listFiles();
        Assert.assertNotNull(files);
        int count = 0;
        for (File file : files) {
            count += file.isDirectory() ? countFiles(file) : 1;
        }
        return count;
    }

    // A keyed WINDOW JOIN from `left` onto the base, sorted on every output column so the
    // view and its copy compare row for row whatever order their tied rows scan in.
    private static String windowJoinSql(String left, String baseName, String keyColumn, String baseValueColumn, String filter) {
        return "SELECT * FROM (SELECT t.ts, t." + keyColumn + ", count() AS n, sum(p." + baseValueColumn + ") AS s FROM " + left + " t"
                + " WINDOW JOIN " + baseName + " p ON t." + keyColumn + " = p." + keyColumn
                + " RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING"
                + (filter != null ? " WHERE " + filter : "")
                + ") ORDER BY 1, 2, 3, 4";
    }

    // Maps a slot stamp to a value the disk reader can never report, which forces the fence
    // off so the read serves disk-only. An unstamped slot never passes the fence, so it stays
    // unstamped: any number it took instead could be the disk reader's own seqTxn.
    private static long fenceMismatch(long seqTxn) {
        return seqTxn == Numbers.LONG_NULL ? Numbers.LONG_NULL : seqTxn + 1_000_000;
    }

    private static boolean isEngineMillisecondClockDerivedFromTestClock() {
        // 2100-01-01T00:00:00Z in micros, far enough from now that no real clock reads it.
        final long probeMicros = 4_102_444_800_000_000L;
        final long savedMicros = currentMicros;
        try {
            setCurrentMicros(probeMicros);
            return engine.getConfiguration().getMillisecondClock().getTicks() == probeMicros / 1000;
        } finally {
            setCurrentMicros(savedMicros);
        }
    }

    // The text of column 1, the partition key, whichever string type the record carries it as;
    // null for a NULL key.
    private static String keyText(Record record, int columnType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.SYMBOL -> Chars.toString(record.getSymA(1));
            case ColumnType.STRING -> Chars.toString(record.getStrA(1));
            case ColumnType.VARCHAR -> Utf8s.toString(record.getVarcharA(1));
            default -> throw new AssertionError("unsupported key column type: " + ColumnType.nameOf(columnType));
        };
    }

    // Removes the filter installSeedFilter installs, which would otherwise answer test_latched_counter() in the
    // next test of the JVM. A hook of its own name, like the one below, so a subclass overriding tearDown()
    // without calling super cannot skip it.
    @After
    public void clearSeedFilter() {
        TestLatchedCounterFunctionFactory.reset(null);
    }

    // A recorder a failed test did not stop would keep recording into the next test. The hook
    // carries its own name, so a subclass overriding tearDown() without calling super cannot skip it.
    @After
    public void stopLiveViewEventRecorders() {
        LiveViewEventRecorder.stopAll();
    }

    @Before
    @Override
    public void setUp() {
        super.setUp();
        Assert.assertEquals(
                "isMillisecondClockSimulated() disagrees with the MillisecondClock the engine actually runs on; "
                        + "override it to match, because setUp() sizes the engine's spin deadlines from this answer",
                isMillisecondClockSimulated(),
                isEngineMillisecondClockDerivedFromTestClock()
        );
        if (isMillisecondClockSimulated()) {
            // These tests hand-drive the clock, and CairoTestConfiguration derives the millisecond clock
            // the engine's spin deadlines run on from that same simulated clock. So a soak whose refresh
            // driver advances the clock by CLOCK_ADVANCE_MICROS per tick, on its own thread, fast-forwards
            // every concurrent reader's deadline with it: a reader that loses one benign race in
            // TableReader.readTxnSlow - the writer commits between its txn read and its scoreboard acquire -
            // re-checks a deadline the driver has already blown by tens of simulated seconds and throws
            // "Transaction read timeout" milliseconds after entering the loop. Raising the budget past any
            // span such a test can simulate takes the simulated clock out of the spin loops. It costs no
            // real liveness cover THERE: the clock is simulated, so the deadline never measured real time
            // in the first place, and AbstractCairoTest's 20-minute JUnit timeout rule still fails a
            // genuinely stuck reader.
            //
            // isMillisecondClockSimulated() scopes the raise, because that argument is false for a
            // subclass that pins the production wall clock instead: there the deadline measures real
            // time, so raising it would trade a 5s reader-side "Transaction read timeout" naming the
            // stalled table for the 20-minute class timeout - 240x coarser, with no reader diagnostic.
            spinLockTimeout = 365L * 24 * 60 * 60 * 1000; // a simulated year
        }
    }

    /**
     * Walks the view and the plain query in step and checks every DOUBLE cell of every row
     * against the floating ceiling {@link LiveViewCheckpointContracts} documents for a localized
     * replay. Column 0 must be the designated timestamp and column 1 the partition key; both
     * must match exactly, whether the key reads as a SYMBOL, a STRING or a VARCHAR on either
     * side. Every later column must be a DOUBLE. Both-NULL cells agree; a NULL or a non-finite
     * value against anything else breaches, and is counted apart from finite drift. Reports
     * every breaching column at once, with the worst finite relative error and the first
     * breaching row, so a failure shows which outputs drift and by how much. Returns the number
     * of rows compared, which a caller whose data cannot be empty asserts on.
     */
    protected long assertAllRowsWithinFloatingCeiling(String viewQuery, String plainQuery) throws Exception {
        try (
                RecordCursorFactory viewFactory = select(viewQuery);
                RecordCursorFactory plainFactory = select(plainQuery);
                RecordCursor viewCursor = viewFactory.getCursor(sqlExecutionContext);
                RecordCursor plainCursor = plainFactory.getCursor(sqlExecutionContext)
        ) {
            final RecordMetadata metadata = plainFactory.getMetadata();
            final RecordMetadata viewMetadata = viewFactory.getMetadata();
            final int columnCount = metadata.getColumnCount();
            Assert.assertEquals("column count", columnCount, viewMetadata.getColumnCount());
            for (int col = 2; col < columnCount; col++) {
                Assert.assertEquals(
                        "plain column " + metadata.getColumnName(col) + " must be a DOUBLE",
                        ColumnType.DOUBLE,
                        metadata.getColumnType(col)
                );
                Assert.assertEquals(
                        "view column " + viewMetadata.getColumnName(col) + " must be a DOUBLE",
                        ColumnType.DOUBLE,
                        viewMetadata.getColumnType(col)
                );
            }
            final int plainKeyType = metadata.getColumnType(1);
            final int viewKeyType = viewMetadata.getColumnType(1);
            final long[] breaches = new long[columnCount];
            final long[] nonFiniteBreaches = new long[columnCount];
            final double[] worstRelative = new double[columnCount];
            final String[] firstBreach = new String[columnCount];
            final Record viewRecord = viewCursor.getRecord();
            final Record plainRecord = plainCursor.getRecord();
            long rows = 0;
            while (plainCursor.hasNext()) {
                Assert.assertTrue("the view ends after " + rows + " rows, before the plain query", viewCursor.hasNext());
                final long ts = plainRecord.getTimestamp(0);
                Assert.assertEquals("ts at row " + rows, ts, viewRecord.getTimestamp(0));
                final String key = keyText(plainRecord, plainKeyType);
                final String viewKey = keyText(viewRecord, viewKeyType);
                Assert.assertEquals("key at row " + rows, key, viewKey);
                for (int col = 2; col < columnCount; col++) {
                    final double expected = plainRecord.getDouble(col);
                    final double actual = viewRecord.getDouble(col);
                    if (Double.isNaN(expected) && Double.isNaN(actual)) {
                        continue;
                    }
                    if (!LiveViewCheckpointContracts.isWithinFloatingTolerance(expected, actual)) {
                        breaches[col]++;
                        if (Double.isFinite(expected) && Double.isFinite(actual)) {
                            final double relative = Math.abs(expected - actual) / Math.max(Math.abs(expected), Math.abs(actual));
                            worstRelative[col] = Math.max(worstRelative[col], relative);
                        } else {
                            nonFiniteBreaches[col]++;
                        }
                        if (firstBreach[col] == null) {
                            firstBreach[col] = "row " + rows + " [key=" + key + ", ts=" + ts
                                    + ", plain=" + expected + ", view=" + actual + ']';
                        }
                    }
                }
                rows++;
            }
            Assert.assertFalse("the view has more rows than the plain query's " + rows, viewCursor.hasNext());

            final StringSink report = new StringSink();
            for (int col = 2; col < columnCount; col++) {
                if (breaches[col] > 0) {
                    report.put("\n  ").put(metadata.getColumnName(col)).put(": ").put(breaches[col])
                            .put(" of ").put(rows).put(" rows over the ceiling (").put(nonFiniteBreaches[col])
                            .put(" NULL or non-finite on one side only), worst finite relative error ")
                            .put(worstRelative[col]).put(", first at ").put(firstBreach[col]);
                }
            }
            if (report.length() > 0) {
                Assert.fail("the view's outputs exceed the documented floating ceiling ("
                        + LiveViewCheckpointContracts.FLOATING_RELATIVE_TOLERANCE + " relative, "
                        + LiveViewCheckpointContracts.FLOATING_ABSOLUTE_TOLERANCE + " absolute):" + report);
            }
            return rows;
        }
    }

    /**
     * Runs {@code test}, a test method whose body runs under the plain {@code assertMemoryLeak},
     * with {@code cairo.commit.mode} set to {@code commitMode}, then asserts what that mode asks
     * of every kind of checkpoint file in {@code fileKinds} (see
     * {@link LiveViewCheckpointDiskFullFault#kindOf}). The sync mode must sync each kind with the
     * synchronous flag and never with the async one. The async mode must never sync one with the
     * synchronous flag, which is the wait it exists to avoid. Whether its sync reaches the facade
     * at all is the mapped memory's choice: since #7912, {@code MemoryCMARWImpl} drops an async
     * sync, as {@code msync(MS_ASYNC)} has been a no-op on Linux since 2.6.19. The test
     * configuration defaults to nosync, which skips the sync branch of every checkpoint writer.
     */
    protected void assertCheckpointFilesSyncInCommitMode(
            String commitMode,
            ObjList<String> fileKinds,
            TestUtils.LeakProneCode test
    ) throws Exception {
        final boolean isAsync = "async".equals(commitMode);
        Assert.assertTrue("not a syncing commit mode: " + commitMode, isAsync || "sync".equals(commitMode));
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
        final LiveViewCheckpointDiskFullFault syncs = new LiveViewCheckpointDiskFullFault();
        ff = syncs;
        test.run();
        for (int i = 0, n = fileKinds.size(); i < n; i++) {
            final String kind = fileKinds.getQuick(i);
            if (isAsync) {
                Assert.assertEquals(
                        "the async commit mode must not sync " + kind + " synchronously",
                        0,
                        syncs.getSyncCount(kind, false)
                );
            } else {
                Assert.assertTrue(
                        "the sync commit mode must sync " + kind,
                        syncs.getSyncCount(kind, false) > 0
                );
                Assert.assertEquals(
                        "the sync commit mode must not sync " + kind + " with the async flag",
                        0,
                        syncs.getSyncCount(kind, true)
                );
            }
        }
    }

    /**
     * Asserts no root of {@code instance}'s checkpoint timeline, when it has one, sits above the
     * newest row the view's table holds. A restart, and an in-place restore of the runtime, floor
     * their restore at that row and put the head there, so a root above it makes every later
     * publication of the timeline fail.
     */
    protected void assertNoCheckpointRootAboveTheNewestRow(LiveViewInstance instance) {
        try (
                Path checkpointsDir = new Path().of(engine.getConfiguration().getDbRoot())
                        .concat(instance.getLiveViewToken())
                        .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
                Path timelinePath = new Path()
        ) {
            LiveViewCheckpointLayout.timelinePath(timelinePath, checkpointsDir);
            if (!engine.getConfiguration().getFilesFacade().exists(timelinePath.$())) {
                return;
            }
        }
        final LongList ladder = snapshotCheckpointLadder(instance);
        if (ladder.size() == 0) {
            return;
        }
        final long newestRootTs = ladder.getQuick(ladder.size() - 2);
        long durableMaxTs = Numbers.LONG_NULL;
        try (TableReader reader = engine.getReader(instance.getLiveViewToken())) {
            if (reader.size() > 0) {
                durableMaxTs = reader.getMaxTimestamp();
            }
        }
        if (durableMaxTs == Numbers.LONG_NULL || newestRootTs > durableMaxTs) {
            Assert.fail("live view '" + instance.getDefinition().getViewName() + "' keeps a checkpoint root above the newest row its table holds [root="
                    + newestRootTs + ", newestRow=" + durableMaxTs + ']');
        }
    }

    /**
     * Commits {@code departure}, which leaves the view's newest rows to a localized end-of-table
     * head-miss rebuild that emits no row, and asserts the rebuild derived the state at the view's
     * new frontier {@code frontierTs} the way {@code frontierStateRoute} names
     * ({@link #FRONTIER_STATE_SKIP}, {@link #FRONTIER_STATE_RESTORE} or
     * {@link #FRONTIER_STATE_WARM_UP}) and sealed a root there instead of retiring the timeline:
     * one head-miss repair, {@code frontierTruncates} truncates of a splice at the frontier, the
     * replay's and the derivation's base rows together {@code scanRows} (not asserted when
     * negative: a repair that parks counts a row twice per park), the head at the frontier
     * at the departure's base commit, no marker, and {@code ladder}. Over a timeline the frontier
     * truncate retired, when {@code isFreshHistory}, the seal opens generation 1; otherwise the
     * generation moves {@code generations} on.
     */
    protected void assertZeroRowDepartureSealsTheFrontier(
            LiveViewRefreshJob job,
            ZeroRowDeparture departure,
            String frontierTs,
            int frontierStateRoute,
            long frontierTruncates,
            long scanRows,
            long generations,
            boolean isFreshHistory,
            String ladder
    ) throws Exception {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        final LiveViewRefreshStats stats = job.getStatsForTest();
        final long headMissRepairsBefore = countHeadMissRepairs(job);
        final long generationBefore = publishedCheckpointGeneration(instance);
        final long resetsBefore = instance.getCheckpointTimelineResets();
        final long scanRowsBefore = instance.getO3ReplayScanRows();
        final long sealsBefore = stats.get(LiveViewRefreshStats.HEAD_MISS_ZERO_ROW_FRONTIER_SEAL_COUNT);
        final long restoresBefore = stats.get(LiveViewRefreshStats.HEAD_MISS_FRONTIER_STATE_RESTORE_COUNT);
        final long warmUpsBefore = stats.get(LiveViewRefreshStats.HEAD_MISS_FRONTIER_STATE_WARM_UP_COUNT);
        final long truncatesBefore = stats.get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT);
        final long retiresBefore = stats.get(LiveViewRefreshStats.HEAD_MISS_SPLICE_ZERO_ROW_RETIRE_COUNT);
        final long keepsBefore = stats.get(LiveViewRefreshStats.HEAD_MISS_TRUNCATE_ZERO_ROW_KEEP_COUNT);
        departure.run();
        drainWalQueue();
        driveRefreshToQuiescence(job);
        final long departureSeqTxn = engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("base"));
        Assert.assertEquals("the head-miss rebuild repairs the departure", headMissRepairsBefore + 1, countHeadMissRepairs(job));
        Assert.assertEquals("the seal lands at the frontier", sealsBefore + 1, stats.get(LiveViewRefreshStats.HEAD_MISS_ZERO_ROW_FRONTIER_SEAL_COUNT));
        Assert.assertEquals(
                "a restore derives the frontier state",
                restoresBefore + (frontierStateRoute == FRONTIER_STATE_RESTORE ? 1 : 0),
                stats.get(LiveViewRefreshStats.HEAD_MISS_FRONTIER_STATE_RESTORE_COUNT)
        );
        Assert.assertEquals(
                "a warm-up derives the frontier state",
                warmUpsBefore + (frontierStateRoute == FRONTIER_STATE_WARM_UP ? 1 : 0),
                stats.get(LiveViewRefreshStats.HEAD_MISS_FRONTIER_STATE_WARM_UP_COUNT)
        );
        Assert.assertEquals(truncatesBefore + frontierTruncates, stats.get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT));
        Assert.assertEquals("nothing retires", retiresBefore, stats.get(LiveViewRefreshStats.HEAD_MISS_SPLICE_ZERO_ROW_RETIRE_COUNT));
        Assert.assertEquals("no watermark publishes a root", keepsBefore, stats.get(LiveViewRefreshStats.HEAD_MISS_TRUNCATE_ZERO_ROW_KEEP_COUNT));
        if (scanRows >= 0) {
            Assert.assertEquals("the replay's and the derivation's base rows", scanRows, instance.getO3ReplayScanRows() - scanRowsBefore);
        }
        if (isFreshHistory) {
            Assert.assertEquals("the frontier truncate keeps no root", resetsBefore + 1, instance.getCheckpointTimelineResets());
            Assert.assertEquals("the seal opens a fresh history", 1, publishedCheckpointGeneration(instance));
        } else {
            Assert.assertEquals("the timeline stays", resetsBefore, instance.getCheckpointTimelineResets());
            Assert.assertEquals(generationBefore + generations, publishedCheckpointGeneration(instance));
        }
        assertCheckpointLadder(instance, ColumnType.isTimestampNano(instance.getDefinition().getBaseTimestampType()), ladder);
        Assert.assertEquals("the head sits at the frontier", parseBaseTimestamp(instance, frontierTs), instance.getHeadCheckpointMaxTs());
        Assert.assertEquals("at the departure's commit", departureSeqTxn, instance.getHeadCheckpointBaseSeqTxn());
        try (Path dir = new Path().of(configuration.getDbRoot()).concat(instance.getLiveViewToken()).concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME)) {
            Assert.assertFalse("the seal resolves the marker", LiveViewCheckpointRepairMarker.exists(configuration.getFilesFacade(), dir));
        }
        assertNoRefreshFaults("lv");
    }

    /**
     * The restart after a zero-row departure sealed the view's frontier restores from that root,
     * with the view holding {@code rows}; rows committed in order at exactly the frontier, and
     * above it, by {@code tieValues}, fold over the restored state into {@code rowsWithTie}; and the
     * next restart restores again, replaying their commit over the root from its own timestamp.
     */
    protected void assertTieAtTheFrontierFoldsOntoTheRestoredRoot(String rows, String tieValues, String rowsWithTie) throws Exception {
        assertTieAtTheFrontierFoldsOntoTheRestoredRoot("SELECT ts, sym, x, s FROM lv", rows, tieValues, rowsWithTie);
    }

    /**
     * As above, with the view's rows read through {@code rowsSql}, a query over {@code lv}
     * ordered by its designated timestamp {@code ts}.
     */
    protected void assertTieAtTheFrontierFoldsOntoTheRestoredRoot(
            String rowsSql,
            String rows,
            String tieValues,
            String rowsWithTie
    ) throws Exception {
        restartLiveViewsAndRecover();
        assertZeroRowDepartureRestored(rowsSql, rows);
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base VALUES " + tieValues);
            drainWalQueue();
            driveRefreshToQuiescence(job);
        }
        assertZeroRowDepartureRows(rowsSql, rowsWithTie);
        restartLiveViewsAndRecover();
        assertZeroRowDepartureRestored(rowsSql, rowsWithTie);
    }

    /**
     * Asserts every logical root of {@code instance}'s checkpoint timeline, ascending, one line
     * each as {@code maxTimestamp -> effective row position}, with the timestamp printed in
     * microseconds, or in nanoseconds when {@code isNanos}. See {@link #snapshotCheckpointLadder}.
     */
    protected void assertCheckpointLadder(LiveViewInstance instance, boolean isNanos, String expected) {
        final LongList ladder = snapshotCheckpointLadder(instance);
        final StringSink sink = new StringSink();
        for (int i = 0, n = ladder.size(); i < n; i += 2) {
            if (isNanos) {
                NanosFormatUtils.appendDateTimeNSec(sink, ladder.getQuick(i));
            } else {
                MicrosFormatUtils.appendDateTimeUSec(sink, ladder.getQuick(i));
            }
            sink.put(" -> ").put(ladder.getQuick(i + 1)).put('\n');
        }
        TestUtils.assertEquals("checkpoint ladder of live view '" + instance.getDefinition().getViewName() + "'", expected, sink);
    }

    /**
     * Asserts every logical root of {@code instance}'s checkpoint timeline, ascending, one line each as
     * {@code maxTimestamp id=checkpointId position=effective row position}, with the timestamp printed in the precision of
     * the view's base. The ids tell apart roots two repairs sealed at the same timestamp.
     */
    protected void assertCheckpointRoots(LiveViewInstance instance, String expected) {
        final LongList ids = checkpointTimelineIds(instance);
        final LongList ladder = snapshotCheckpointLadder(instance);
        Assert.assertEquals(2 * ids.size(), ladder.size());
        final TimestampDriver driver = ColumnType.getTimestampDriver(instance.getDefinition().getBaseTimestampType());
        final StringSink sink = new StringSink();
        for (int i = 0, n = ids.size(); i < n; i++) {
            driver.append(sink, ladder.getQuick(2 * i));
            sink.put(" id=").put(ids.getQuick(i)).put(" position=").put(ladder.getQuick(2 * i + 1)).put('\n');
        }
        TestUtils.assertEquals("checkpoint roots of live view '" + instance.getDefinition().getViewName() + "'", expected, sink);
    }

    /**
     * Asserts the named view refreshed without a single faulting cycle.
     * <p>
     * Any test whose oracle compares the live view against a from-base recompute of its own SELECT
     * needs this. A refresh fault does not fail the cycle: {@code handleRefreshFailure} recomputes
     * the window from the applied base, calls {@code recordRefreshSuccess()} and returns, so the view
     * converges on the recompute - which is precisely what such an oracle compares it against. The
     * comparison therefore passes whether the incremental path worked or faulted on every commit and
     * rebuilt itself each time. Only the fault count can tell those apart.
     */
    protected void assertNoRefreshFaults(String viewName) {
        LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
        Assert.assertNotNull("live view '" + viewName + "' is not registered", instance);
        Assert.assertEquals(
                "live view '" + viewName + "' refresh cycles must not fault: a fault self-heals into a"
                        + " full recompute from the applied base, so a recompute-based oracle passes either way",
                0L,
                instance.getRefreshFaultCount()
        );
    }

    /**
     * Asserts the named view's restart recovery rebuilt its whole window from the applied base
     * rather than restoring a published root, and that the rebuild retired the timeline on its
     * way through. The mirror image of {@link #assertRestoredFromTimeline(String)}: a case that
     * means to exercise the fallback needs this, because a restore that quietly succeeded would
     * satisfy the same rows.
     */
    protected void assertRebuiltFromAppliedBase(String viewName) {
        final LiveViewInstance instance = restoreWitnessInstance(viewName);
        assertRestoreRoute(viewName, LiveViewCheckpointRecoveryPhase.ROUTE_FALLBACK_REBUILD, instance);
        Assert.assertTrue(
                "live view '" + viewName + "' took the rebuild route without starting a rebuild",
                instance.getCheckpointRebuildAttempts() > 0
        );
    }

    /**
     * Asserts the named view, carried over from an older checkpoint format, rebuilt its whole
     * window from the applied base on the upgrade route, and that the rebuild retired the older
     * directory: nothing is pending any more. Distinct from
     * {@link #assertRebuiltFromAppliedBase(String)}, whose route a view that merely lost its
     * timeline takes, with the restatement guard armed.
     */
    protected void assertUpgradeRebuilt(String viewName) {
        final LiveViewInstance instance = restoreWitnessInstance(viewName);
        assertRestoreRoute(viewName, LiveViewCheckpointRecoveryPhase.ROUTE_UPGRADE_REBUILD, instance);
        Assert.assertTrue(
                "live view '" + viewName + "' took the upgrade route without starting a rebuild",
                instance.getCheckpointRebuildAttempts() > 0
        );
        Assert.assertTrue(instance.isCheckpointRestoreSucceeded());
        Assert.assertFalse(
                "live view '" + viewName + "' rebuilt, but its older-format timeline is still pending retirement",
                instance.isCheckpointUpgradeRebuildPending()
        );
        Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
        Assert.assertFalse(instance.isInvalid());
    }

    /**
     * Asserts the named view's restart recovery restored its window state from a published timeline
     * root, and that nothing rebuilt or reset on the way there. See
     * {@link #assertRestoredFromTimeline(String, LiveViewInstance)}.
     */
    protected void assertRestoredFromTimeline(String viewName) {
        assertRestoredFromTimeline(viewName, restoreWitnessInstance(viewName));
    }

    /**
     * Prints the plain query and asserts the view prints the same text. Unlike a cursor
     * comparison with a tolerance on doubles, equal shortest round-trip text means equal bits.
     */
    protected void assertViewPrintsLikePlain(String viewQuery, String plainQuery) throws Exception {
        assertViewPrintsLikePlain(viewQuery, plainQuery, null);
    }

    /**
     * As {@link #assertViewPrintsLikePlain(String, String)}, for a view query ordered by its
     * designated timestamp {@code timestampColumn} first, which keeps it designated.
     */
    protected void assertViewPrintsLikePlain(String viewQuery, String plainQuery, String timestampColumn) throws Exception {
        printSql(plainQuery);
        final String expected = sink.toString();
        assertQuery(viewQuery)
                .noLeakCheck()
                .timestamp(timestampColumn)
                .expectSize()
                .returns(expected);
    }

    /**
     * Damages a word of 'c' in the last of the three functions of a view of {@code projection}, over a base that lost
     * its first day, so that only the timeline can bring the view back. 'c' is the last partition a restore reads, so
     * the refusal comes after the restore filled two functions and the rings of 'a' and 'b' of the third. The restart
     * must clear all of it before it restores the older root, and heal the damaged one. Three more commits must print
     * like the plain query.
     *
     * @param projection   the three calls and their windows, with a %s for the table
     * @param lastFunction the name of the last function
     * @param page         the state page that holds the word
     * @param word         the word's index in the page
     * @param oldBits      the word's value before the damage
     */
    protected void assertCorruptLastFunctionClearsWhatTheRestoreHolds(
            String projection,
            String lastFunction,
            int page,
            int word,
            long oldBits,
            long newBits
    ) throws Exception {
        final String viewSql = "SELECT * FROM lv ORDER BY sym, ts";
        final String plainSql = "(SELECT ts, sym, " + projection.formatted("twin") + ") ORDER BY sym, ts";
        assertMemoryLeak(() -> {
            createBaseAndTwin();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, sym, " + projection.formatted("fx"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                commitToBaseAndTwin(job, threeKeyRows("2026-01-01T00", 0));
                for (int i = 0; i < 4; i++) {
                    commitToBaseAndTwin(job, threeKeyRows("2026-01-02T0" + i, 5 + 5 * i));
                }
                execute("ALTER TABLE fx DROP PARTITION LIST '2026-01-01'");
                driveRefreshToQuiescence(job);
            }
            assertNoRefreshFaults("lv");
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertEquals(lastFunction, unwrapWindowFunctions(instance).getQuick(2).getName());
            Assert.assertEquals(oldBits, overwriteCheckpointStateWord(instance, Long.MAX_VALUE, 2, "c", page, word, newBits));

            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                restartLiveViewsAndRecover();
                events.assertLogged(LiveViewEvent.CORRUPT_ROOTS_RESTORE_FALLBACK);
                events.assertLogged(LiveViewEvent.CORRUPT_ROOTS_RECONSTRUCTED);
                events.assertNotLogged(LiveViewEvent.RESTART_REBUILD, LiveViewEvent.REBUILD_REFUSED);
            }
            assertRestoredFromTimeline("lv");
            assertViewIsRefreshing();
            assertViewPrintsLikePlain(viewSql, plainSql);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int i = 4; i < 7; i++) {
                    commitToBaseAndTwin(job, threeKeyRows("2026-01-02T0" + i, 5 + 5 * i));
                }
            }
            assertViewIsRefreshing();
            assertViewPrintsLikePlain(viewSql, plainSql);
        });
    }

    /**
     * Damages a word of the state of 'a' in the newest root of a view of {@code call} over {@code frame}, after four of
     * the {@link #RING_INDEX_COMMITS} and over a base that lost its first day, so that only the timeline can bring the
     * view back. The restart must refuse the root, restore from the one below it and heal the damaged one. Three more
     * commits must print like the plain query, a second restart must restore the healed timeline as it is, and the last
     * commit must leave {@code rows}.
     *
     * @param page    the state page that holds the word, 0 for a function that keeps its whole state in one page and
     *                {@link #ringValuePage(int)} for a value of a RANGE ring
     * @param word    the word's index in the page
     * @param oldBits the word's value before the damage
     * @param rows    the view's rows after all the commits
     */
    protected void assertCorruptStateWordFallsBackToPredecessorRoot(
            String call,
            String frame,
            int page,
            int word,
            long oldBits,
            long newBits,
            String rows
    ) throws Exception {
        final String viewSql = "SELECT ts, sym, v FROM lv ORDER BY sym, ts";
        final String plainSql = "(SELECT ts, sym, " + call + " OVER (" + frame + ") AS v FROM twin) ORDER BY sym, ts";
        assertMemoryLeak(() -> {
            createTwinnedView(call, frame);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int i = 0; i < 4; i++) {
                    commitToBaseAndTwin(job, RING_INDEX_COMMITS[i]);
                }
                execute("ALTER TABLE fx DROP PARTITION LIST '2026-01-01'");
                driveRefreshToQuiescence(job);
            }
            assertNoRefreshFaults("lv");
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertEquals("one root per commit", 4, checkpointTimelineIds(instance).size());
            Assert.assertEquals(oldBits, overwriteCheckpointStateWord(instance, Long.MAX_VALUE, 0, "a", page, word, newBits));

            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                restartLiveViewsAndRecover();
                events.assertLogged(LiveViewEvent.CORRUPT_ROOTS_RESTORE_FALLBACK);
                events.assertLogged(LiveViewEvent.CORRUPT_ROOTS_RECONSTRUCTED);
                events.assertNotLogged(LiveViewEvent.RESTART_REBUILD, LiveViewEvent.REBUILD_REFUSED);
            }
            assertRestoredFromTimeline("lv");
            assertViewIsRefreshing();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int i = 4; i < 7; i++) {
                    commitToBaseAndTwin(job, RING_INDEX_COMMITS[i]);
                }
            }
            assertViewIsRefreshing();
            assertViewPrintsLikePlain(viewSql, plainSql);

            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                restartLiveViewsAndRecover();
                events.assertNotLogged(LiveViewEvent.CORRUPT_ROOTS_RESTORE_FALLBACK, LiveViewEvent.RESTART_REBUILD);
            }
            assertRestoredFromTimeline("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                commitToBaseAndTwin(job, RING_INDEX_COMMITS[7]);
            }
            assertViewIsRefreshing();
            assertQuery(viewSql).noLeakCheck().expectSize().returns(rows);
            assertViewPrintsLikePlain(viewSql, plainSql);
        });
    }

    /**
     * Damages the ring index of 'a' in the second of four roots of a running view of {@code call} over
     * {@link #RING_INDEX_FRAME}, then commits rows just above that root. Their repair resumes from it, so it must
     * refuse the root, rebuild the view from the base and go on from there.
     */
    protected void assertLateRowOverRootWithCorruptRingIndexRebuilds(String call, int indexWord) throws Exception {
        final String viewSql = "SELECT ts, sym, v FROM lv ORDER BY sym, ts";
        final String plainSql = "(SELECT ts, sym, " + call + " OVER (" + RING_INDEX_FRAME + ") AS v FROM fx) ORDER BY sym, ts";
        assertMemoryLeak(() -> {
            createTwinnedView(call, RING_INDEX_FRAME);
            try (
                    LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
                    LiveViewEventRecorder events = new LiveViewEventRecorder()
            ) {
                for (int i = 0; i < 4; i++) {
                    commitToBaseAndTwin(job, RING_INDEX_COMMITS[i]);
                }
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertEquals(0, overwriteCheckpointStateWord(instance, ts("2026-01-02T00:30:00.000000Z"), 0, "a", indexWord, RING_INDEX_RING_SIZE));

                events.start();
                commitToBaseAndTwin(job, "('2026-01-02T00:30:00.000000Z', 'a', 16.0, 3.0), ('2026-01-02T00:30:01.000000Z', 'b', 190.0, 4.0)");
                events.assertLogged(
                        LiveViewEvent.O3_RESUME_ANCHOR_RESTORE_FAILED,
                        "live view checkpoint ROWS ring index out of range [function="
                                + call.substring(0, call.indexOf('(')) + ", index=2, ringSize=2]"
                );
                assertViewIsRefreshing();
                assertViewPrintsLikePlain(viewSql, plainSql);

                commitToBaseAndTwin(job, RING_INDEX_COMMITS[4]);
                assertViewIsRefreshing();
                assertViewPrintsLikePlain(viewSql, plainSql);
            }
        });
    }

    /**
     * Restores hand-written state images of {@code call} over {@code frame}, whose ring holds {@code ringSize} rows,
     * straight into the function. Every ring index outside the ring must be refused with the errno a timeline restore
     * falls back to an older root on; the first and the last index of the ring must restore after those refusals, and
     * freeze to the image they came from.
     *
     * @param indexWord       where the image holds the ring index, in 8-byte words; the map value holds it in the slot
     *                        of the same number
     * @param ringWordsPerRow the doubles the ring holds per row
     */
    protected void assertRestoreRejectsRingIndexOutOfRange(
            String call,
            String frame,
            int ringSize,
            int indexWord,
            int ringWordsPerRow
    ) throws Exception {
        final String sql = "SELECT ts, sym, " + call + " OVER (" + frame + ") AS v FROM fx";
        sqlExecutionContext.setLiveViewCompile(true);
        try (
                RecordCursorFactory factory = select(sql, sqlExecutionContext);
                MemoryCARWImpl image = new MemoryCARWImpl(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                MemoryCARWImpl frozen = new MemoryCARWImpl(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
        ) {
            final WindowFunction function = LiveViewCheckpointCompiledFunction.soleWindowFunction(factory, sql);
            ((Reopenable) function).reopen();
            function.onCheckpointRestoreBegin();
            // 2^32 is index 0 to a decoder that narrows the word to an int.
            for (long index : new long[]{Long.MIN_VALUE, -1, ringSize, ringSize + 1, 1L << 32, Long.MAX_VALUE}) {
                putRingStateImage(image, indexWord, index, ringSize * ringWordsPerRow);
                try {
                    function.restoreCheckpointState(
                            new LiveViewStatePageReader().of(image, 0, image.getAppendOffset()),
                            0,
                            createStringKeyValue(function, "k" + index)
                    );
                    Assert.fail(sql + " restored the ring index " + index);
                } catch (CairoException e) {
                    Assert.assertTrue(sql, e.isCritical());
                    Assert.assertEquals(sql, CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
                    // A sink prints the smallest long, the LONG NULL, as null.
                    TestUtils.assertEquals(
                            "live view checkpoint ROWS ring index out of range [function=" + call.substring(0, call.indexOf('('))
                                    + ", index=" + (index == Long.MIN_VALUE ? "null" : Long.toString(index))
                                    + ", ringSize=" + ringSize + ']',
                            e.getFlyweightMessage()
                    );
                }
            }
            for (long index : new long[]{0, ringSize - 1}) {
                putRingStateImage(image, indexWord, index, ringSize * ringWordsPerRow);
                final long length = image.getAppendOffset();
                function.onCheckpointRestoreBegin();
                final MapValue value = createStringKeyValue(function, "k");
                Assert.assertEquals(sql, length, function.restoreCheckpointState(new LiveViewStatePageReader().of(image, 0, length), 0, value));
                Assert.assertEquals(sql, index, value.getLong(indexWord));
                frozen.jumpTo(0);
                final LiveViewStatePageWriter writer = new LiveViewStatePageWriter().of(frozen);
                Assert.assertEquals(sql, length, writer.freeze(function, value));
                for (long offset = 0; offset < length; offset += Long.BYTES) {
                    Assert.assertEquals(sql + " at byte " + offset, image.getLong(offset), frozen.getLong(writer.getPageStart() + offset));
                }
            }
        } finally {
            sqlExecutionContext.setLiveViewCompile(false);
        }
    }

    /**
     * Damages the ring index of a key that got one row, on the base's first day, and none since: every root shares its
     * state page, so a restart finds no root to fall back to. Over a complete base the restart must rebuild the view
     * from it and seal a timeline a second restart restores. When {@code isBaseLossy}, the base has lost that day, and
     * the restart must stop the view rather than drop the rows it alone still holds.
     */
    protected void assertRingIndexCorruptInEveryRoot(String call, int indexWord, boolean isBaseLossy) throws Exception {
        final String viewSql = "SELECT ts, sym, v FROM lv ORDER BY sym, ts";
        final String plainSql = "(SELECT ts, sym, " + call + " OVER (" + RING_INDEX_FRAME + ") AS v FROM twin) ORDER BY sym, ts";
        assertMemoryLeak(() -> {
            createTwinnedView(call, RING_INDEX_FRAME);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                commitToBaseAndTwin(job, RING_INDEX_COMMITS[0] + ", ('2026-01-01T00:00:02.000000Z', 'c', 19.0, 8.0)");
                for (int i = 1; i < 5; i++) {
                    commitToBaseAndTwin(job, RING_INDEX_COMMITS[i]);
                }
                if (isBaseLossy) {
                    execute("ALTER TABLE fx DROP PARTITION LIST '2026-01-01'");
                    driveRefreshToQuiescence(job);
                }
            }
            assertNoRefreshFaults("lv");
            // One row went through the ring of 'c', so its index is at 1.
            Assert.assertEquals(1, overwriteCheckpointStateWord(
                    engine.getLiveViewRegistry().getViewInstance("lv"), Long.MAX_VALUE, 0, "c", indexWord, RING_INDEX_RING_SIZE));

            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                restartLiveViewsAndRecover();
                events.assertLogged(
                        LiveViewEvent.TIMELINE_RESTORE_FAILED,
                        "newestRefusal=live view checkpoint ROWS ring index out of range [function="
                                + call.substring(0, call.indexOf('(')) + ", index=2, ringSize=2]"
                );
                events.assertLogged(LiveViewEvent.RESTART_REBUILD);
                events.assertNotLogged(LiveViewEvent.CORRUPT_ROOTS_RESTORE_FALLBACK);
                if (isBaseLossy) {
                    events.assertLogged(LiveViewEvent.REBUILD_REFUSED, "[view=lv, cause=timeline restore failed, ");
                } else {
                    events.assertNotLogged(LiveViewEvent.REBUILD_REFUSED);
                }
            }

            final String lateCommit = RING_INDEX_COMMITS[5] + ", ('2026-01-02T04:00:02.000000Z', 'c', 22.0, 2.0)";
            if (isBaseLossy) {
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertTrue("the refused rebuild must stop the view", instance.isCheckpointRecoveryBlocked());
                Assert.assertFalse("a stopped view stays valid", instance.isInvalid());
                assertViewPrintsLikePlain(viewSql, plainSql);
                // The base alone gets the next commit: the stopped view keeps the rows it had.
                execute("INSERT INTO fx (ts, sym, px, qty) VALUES " + lateCommit);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                }
                assertViewPrintsLikePlain(viewSql, plainSql);
                return;
            }

            assertRebuiltFromAppliedBase("lv");
            assertViewIsRefreshing();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                commitToBaseAndTwin(job, lateCommit);
            }
            assertViewIsRefreshing();
            assertViewPrintsLikePlain(viewSql, plainSql);

            restartLiveViewsAndRecover();
            assertRestoredFromTimeline("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                commitToBaseAndTwin(job, RING_INDEX_COMMITS[6] + ", ('2026-01-02T05:00:02.000000Z', 'c', 40.0, 6.0)");
            }
            assertViewIsRefreshing();
            assertViewPrintsLikePlain(viewSql, plainSql);
        });
    }

    /**
     * Asserts the view {@code lv} is valid, not stopped by its recovery, and refreshed without a fault.
     */
    protected void assertViewIsRefreshing() {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        Assert.assertFalse(instance.isInvalid());
        Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
        assertNoRefreshFaults("lv");
    }

    /**
     * Commits {@code values} to the base {@code fx} and to {@code twin}, a table of the same shape that loses no
     * partition, and refreshes the live views to quiescence.
     */
    protected void commitToBaseAndTwin(LiveViewRefreshJob job, String values) throws Exception {
        execute("INSERT INTO fx (ts, sym, px, qty) VALUES " + values);
        execute("INSERT INTO twin (ts, sym, px, qty) VALUES " + values);
        driveRefreshToQuiescence(job);
    }

    /**
     * Creates the base {@code fx} and its {@code twin}, see {@link #commitToBaseAndTwin}.
     */
    protected void createBaseAndTwin() throws Exception {
        execute("CREATE TABLE fx (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE twin (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    /**
     * Creates the base and its twin, see {@link #createBaseAndTwin}, and the view {@code lv} of {@code call} over
     * {@code frame}, whose column is {@code v}.
     */
    protected void createTwinnedView(String call, String frame) throws Exception {
        createBaseAndTwin();
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, sym, "
                + call + " OVER (" + frame + ") AS v FROM fx");
    }

    /**
     * Moves the simulated clock to where the next refresh pass should run: the earliest deadline a
     * view backing off after a faulting turn waits for, or {@link #CLOCK_ADVANCE_MICROS} on when no
     * view is backing off.
     */
    protected static void advanceClockToNextRefreshPass() {
        final long retryUs = nextRefreshRetryMicros();
        setCurrentMicros(retryUs != Numbers.LONG_NULL ? retryUs : currentMicros + CLOCK_ADVANCE_MICROS);
    }

    /**
     * The view's rows against {@code oracleSelect}'s, both sorted by timestamp and x, which the tie-group cases keep
     * unique.
     */
    protected static void assertTieViewEquals(String oracleSelect) throws Exception {
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + oracleSelect + ") ORDER BY 1, 3",
                "(lv) ORDER BY 1, 3",
                LOG,
                true
        );
    }

    /**
     * Runs the named seeding view's turns, one refresh pass each, until its seed completes, adding the rows
     * each turn fed to {@code fedRowsPerTurn}, which it returns.
     */
    protected static LongList driveSeedTurns(LiveViewRefreshJob job, String viewName, LongList fedRowsPerTurn) {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
        Assert.assertNotNull(instance);
        for (int turn = 0; turn < 10_000 && instance.getStateReader().getSeedState() == LiveViewState.SEED_STATE_SEEDING; turn++) {
            runSeedTurn(job, viewName, fedRowsPerTurn);
        }
        Assert.assertEquals(LiveViewState.SEED_STATE_ACTIVE, instance.getStateReader().getSeedState());
        return fedRowsPerTurn;
    }

    /**
     * Has {@code test_latched_counter()} pass the rows of the named view's base whose x column {@code isPassing}
     * accepts. Call it before the view's CREATE, whose filter takes the callback it finds.
     * {@link #clearSeedFilter} removes it after the test.
     */
    protected static LiveViewSeedSweepModel.FilterCallback installSeedFilter(String viewName, LongPredicate isPassing) {
        final LiveViewSeedSweepModel.FilterCallback callback = new LiveViewSeedSweepModel.FilterCallback(engine, viewName, isPassing);
        TestLatchedCounterFunctionFactory.reset(callback);
        return callback;
    }

    /**
     * Runs one turn of the named seeding view on the next refresh pass, and adds the rows it fed to
     * {@code fedRowsPerTurn}.
     */
    protected static void runSeedTurn(LiveViewRefreshJob job, String viewName, LongList fedRowsPerTurn) {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
        Assert.assertNotNull(instance);
        Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
        final long rowsBefore = instance.getLvRowsTotal();
        advanceClockToNextRefreshPass();
        job.run();
        drainWalQueue();
        fedRowsPerTurn.add(instance.getLvRowsTotal() - rowsBefore);
    }

    /**
     * The seed's model over the base rows {@code scanSql} reads, as {@code (ts, x)}, in the order the sweep's
     * cursor reads them: those whose x {@code isYielded} accepts, of which the view's filter passes those whose x
     * {@code isPassing} accepts.
     */
    protected static LiveViewSeedSweepModel seedSweepModel(
            String scanSql,
            LongPredicate isYielded,
            LongPredicate isPassing,
            long turnRows
    ) throws SqlException {
        try (
                RecordCursorFactory factory = select(scanSql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            return LiveViewSeedSweepModel.of(cursor, isYielded, isPassing, turnRows);
        }
    }

    /**
     * Creates view lv over {@link #TIE_SELECT} and {@code where} from the beginning, seeds it over the base as it
     * stands, {@code turnRows} rows a turn, and checks every turn's rows and the sweep's counters against the model
     * over the base rows the scan yields, those whose x {@code isYielded} accepts, of which the view passes those whose
     * x {@code isPassing} accepts. A {@code where} naming {@code test_latched_counter()} gets the filter
     * {@link #installSeedFilter} installs for {@code isPassing}, whose runs it checks against the model too. The
     * turns that skip by count are the model's, and each of their skips reads no row of the scan and decodes only the
     * frame it lands in. Last, it compares the view with {@link #TIE_SELECT} and {@code oracleWhere}, and returns the
     * model.
     */
    protected LiveViewSeedSweepModel assertTieSeedMatchesModel(
            String where,
            LongPredicate isYielded,
            LongPredicate isPassing,
            String oracleWhere,
            int turnRows
    ) throws Exception {
        final boolean hasSeedFilter = where.contains(TestLatchedCounterFunctionFactory.SIGNATURE);
        if (hasSeedFilter) {
            installSeedFilter("lv", isPassing);
        }
        final LiveViewSeedSweepModel model = seedSweepModel("SELECT ts, x FROM base", isYielded, isPassing, turnRows);
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + TIE_SELECT + where);
        final int evaluationsBefore = TestLatchedCounterFunctionFactory.getCount();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            final LiveViewSeedSkipCost seedSkipCost = LiveViewSeedSkipCost.install(job);
            final LongList fedRowsPerTurn = driveSeedTurns(job, "lv", new LongList());
            if (hasSeedFilter) {
                Assert.assertEquals("filter runs", model.evaluations, TestLatchedCounterFunctionFactory.getCount() - evaluationsBefore);
            }
            model.assertTurns(job.getStatsForTest(), fedRowsPerTurn);
            seedSkipCost.assertSkipsReadNoRow(model.countedSkipCount);
            driveRefreshToQuiescence(job);
            assertNoRefreshFaults("lv");
        }
        assertTieViewEquals(TIE_SELECT + oracleWhere);
        return model;
    }

    /**
     * A base for the tie-group cases, which {@link #insertTieRows} fills.
     */
    protected void createTieBase(String timestampType, String symbolType) throws Exception {
        tieTimestampType = timestampType;
        execute("CREATE TABLE base (ts " + timestampType + ", sym " + symbolType + ", x LONG, tag VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    /**
     * Advances the clock and drives the refresh job until it makes no further progress. Fails if the
     * job is still finding work after {@link #REFRESH_QUIESCENCE_PASSES} passes, which means the view
     * never converged and any assertion the caller makes next would be reading a half-refreshed view.
     * <p>
     * A view waiting out a refresh-retry backoff is not quiescent: the pass after it runs at the
     * view's deadline ({@link #advanceClockToNextRefreshPass}), so a fault that clears converges and
     * one that does not runs a flush-retry budget out, as a worker would leave it.
     */
    protected void driveRefreshToQuiescence(LiveViewRefreshJob job) {
        for (int i = 0; i < REFRESH_QUIESCENCE_PASSES; i++) {
            advanceClockToNextRefreshPass();
            drainWalQueue();
            boolean progressed = drainJob(job);
            drainWalQueue();
            if (!progressed && nextRefreshRetryMicros() == Numbers.LONG_NULL) {
                return;
            }
        }
        Assert.fail("live view refresh did not quiesce within " + REFRESH_QUIESCENCE_PASSES
                + " passes; the refresh job is still finding work");
    }

    /**
     * Drives the refresh job until the named view leaves the SEEDING state, then drains the WAL
     * queue so the seeded rows are visible to a reader. Fails if the view is still seeding
     * after {@link #SEED_COMPLETION_PASSES} passes.
     */
    protected void driveSeedToCompletion(LiveViewRefreshJob job, String viewName) {
        boolean completed = false;
        for (int i = 0; i < SEED_COMPLETION_PASSES; i++) {
            LiveViewInstance inst = engine.getLiveViewRegistry().getViewInstance(viewName);
            if (inst == null
                    || inst.getStateReader().getSeedState() != LiveViewState.SEED_STATE_SEEDING) {
                completed = true;
                break;
            }
            // The clock stays put while the sweep runs, unless a faulting seed turn left the view
            // backing off: the sweep resumes at the view's deadline, not on a clock that never
            // reaches it.
            drainJobThroughRetryBackoff(job);
        }
        drainWalQueue();
        if (!completed) {
            Assert.fail("seed of live view '" + viewName + "' did not complete within "
                    + SEED_COMPLETION_PASSES + " passes; the view is still SEEDING");
        }
    }

    /**
     * Drives one refresh pass at a time until the named view has a repair parked on it, so a
     * caller can read the durable state a reader would see mid-repair, or what the parked
     * session itself holds before a later turn resumes or discards it. Fails if the repair
     * never parks, which would leave every assertion after it vacuous.
     */
    protected void driveUntilParked(LiveViewRefreshJob job, String viewName) {
        for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES; pass++) {
            setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
            drainWalQueue();
            job.processNotificationsForTest();
            drainWalQueue();
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
            Assert.assertNotNull("live view '" + viewName + "' must be registered", instance);
            if (instance.getSuspendedRepair() != null) {
                return;
            }
        }
        Assert.fail("the repair on '" + viewName + "' never parked on its turn budget");
    }

    /**
     * Inserts {@code count} rows at {@code ts} into {@code table}, numbered on from {@code firstN}: x is
     * {@code xOfN} with {@code {n}} standing for the row's number, sym is 'a' where the number divides by three and
     * 'b' or 'c' otherwise, and tag is 'tag_' and its last digit.
     */
    protected void insertTieRows(String table, String ts, long firstN, long count, String xOfN) throws Exception {
        final String n = "(x + " + (firstN - 1) + ")";
        execute("INSERT INTO " + table + " SELECT '" + ts + "'::" + tieTimestampType
                + ", CASE " + n + " % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END, "
                + xOfN.replace("{n}", n) + ", 'tag_' || (" + n + " % 10) FROM long_sequence(" + count + ")");
    }

    /**
     * Whether the millisecond clock this test's engine reads - the clock the storage engine measures
     * every spin deadline against - is the simulated one the tests hand-drive through
     * {@code setCurrentMicros}, rather than the production wall clock.
     * <p>
     * True by default, because {@link io.questdb.test.cairo.CairoTestConfiguration} derives its
     * millisecond clock from the same microsecond clock {@code setCurrentMicros} moves. A subclass
     * that installs a real {@code MillisecondClock} of its own must override this and return false:
     * {@link #setUp} then leaves it {@link io.questdb.test.AbstractCairoTest#DEFAULT_SPIN_LOCK_TIMEOUT},
     * which on a real clock is genuine liveness cover rather than an artifact of the simulated one.
     * <p>
     * It describes the wiring, not every instant: the derived clock falls through to real wall time
     * while {@code currentMicros == -1}, so a simulated suite still reads real time until its first
     * {@code setCurrentMicros}.
     * <p>
     * {@link #setUp} asserts the answer against the engine's actual clock rather than trusting it,
     * so a subclass that pins a real clock and forgets to override this fails immediately instead of
     * silently inheriting a simulated-year {@code spinLockTimeout} - which is the defect the hook
     * exists to prevent.
     */
    protected boolean isMillisecondClockSimulated() {
        return true;
    }

    /**
     * Every logical timeline entry of {@code instance} as {@code (maxTimestamp, effective row
     * position)}, ascending - the ladder a resume reads to decide how many live-view rows the
     * root it selects stands on.
     * <p>
     * The position is the effective one, so it carries the suffix corrections later repairs
     * published into {@code LiveViewCheckpointRowPositionDelta} rather than only what the
     * entry itself stores.
     */
    protected LongList snapshotCheckpointLadder(LiveViewInstance instance) {
        final LongList ladder = new LongList();
        try (
                Path checkpointsDir = new Path().of(engine.getConfiguration().getDbRoot())
                        .concat(instance.getLiveViewToken())
                        .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
                LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(engine.getConfiguration());
                LiveViewCheckpointTimelineReader reader =
                        new LiveViewCheckpointTimelineReader(engine.getConfiguration());
                LiveViewCheckpointRowPositionDeltaReader deltaReader =
                        new LiveViewCheckpointRowPositionDeltaReader(engine.getConfiguration())
        ) {
            store.of(checkpointsDir);
            reader.of(checkpointsDir);
            deltaReader.of(checkpointsDir);
            try (LiveViewCheckpointGenerationPin pin = store.pin()) {
                reader.iterateAll(pin.getTimelineRootRef(), entry -> {
                    ladder.add(entry.maxTimestamp);
                    ladder.add(deltaReader.effectivePosition(pin.getRowPositionDeltaRootRef(), entry));
                });
            }
        }
        return ladder;
    }

    /**
     * Stops every live view the way a process stop does - the registry drops its instances and
     * every reader and writer goes back - then registers them again from disk and drives the
     * restart recovery to quiescence.
     */
    protected void restartLiveViewsAndRecover() {
        engine.getLiveViewRegistry().clear();
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        engine.releaseInactive();
        engine.buildViewGraphs();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
        }
    }

    /**
     * Removes every WAL directory of the base table, which is what a restore that captured the
     * applied table and not its WAL leaves behind.
     */
    protected void removeBaseWal(String baseTableName) {
        final TableToken baseToken = engine.verifyTableName(baseTableName);
        final File baseDir = new File(engine.getConfiguration().getDbRoot(), baseToken.getDirName());
        final File[] walDirs = baseDir.listFiles(f -> f.isDirectory() && f.getName().startsWith(WalUtils.WAL_NAME_BASE));
        Assert.assertNotNull(walDirs);
        Assert.assertTrue("the base must have a WAL to lose", walDirs.length > 0);
        for (File walDir : walDirs) {
            try (Path p = new Path()) {
                p.of(walDir.getAbsolutePath());
                Assert.assertTrue("could not remove " + walDir, engine.getConfiguration().getFilesFacade().rmdir(p));
            }
        }
    }

    /**
     * Retires the checkpoint timeline the seed sweep has been sealing into, so a following restart
     * has no resume source and the sweep has to re-run from offset 0 behind its skip-write floor. A
     * no-op when the view has no timeline (nothing has been sealed yet, or the sweep completed and
     * retired it).
     */
    protected void retireSeedCheckpointTimeline(LiveViewInstance instance) {
        try (Path p = new Path()) {
            p.of(engine.getConfiguration().getDbRoot())
                    .concat(instance.getLiveViewToken())
                    .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
            LiveViewCheckpointLifecycle.retireTimeline(engine.getConfiguration(), p, null, true);
        }
    }

    private static long parseBaseTimestamp(LiveViewInstance instance, String timestamp) {
        try {
            return ColumnType.getTimestampDriver(instance.getDefinition().getBaseTimestampType()).parseFloorLiteral(timestamp);
        } catch (NumericException e) {
            throw new AssertionError("not a timestamp: " + timestamp, e);
        }
    }

    private void assertZeroRowDepartureRestored(String rowsSql, String rows) throws Exception {
        assertRestoredFromTimeline("lv");
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
        assertQuery("SELECT view_status FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\nactive\n");
        assertZeroRowDepartureRows(rowsSql, rows);
        assertNoRefreshFaults("lv");
    }

    private void assertZeroRowDepartureRows(String rowsSql, String rows) throws Exception {
        assertQuery(rowsSql)
                .noLeakCheck()
                .timestamp("ts")
                .sizeMayVary()
                .returns(rows);
    }

    private LiveViewInstance restoreWitnessInstance(String viewName) {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
        Assert.assertNotNull("live view '" + viewName + "' is not registered", instance);
        Assert.assertTrue(
                "live view '" + viewName + "' has not run its restart recovery attempt yet, so it"
                        + " witnesses no route: drive refresh to quiescence first",
                instance.isCheckpointRestoreAttempted()
        );
        return instance;
    }

    /**
     * A commit that moves the view's newest rows out of it: a REPLACE_RANGE, or an upsert over a
     * deduplicating base.
     */
    @FunctionalInterface
    protected interface ZeroRowDeparture {
        void run() throws Exception;
    }
}
