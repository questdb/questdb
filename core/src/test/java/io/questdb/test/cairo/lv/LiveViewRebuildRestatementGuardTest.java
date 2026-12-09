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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.lv.LiveViewCheckpointGenerationPin;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointMetaStore;
import io.questdb.cairo.lv.LiveViewCheckpointRecoveryPhase;
import io.questdb.cairo.lv.LiveViewCheckpointRepairMarker;
import io.questdb.cairo.lv.LiveViewCheckpointRepairPlan;
import io.questdb.cairo.lv.LiveViewCheckpointRepairRoute;
import io.questdb.cairo.lv.LiveViewCheckpointRepairSession;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRebuildRestatementGuard;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.lv.LiveViewStateReader;
import io.questdb.cairo.lv.LiveViewWindow;
import io.questdb.cairo.pool.AbstractMultiTenantPool;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.TableTransactionLogFile;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static io.questdb.cairo.lv.LiveViewRefreshStats.RUNTIME_ANCHOR_REUSE_COUNT;

/**
 * The restatement guard in front of the whole-view rebuild from the applied base: what it
 * refuses, what it lets through, and what a refused rebuild leaves behind.
 * <p>
 * Every refusal case starts the same way. A base partition the view has already derived
 * rows from is dropped, and the incremental path walks past the DROP PARTITION as it always
 * has - the view keeps its rows for that day, which is the frozen-prefix contract. Then a
 * route into the whole-view rebuild opens: a restart with no timeline, a restart behind a
 * live repair marker, a base schema change the view cannot restore its accumulators past in
 * place, a lost base WAL segment. Before the guard, each of them recomputed the view from the
 * surviving base rows and replaced its output - the dropped day's rows gone, silently, with
 * the view valid throughout. Now each of them stops the view instead, and the case asserts
 * that everything the rebuild would have replaced is still there.
 * <p>
 * A base schema change that can restore in place never gets that far: it puts the
 * accumulators back from the view's own timeline and keeps refreshing, with the dropped day
 * still in the view. That case is here too, because it is the refusal the restore removes;
 * the restore itself is {@link LiveViewRuntimeRestoreTest}'s subject.
 * <p>
 * The checks are witnessed apart. Dropping the OLDEST day moves the base's earliest row
 * above the view's, which the history floor sees before the rebuild reads a row. Dropping a
 * MIDDLE day leaves the base's earliest row where it was, and the lost partition check sees
 * it, also before the rebuild reads a row: it sees a dropped day wherever it sits, including
 * an oldest day the history floor misses because the base keeps an older row the view does
 * not, and whatever the backlog adds below the view's frontier. A day the base lost and a
 * later commit put a partition back for is left to the scan's row count, unless a backlog
 * that may hold a dedup replacement stands that count down.
 * {@link LiveViewRebuildRestatementGuard#getVerdict()} names which one fired.
 * <p>
 * The pass cases matter as much: a rebuild over a base that still holds every row has to go
 * ahead exactly as before, and so does one whose backlog legitimately removes a row - both
 * are rebuilds that heal, and a guard that stopped them would trade one silent failure for a
 * loud one nobody asked for.
 */
public class LiveViewRebuildRestatementGuardTest extends AbstractLiveViewCheckpointCompatTest {
    // What the view holds once the fixture's six rows are in. ANCHOR DAILY resets each
    // account's accumulators at midnight, so day 2 carries acct-1 to 12.0 / 2.
    private static final String ALL_ROWS = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
            2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
            2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
            """;
    // The line an out-of-order repair logs when the restore of the root it resumes from fails on
    // a fault a retry may get past, and the repair hands the fault to the flush-retry accounting.
    private static final String ANCHOR_RESTORE_RETRY_LINE = "could not restore live view O3 resume anchor, retrying [view=lv, ";
    // What the view holds once the late day-two row the parked-repair cases commit has been
    // repaired in. The correction re-accumulates day two alone - ANCHOR DAILY resets acct-1
    // at midnight - so the rows are the same whether or not the base still holds its oldest
    // day: a case that drops that day first finds the view keeps it.
    private static final String CORRECTED_ROWS = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:05:00.000000Z\tacct-1\t68.0\t2
            2026-01-02T09:10:00.000000Z\tacct-1\t76.0\t3
            2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
            2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
            """;
    // The same, for the late day-three row the resume-replay cases commit. The newest checkpoint
    // below it is day three's first row, so the repair resumes from that anchor rather than
    // replaying from the correction's own day.
    private static final String CORRECTED_DAY_THREE_ROWS = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
            2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
            2026-01-03T09:05:00.000000Z\tacct-1\t80.0\t2
            2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
            """;
    // The same once ROWS_AHEAD sits above the late row too: acct-1 carries the correction's 64.0
    // through the rest of day three.
    private static final String CORRECTED_DAY_THREE_ROWS_AHEAD = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
            2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
            2026-01-03T09:05:00.000000Z\tacct-1\t80.0\t2
            2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
            2026-01-03T10:00:00.000000Z\tacct-1\t144.0\t3
            2026-01-03T10:10:00.000000Z\tacct-2\t160.0\t2
            2026-01-03T10:20:00.000000Z\tacct-1\t400.0\t4
            2026-01-03T10:30:00.000000Z\tacct-2\t672.0\t3
            """;
    private static final String CRASH_IMAGE_DIR_NAME = "lv_checkpoints_crash_image";
    // A late row in the day the runtime stands in, below that day's first sealed boundary. No
    // anchor reset sits above it before the base table ends, so its repair is a localized head
    // miss that reaches the end of the base rather than one that converges.
    private static final String EOF_CORRECTION = "INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T08:00:00.000000Z', 'acct-1', 64.0)";
    // What the view holds once EOF_CORRECTION has been repaired in, over a base that lost its
    // oldest day: day three re-accumulates acct-1 from the late row up.
    private static final String EOF_CORRECTED_ROWS = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
            2026-01-03T08:00:00.000000Z\tacct-1\t64.0\t1
            2026-01-03T09:00:00.000000Z\tacct-1\t80.0\t2
            2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
            """;
    // What the view with no window dependency holds once the fixture's six rows are in, in one
    // commit. Nothing resets the accumulators, so each account carries its whole history.
    private static final String UNLOCALIZED_ROWS = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t5.0\t2
            2026-01-02T09:10:00.000000Z\tacct-1\t13.0\t3
            2026-01-03T09:00:00.000000Z\tacct-1\t29.0\t4
            2026-01-03T09:10:00.000000Z\tacct-2\t34.0\t2
            """;
    // What that view holds once the late day-two row has been repaired in, over a base that lost
    // its oldest day. The repair replays the whole surviving base from the view boundary and
    // replaces the view from its first output row up, so the day the base lost stays in the view
    // and every row above it is recomputed without that day.
    private static final String UNLOCALIZED_CORRECTED_ROWS = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:05:00.000000Z\tacct-1\t68.0\t2
            2026-01-02T09:10:00.000000Z\tacct-1\t76.0\t3
            2026-01-03T09:00:00.000000Z\tacct-1\t92.0\t4
            2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
            """;
    // What names a checkpoint data segment inside the view's checkpoint directory. The segment a
    // repair stages carries the temporary suffix until its splice publishes it.
    private static final String DATA_SEGMENT_PATH_PART = LiveViewCheckpointLayout.DATA_DIR_NAME
            + Files.SEPARATOR
            + LiveViewCheckpointLayout.DATA_SEGMENT_PREFIX;
    // What the filtering view the dedup-backlog cases create holds before and after the base
    // replaces its first row with one the filter rejects, and the row a later commit appends.
    private static final String FILTERED_APPEND = "INSERT INTO base (ts, sym, i) VALUES ('2026-01-01T00:10:00.000000Z', 'a', 1000)";
    private static final String FILTERED_APPEND_OUTPUT = "2026-01-01T00:10:00.000000Z\ta\t1000\t2400.0\n";
    // A commit that reaches the frontier of a view holding FILTERED_TWO_DAY_ROWS, with a row the
    // filter rejects. Over a base without dedup it only adds a row.
    private static final String FILTERED_FRONTIER_COMMIT = "INSERT INTO base (ts, sym, i) VALUES ('2026-01-02T00:05:00.000000Z', 'a', -1)";
    // The same for a view holding FILTERED_LATER_DAYS_ROWS.
    private static final String FILTERED_LATER_DAYS_FRONTIER_COMMIT = "INSERT INTO base (ts, sym, i) VALUES ('2026-01-03T00:05:00.000000Z', 'a', -1)";
    // A commit below the frontier of a view holding FILTERED_LATER_DAYS_ROWS, with a row the
    // filter keeps: over a base without dedup it adds one output row to a rebuild.
    private static final String FILTERED_LATER_DAYS_LATE_ROW = "INSERT INTO base (ts, sym, i) VALUES ('2026-01-03T00:07:00.000000Z', 'a', 700)";
    // The evidence a lost partition refusal reads once a view holding FILTERED_LATER_DAYS_ROWS
    // outlives its base's second day.
    private static final String FILTERED_LATER_DAYS_LOST_DAY_EVIDENCE = "the view holds a row at 2026-01-02T00:01:00.000000Z "
            + "but the base table holds no partition between 2026-01-02T00:00:00.000000Z and 2026-01-03T00:00:00.000000Z";
    // What the filtering view holds over rows on the second and third day, while its base also
    // holds an older row on the first day that the view does not: a base that loses the second
    // day then still has a row earlier than the view's first, and the history floor is blind to
    // the loss.
    private static final String FILTERED_LATER_DAYS_ROWS = """
            ts\tsym\ti\tv
            2026-01-02T00:01:00.000000Z\ta\t297\t297.0
            2026-01-03T00:05:00.000000Z\ta\t500\t500.0
            2026-01-03T00:09:00.000000Z\ta\t900\t1400.0
            """;
    private static final String FILTERED_LATER_DAYS_ROWS_INSERT = """
            INSERT INTO base (ts, sym, i) VALUES
                ('2026-01-02T00:01:00.000000Z', 'a', 297),
                ('2026-01-03T00:05:00.000000Z', 'a', 500),
                ('2026-01-03T00:09:00.000000Z', 'a', 900)""";
    // The evidence a history floor reads once a view holding FILTERED_TWO_DAY_ROWS outlives its
    // base's first day.
    private static final String FILTERED_LOST_DAY_EVIDENCE = "the view holds rows from 2026-01-01T00:01:00.000000Z "
            + "but the base table's earliest row is at 2026-01-02T00:05:00.000000Z";
    private static final String FILTERED_REPLACED_ROWS = """
            ts\tsym\ti\tv
            2026-01-01T00:05:00.000000Z\ta\t500\t500.0
            2026-01-01T00:09:00.000000Z\ta\t900\t1400.0
            """;
    private static final String FILTERED_REPLACEMENT = "INSERT INTO base (ts, sym, i) VALUES ('2026-01-01T00:01:00.000000Z', 'a', -108)";
    private static final String FILTERED_ROWS = """
            ts\tsym\ti\tv
            2026-01-01T00:01:00.000000Z\ta\t297\t297.0
            2026-01-01T00:05:00.000000Z\ta\t500\t797.0
            2026-01-01T00:09:00.000000Z\ta\t900\t1697.0
            """;
    private static final String FILTERED_ROWS_INSERT = """
            INSERT INTO base (ts, sym, i) VALUES
                ('2026-01-01T00:01:00.000000Z', 'a', 297),
                ('2026-01-01T00:05:00.000000Z', 'a', 500),
                ('2026-01-01T00:09:00.000000Z', 'a', 900)""";
    // The evidence a lost partition refusal reads once a view holding FILTERED_THREE_DAY_ROWS
    // outlives its base's middle day.
    private static final String FILTERED_THREE_DAY_LOST_DAY_EVIDENCE = "the view holds a row at 2026-01-02T00:05:00.000000Z "
            + "but the base table holds no partition between 2026-01-02T00:00:00.000000Z and 2026-01-03T00:00:00.000000Z";
    // The same view over one row a day for three days, so a base that loses the middle day still
    // holds the view's first row, and only the row shortfall sees the loss.
    private static final String FILTERED_THREE_DAY_ROWS = """
            ts\tsym\ti\tv
            2026-01-01T00:01:00.000000Z\ta\t297\t297.0
            2026-01-02T00:05:00.000000Z\ta\t500\t500.0
            2026-01-03T00:09:00.000000Z\ta\t900\t900.0
            """;
    private static final String FILTERED_THREE_DAY_ROWS_INSERT = """
            INSERT INTO base (ts, sym, i) VALUES
                ('2026-01-01T00:01:00.000000Z', 'a', 297),
                ('2026-01-02T00:05:00.000000Z', 'a', 500),
                ('2026-01-03T00:09:00.000000Z', 'a', 900)""";
    // The same view over rows spanning two days, so a base that loses its first day holds no row
    // as early as the view's first.
    private static final String FILTERED_TWO_DAY_ROWS = """
            ts\tsym\ti\tv
            2026-01-01T00:01:00.000000Z\ta\t297\t297.0
            2026-01-02T00:05:00.000000Z\ta\t500\t500.0
            2026-01-02T00:09:00.000000Z\ta\t900\t1400.0
            """;
    private static final String FILTERED_TWO_DAY_ROWS_INSERT = """
            INSERT INTO base (ts, sym, i) VALUES
                ('2026-01-01T00:01:00.000000Z', 'a', 297),
                ('2026-01-02T00:05:00.000000Z', 'a', 500),
                ('2026-01-02T00:09:00.000000Z', 'a', 900)""";
    // The evidence a lost partition refusal reads once a view holding ALL_ROWS outlives its base's
    // middle day.
    private static final String LOST_MIDDLE_DAY_EVIDENCE = "the view holds a row at 2026-01-02T09:00:00.000000Z "
            + "but the base table holds no partition between 2026-01-02T00:00:00.000000Z and 2026-01-03T00:00:00.000000Z";
    // Commits made after the fixture's six rows, in the order the cases below make them, and the
    // view row each one produces on top of ALL_ROWS. They extend day three, so acct-1 and acct-2
    // keep accumulating from 16.0 and 32.0.
    private static final String[] ROWS_AHEAD = {
            "('2026-01-03T10:00:00.000000Z', 'acct-1', 64.0)",
            "('2026-01-03T10:10:00.000000Z', 'acct-2', 128.0)",
            "('2026-01-03T10:20:00.000000Z', 'acct-1', 256.0)",
            "('2026-01-03T10:30:00.000000Z', 'acct-2', 512.0)"
    };
    private static final String[] ROWS_AHEAD_OUTPUT = {
            "2026-01-03T10:00:00.000000Z\tacct-1\t80.0\t2\n",
            "2026-01-03T10:10:00.000000Z\tacct-2\t160.0\t2\n",
            "2026-01-03T10:20:00.000000Z\tacct-1\t336.0\t3\n",
            "2026-01-03T10:30:00.000000Z\tacct-2\t672.0\t3\n"
    };
    // The log line a rebuild writes when it stands the row shortfall down over a backlog that may
    // hold a dedup replacement, and keeps the history floor and the lost partition check.
    private static final String ROW_SHORTFALL_STAND_DOWN_LINE = "live view rebuild from the applied base checks only "
            + "the restatement guard's history floor and base partitions";
    // The two running doors into the whole-view rebuild, as their recoveries name themselves in
    // the log lines and the operator reasons a deferral or a refusal publishes.
    private static final String DRIFT_CAUSE = "base table metadata change";
    private static final String MID_DRAIN_CAUSE = "mid-drain refresh failure";
    // The errno every open of the timeline reports in the cases whose fault never clears on its
    // own: EACCES on Linux and macOS, a timeline file the process can no longer open for writing.
    // It is an OS error other than a missing file, so it reads as one a retry may get past.
    private static final int PERSISTENT_ERRNO = 13;
    // The line a recovery logs when the guard refused the rebuild behind a restore that failed on
    // an error naming no cause, and the recovery retries the restore instead of stopping the view.
    // The recovery's cause follows it.
    private static final String REFUSED_RESTORE_RETRY_LINE = "live view restore failed and its rebuild would drop rows "
            + "the view retains, retrying the restore [view=lv, cause=";
    // The restart's own door into the whole-view rebuild, as its log lines name it. A recovery
    // whose restore kept failing until the flush-retry budget ran out names the same one.
    private static final String RESTART_RESTORE_CAUSE = "timeline restore failed";
    // The line handleRefreshFailure logs when the flush-retry budget runs out on a restore that
    // failed on a fault a retry may get past, and the view takes the rebuild instead.
    private static final String RESTORE_RETRIES_EXHAUSTED_LINE = "live view refresh budget exhausted retrying a failed restore, "
            + "rebuilding from the applied base [view=lv, retryCount=";
    // The errno a restore's failed timeline open reports in the cases whose fault a retry gets
    // past: EMFILE on Linux and macOS. Any OS error other than a missing file reads the same.
    private static final int TRANSIENT_ERRNO = 24;
    // The error a restore logs for that failed open.
    private static final String TRANSIENT_RESTORE_ERROR = "io.questdb.cairo.CairoException: [" + TRANSIENT_ERRNO
            + "] could not open read-write [file=";
    // The error a restore logs for the same failed open reporting errno 0, which names no cause.
    private static final String UNCLASSIFIED_RESTORE_ERROR = "io.questdb.cairo.CairoException: [0] could not open read-write [file=";
    // The checkpoint files a truncating repair and the seals around it write: the repair's
    // marker, the seals' metadata segments and retirement queue, and the superblock. The view's
    // fused anchored state is inline in its metadata, so it writes no data segment.
    private static final ObjList<String> TRUNCATE_SYNCED_FILE_KINDS = new ObjList<>(
            LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME,
            LiveViewCheckpointLayout.META_DIR_NAME,
            LiveViewCheckpointLayout.RETIREMENT_QUEUE_FILE_NAME,
            LiveViewCheckpointLayout.TIMELINE_FILE_NAME
    );
    private static final String VIEW_ROWS_QUERY = "SELECT created_at, account_id, cumulative_sum, cumulative_count FROM lv";
    private static final LogCapture capture = new LogCapture();

    @After
    public void resetClock() {
        capture.stop();
        setCurrentMicros(-1);
    }

    @Before
    public void setUpCadence() {
        // One logical boundary per commit, so the timeline a refusal must preserve holds a
        // ladder rather than a single root.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setCurrentMicros(0);
        capture.start();
    }

    @Test
    public void testABaseSchemaChangeBehindALiveRepairMarkerIsRefused() throws Exception {
        assertMemoryLeak(() -> {
            // A deduplicating base, because its drain reads the applied base through the
            // compiled factory, and that is where a base metadata change surfaces as drift. The
            // view has no filter, so dedup cannot drop an output row and the guard compares.
            seedSixRows("DEDUP UPSERT KEYS(created_at, account_id)");
            dropPartitionAndRefresh("2026-01-01");
            // A repair whose truncated head is not yet re-sealed. It is what keeps the drift's
            // own recovery - restoring the accumulators from the timeline in place - off the
            // timeline, and so what sends it to the whole-view rebuild.
            writeRepairMarker(instance("lv"));
            final int boundariesBefore = countSealedBoundaries("lv");
            final long generationBefore = newestGeneration(instance("lv"));
            final long processedBefore = instance("lv").getLastProcessedSeqTxn();

            // A schema change the view survives: the column is one it never reads. The raw WAL
            // drain resolves columns by name and would absorb it, so the commit after it carries
            // two rows the base collapses into one. That dedup is what routes the drain through
            // the applied base, whose reader the view's compiled plan now predates: the drain
            // meets the drift, recompiles and asks for the whole-view rebuild.
            execute("ALTER TABLE tx ADD COLUMN note INT");
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 30.0), "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            capture.drain();
            capture.assertLogged("live view cannot restore its runtime from the checkpoint timeline, rebuilding from the applied base "
                    + "[view=lv, cause=base table metadata change, reason=prefix preservation repair marker present]");
            capture.assertLogged("live view rebuild from the applied base refused, it would drop rows the view retains");
            capture.assertNotLogged("live view recomputed window state from applied base");
            final LiveViewInstance instance = instance("lv");
            assertRebuildBlocked(instance, "base table metadata change");
            Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            TestUtils.assertContains(
                    instance.getCheckpointRecoveryReason(),
                    "the view holds rows from 2026-01-01T09:00:00.000000Z but the base table's earliest row is at 2026-01-02T09:00:00.000000Z"
            );

            // Nothing moved: not the rows, not the watermark, not the timeline, not the marker.
            assertViewRows(ALL_ROWS);
            Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
            Assert.assertEquals(0, instance.getCheckpointTimelineResets());
            Assert.assertEquals(
                    "a refused rebuild must not retire the timeline a restart restores from",
                    generationBefore,
                    newestGeneration(instance)
            );
            Assert.assertEquals(boundariesBefore, countSealedBoundaries("lv"));
            try (Path dir = checkpointsDir(instance)) {
                Assert.assertTrue(LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir));
            }
            assertLiveViewsReportsTheBlock();

            // The block is not durable, and neither is it lifted by one: the restart runs the
            // recovery again, meets the same marker, and the same evidence refuses its rebuild.
            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "prefix preservation repair marker present");
            assertViewRows(ALL_ROWS);
        });
    }

    @Test
    public void testABaseSchemaChangeRestoresInsteadOfRebuildingAndKeepsTheDayTheBaseLost() throws Exception {
        assertMemoryLeak(() -> {
            // The same drift as above, with nothing standing over the timeline. The recovery
            // restores the accumulators the recompile lost from the view's own newest root
            // rather than rebuilding the view from what its base holds today, so it never asks
            // the question the guard would have answered with a refusal.
            seedSixRows("DEDUP UPSERT KEYS(created_at, account_id)");
            dropPartitionAndRefresh("2026-01-01");

            execute("ALTER TABLE tx ADD COLUMN note INT");
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 30.0), "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            capture.drain();
            capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=base table metadata change");
            capture.assertNotLogged("live view rebuild from the applied base refused");
            capture.assertNotLogged("live view recomputed window state from applied base");
            Assert.assertEquals(
                    "no whole-view rebuild may have been asked for",
                    LiveViewRebuildRestatementGuard.ABSTAIN_NOT_EVALUATED,
                    guard.getAbstention()
            );
            final LiveViewInstance instance = instance("lv");
            Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
            Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
            Assert.assertEquals(0, instance.getCheckpointTimelineResets());
            Assert.assertFalse(instance.isInvalid());
            // The day the base lost is still in the view, and the commit that met the drift is
            // materialized on top of the accumulation the restore put back - with no restart.
            final String resumedRows = ALL_ROWS + "2026-01-03T10:00:00.000000Z\tacct-1\t80.0\t2\n";
            assertViewRows(resumedRows);

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertNoRefreshFaults("lv");
            assertViewRows(resumedRows);
        });
    }

    @Test
    public void testALostBaseWalRederiveIsRefusedRatherThanInvalidated() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            // The base moves on while the view does not see it: a commit and the loss of the
            // oldest day, both applied to the base table only. This is the lag a backup
            // captures, and its restore brings back the table without the WAL that carried it.
            execute("INSERT INTO tx VALUES ('2026-01-03T10:00:00.000000Z', 'acct-1', 64.0)");
            execute("ALTER TABLE tx DROP PARTITION LIST '2026-01-01'");
            drainWalQueue();
            final long processedBefore = instance("lv").getLastProcessedSeqTxn();
            shutdown();
            removeBaseWal("tx");

            final LiveViewRebuildRestatementGuard guard = restart();

            capture.drain();
            capture.assertLogged("live view rebuild from the applied base refused, it would drop rows the view retains");
            capture.assertNotLogged("live view re-derived from the applied base after base WAL loss");
            final LiveViewInstance instance = instance("lv");
            // The re-derive is the last step before a durable invalidation. A refusal is not a
            // failure, so the view stops without being invalidated, and the restart the operator
            // runs after bringing the WAL back takes it up again.
            assertRebuildBlocked(instance, "base WAL segment missing");
            // The backlog the re-derive folds in is exactly what cannot be read. A base that is
            // neither a materialized view nor deduplicating under a filter has no commit there
            // that could remove a row legitimately, so the guard compares anyway - and refuses
            // on the floor, before the re-derive reads a row.
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            assertViewRows(ALL_ROWS);
            Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
            assertLiveViewsReportsTheBlock();
        });
    }

    @Test
    public void testALostBaseWalRederiveBehindTheViewsLeadComparesAndRefuses() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final long processedBefore = instance.getLastProcessedSeqTxn();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // An un-flushed lead that runs one commit past the base's apply: the first commit
                // is applied before the view drains it, the second is not. The base's applied head
                // then sits strictly between the view's flushed watermark and its lead, which is
                // what lets the re-derive below run at all, and it pins that head.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                drainJob(job);
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
                drainJob(job);
                Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(processedBefore + 2, instance.getRefreshedUpToSeqTxn());
                // A third commit whose WAL segment is lost before anything applies or drains it.
                commitThroughASecondWalAndLoseIt(ROWS_AHEAD[2]);

                // The drain fails on the lost segment until the retry budget runs out, and the
                // re-derive that follows pins the base's applied head, one commit behind the lead.
                // That used to stand the guard down as a snapshot behind the view. The lead is not
                // in the view's table, though, and the re-derive drops it, so the snapshot holds
                // every commit the table does and the guard compares.
                final int drainsToExhaustTheBudget = engine.getConfiguration().getLiveViewFlushRetryMax() + 1;
                for (int i = 0; i < drainsToExhaustTheBudget; i++) {
                    failDrainOnTheLostSegment(job, processedBefore + 3);
                }
                guard = job.rebuildRestatementGuardForTest();
            }

            capture.drain();
            capture.assertLogged("live view rebuild from the applied base refused, it would drop rows the view retains");
            capture.assertNotLogged("live view re-derived from the applied base after base WAL loss");
            capture.assertNotLogged("live view rebuild from the applied base runs without the restatement guard");
            capture.assertNotLogged("live view rebuild from the applied base waits for the base table");
            assertRebuildBlocked(instance, "base WAL segment missing");
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            Assert.assertEquals(6, guard.getDurableRows());
            Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
            Assert.assertFalse("a refused re-derive must not invalidate the view", instance.isInvalid());
            // A view stopped at a running door keeps serving its in-memory lead.
            assertViewRows(ALL_ROWS + rowsAheadOutput(2));
        });
    }

    @Test
    public void testAPeerTurnThatStopsTheViewAheadOfTheLatchLeavesItsWatermarksAlone() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final TableToken viewToken = engine.verifyTableName("lv");
            final long processedBefore = instance.getLastProcessedSeqTxn();
            final long appliedBefore = instance.getAppliedWatermark();
            final long consumedBefore = instance.getStateReader().getLvConsumedSeqTxn();
            final String durableBefore;
            final boolean isWork;
            try (
                    LiveViewRefreshJob peer = new LiveViewRefreshJob(0, engine, 1);
                    LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)
            ) {
                // The fixture of testALostBaseWalRederiveBehindTheViewsLeadComparesAndRefuses: an
                // un-flushed lead two commits past the flushed watermark, and a third commit whose
                // WAL segment is lost before anything applies or drains it.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                drainJob(peer);
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
                drainJob(peer);
                Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(processedBefore + 2, instance.getRefreshedUpToSeqTxn());
                commitThroughASecondWalAndLoseIt(ROWS_AHEAD[2]);
                // Every failed drain but the last. The last one exhausts the retry count budget,
                // and its re-derive is refused and stops the view.
                final int drainsAheadOfTheLast = engine.getConfiguration().getLiveViewFlushRetryMax() - 1;
                for (int i = 0; i < drainsAheadOfTheLast; i++) {
                    failDrainOnTheLostSegment(peer, processedBefore + 3);
                }
                Assert.assertFalse("the view must still be running", instance.isCheckpointRecoveryBlocked());
                durableBefore = durableWatermarks(viewToken);

                // The clock reaches the deadline the last failed drain armed, which is also past
                // FLUSH EVERY, so a turn over the running view flushes its lead. This worker's turn
                // passes every guard it runs ahead of the refresh latch with the view running, and
                // the peer's turn wins the latch in between: its drain fails on the lost segment
                // for the last time, and the re-derive that follows is refused and stops the view.
                setCurrentMicros(nextRefreshRetryMicros());
                hooks(job).setSimulatePeerTurnBeforeRefreshLatch(
                        () -> failDrainOnTheLostSegment(peer, processedBefore + 3)
                );
                // A stopped view neither refreshes nor publishes. The turn that takes the latch
                // after the peer released it must find the view stopped, rather than flush the
                // lead the refusal dropped from the count and advance the watermarks over rows no
                // commit wrote.
                isWork = job.run();
            }

            capture.drain();
            capture.assertLogged("live view rebuild from the applied base refused, it would drop rows the view retains");
            // The peer turn ran inside the window: nothing else fails the drain for the last time.
            assertRebuildBlocked(instance, "base WAL segment missing");
            Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
            Assert.assertEquals(appliedBefore, instance.getAppliedWatermark());
            Assert.assertEquals(consumedBefore, instance.getStateReader().getLvConsumedSeqTxn());
            Assert.assertEquals("_lv.s must hold the watermarks the view stopped at", durableBefore, durableWatermarks(viewToken));
            final long baseApplied = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("tx")).getWriterTxn();
            assertQuery("SELECT last_processed_seqtxn, applied_watermark, lv_consumed_seqtxn, lag_seqtxn "
                    + "FROM live_views() WHERE view_name = 'lv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("last_processed_seqtxn\tapplied_watermark\tlv_consumed_seqtxn\tlag_seqtxn\n"
                            + processedBefore + '\t' + appliedBefore + '\t' + consumedBefore + '\t'
                            + (baseApplied - processedBefore) + '\n');
            assertLiveViewsReportsTheBlock();
            // A view stopped at a running door keeps serving its in-memory lead.
            assertViewRows(ALL_ROWS + rowsAheadOutput(2));
            Assert.assertFalse("a turn over a stopped view must report no work", isWork);
        });
    }

    @Test
    public void testARebuildOverACompleteBasePassesTheGuard() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            shutdown();
            removeTimeline();

            engine.buildViewGraphs();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
                // The heal is a whole-view rebuild through the primary runtime, published as
                // one replacement of the view's whole range.
                Assert.assertEquals(1, job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_VIEW_REBUILD));
                LiveViewCheckpointRepairRouteTest.assertLastRepairRoute(
                        job,
                        LiveViewCheckpointRepairRoute.ROUTE_VIEW_REBUILD,
                        LiveViewCheckpointRepairRoute.RUNTIME_PRIMARY_REPLACED,
                        LiveViewCheckpointRepairRoute.PUBLICATION_REPLACE_RANGE
                );
            }

            // The rebuild that heals a lost timeline over a base that still has every row goes
            // ahead exactly as it did before the guard - compared, and found to reproduce every
            // row the view held.
            assertRebuiltFromAppliedBase("lv");
            final LiveViewInstance instance = instance("lv");
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_NONE, guard.getVerdict());
            Assert.assertEquals(6, guard.getDurableRows());
            Assert.assertEquals(6, guard.getReproducedRows());
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS);
            capture.drain();
            capture.assertNotLogged("live view rebuild from the applied base refused");
        });
    }

    @Test
    public void testARestartBehindARepairMarkerRefusesARebuildThatWouldDropAMiddleDay() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            // The MIDDLE day: the base's earliest row stays where it was, so the history floor
            // has nothing to see, and the base partition the view's rows lost is what tells.
            dropPartitionAndRefresh("2026-01-02");
            // A crash in the middle of a prefix-preserving repair leaves this marker, and the
            // restart that finds it live rebuilds rather than trust the timeline under it.
            writeRepairMarker(instance("lv"));
            final long generationBefore = newestGeneration(instance("lv"));
            final int boundariesBefore = countSealedBoundaries("lv");
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            final LiveViewInstance instance = instance("lv");
            assertRebuildBlocked(instance, "prefix preservation repair marker present");
            Assert.assertEquals("rebuild_blocked", LiveViewCheckpointRecoveryPhase.routeName(instance.getCheckpointRestoreRoute()));
            Assert.assertEquals(1, instance.getCheckpointRebuildAttempts());
            Assert.assertEquals(0, instance.getCheckpointTimelineResets());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_LOST_PARTITION, guard.getVerdict());
            Assert.assertEquals("the lost partition check needs no scan", 0, guard.getReproducedRows());
            TestUtils.assertContains(instance.getCheckpointRecoveryReason(), LOST_MIDDLE_DAY_EVIDENCE);
            // The refusal came ahead of the scan and of the retire the rebuild owed, so the
            // marker and the timeline under it are exactly as the crash left them.
            assertViewRows(ALL_ROWS);
            Assert.assertEquals(generationBefore, newestGeneration(instance));
            Assert.assertEquals(boundariesBefore, countSealedBoundaries("lv"));
            try (Path dir = checkpointsDir(instance)) {
                Assert.assertTrue(
                        "the marker must survive for the next restart to meet",
                        LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
                );
            }
            assertNoRefreshFaults("lv");
            capture.drain();
            capture.assertNotLogged("live view O3 head-miss replay completed");
        });
    }

    @Test
    public void testARestartBehindARepairMarkerRefusesARebuildWhoseBacklogHidesTheMiddleDayTheBaseLost() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-02");
            // As many late rows as the lost day held, below the view's frontier and in a day the
            // base still holds. The base applies them and the view never consumes them, so the
            // rebuild reproduces them where the lost rows stood and its row count comes out even:
            // six rows for the six the view holds. Only the base partition the view's rows lost
            // tells the two apart.
            applyUnconsumedBacklog("""
                    INSERT INTO tx (created_at, account_id, amount) VALUES
                        ('2026-01-03T08:00:00.000000Z', 'acct-1', 64.0),
                        ('2026-01-03T08:30:00.000000Z', 'acct-2', 128.0)""");
            writeRepairMarker(instance("lv"));
            final long generationBefore = newestGeneration(instance("lv"));
            final int boundariesBefore = countSealedBoundaries("lv");
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            final LiveViewInstance instance = instance("lv");
            assertRebuildBlocked(instance, "prefix preservation repair marker present");
            Assert.assertEquals("rebuild_blocked", LiveViewCheckpointRecoveryPhase.routeName(instance.getCheckpointRestoreRoute()));
            Assert.assertEquals(1, instance.getCheckpointRebuildAttempts());
            Assert.assertEquals(0, instance.getCheckpointTimelineResets());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_LOST_PARTITION, guard.getVerdict());
            Assert.assertEquals("the lost partition check needs no scan", 0, guard.getReproducedRows());
            TestUtils.assertContains(instance.getCheckpointRecoveryReason(), LOST_MIDDLE_DAY_EVIDENCE);
            assertViewRows(ALL_ROWS);
            Assert.assertEquals(generationBefore, newestGeneration(instance));
            Assert.assertEquals(boundariesBefore, countSealedBoundaries("lv"));
            try (Path dir = checkpointsDir(instance)) {
                Assert.assertTrue(
                        "the marker must survive for the next restart to meet",
                        LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
                );
            }
            assertNoRefreshFaults("lv");
            capture.drain();
            capture.assertNotLogged("live view O3 head-miss replay completed");
            capture.assertNotLogged("live view rebuild from the applied base runs without the restatement guard");
            capture.assertNotLogged(ROW_SHORTFALL_STAND_DOWN_LINE);

            // The next restart asks the same question and gets the same answer.
            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "prefix preservation repair marker present");
            assertViewRows(ALL_ROWS);
        });
    }

    @Test
    public void testARestartBehindARepairMarkerRefusesARebuildOverADayTheBacklogPutBackWithFewerRows() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-02");
            // One row back into the day the base lost, which the base applies and the view never
            // consumes. The base's earliest row stays where it was and the day has a partition
            // again, so neither the history floor nor the lost partition check has anything to
            // see: only the recompute's own row count does, one row for the two the view holds
            // of that day.
            applyUnconsumedBacklog("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:05:00.000000Z', 'acct-1', 64.0)");
            writeRepairMarker(instance("lv"));
            final long generationBefore = newestGeneration(instance("lv"));
            final int boundariesBefore = countSealedBoundaries("lv");
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            final LiveViewInstance instance = instance("lv");
            assertRebuildBlocked(instance, "prefix preservation repair marker present");
            Assert.assertEquals("rebuild_blocked", LiveViewCheckpointRecoveryPhase.routeName(instance.getCheckpointRestoreRoute()));
            Assert.assertEquals(1, instance.getCheckpointRebuildAttempts());
            Assert.assertEquals(0, instance.getCheckpointTimelineResets());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_ROW_SHORTFALL, guard.getVerdict());
            Assert.assertEquals(5, guard.getReproducedRows());
            TestUtils.assertContains(
                    instance.getCheckpointRecoveryReason(),
                    "the rebuild reproduces 5 of the 6 rows the view holds up to 2026-01-03T09:10:00.000000Z"
            );
            // The refusal came after the scan, with the replacement staged in the view's WAL
            // writer: closing the writer rolled it back, and the retire the rebuild owed never
            // ran, so the marker and the timeline under it are exactly as the crash left them.
            assertViewRows(ALL_ROWS);
            Assert.assertEquals(generationBefore, newestGeneration(instance));
            Assert.assertEquals(boundariesBefore, countSealedBoundaries("lv"));
            try (Path dir = checkpointsDir(instance)) {
                Assert.assertTrue(
                        "the marker must survive for the next restart to meet",
                        LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
                );
            }
            assertNoRefreshFaults("lv");
            capture.drain();
            capture.assertNotLogged("live view O3 head-miss replay completed");
        });
    }

    @Test
    public void testACrashDuringAParkedRepairRestoresOverTheDayTheBaseLost() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            parkRepairAndRestart(true);
        });
    }

    @Test
    public void testARestartDuringAParkedRepairRestoresOverTheDayTheBaseLost() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            parkRepairAndRestart(false);
        });
    }

    @Test
    public void testACrashDuringAParkedTruncatingRepairRestoresOverTheDayTheBaseLost() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            parkTruncatingRepairAndRestart(true);
        });
    }

    @Test
    public void testARestartDuringAParkedRepairWithNoCaptureRestoresOverTheDayTheBaseLost() throws Exception {
        // The other way into the truncate: the splice's capture cannot open, here because its
        // repair descriptor cannot be published, so the repair holds nothing to splice through.
        final AtomicBoolean isArmed = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (isArmed.get() && Utf8s.containsAscii(to, Files.SEPARATOR + LiveViewCheckpointLayout.REPAIR_DIR_NAME
                        + Files.SEPARATOR + LiveViewCheckpointLayout.REPAIR_DESCRIPTOR_PREFIX)) {
                    isArmed.set(false);
                    return Files.FILES_RENAME_ERR_OTHER;
                }
                return super.rename(from, to);
            }
        };
        assertMemoryLeak(ff, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            isArmed.set(true);
            parkRepairAndRestart(false);
            Assert.assertFalse("the descriptor fault must have fired", isArmed.get());
            capture.drain();
            capture.assertLogged("live view checkpoint timeline repair capture unavailable, truncating instead [view=lv");
            capture.assertLogged("live view O3 repair yielded on its turn budget [view=lv");
            capture.assertNotLogged("live view rebuild from the applied base refused");
        });
    }

    @Test
    public void testARestartDuringAParkedTruncatingRepairRestoresOverTheDayTheBaseLost() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            parkTruncatingRepairAndRestart(false);
        });
    }

    @Test
    public void testALocalizedNoPrefixRepairsReplacementCommitFaultRestoresInPlaceOverALostMiddleDay() throws Exception {
        // An EOF localized repair holding no capture whose output floor sits below every root has
        // no prefix to keep and replays through the primary runtime (dirtying window state). It
        // writes a pre-commit repair marker with the view's current seqTxn and defers retiring the
        // timeline until after the replacement commit lands. A commit fault therefore leaves the
        // timeline untouched and the marker stale under the unchanged seqTxn, so in-place recovery
        // restores the runtime from the timeline instead of stranding the view in REBUILD_BLOCKED
        // over the lost middle day.
        final ReplacementCommitFault fault = new ReplacementCommitFault();
        assertMemoryLeak(fault, () -> {
            execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL, amount DOUBLE) "
                    + "TIMESTAMP(created_at) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM '2025-12-25T00:00:00.000000Z' AS "
                    + "SELECT created_at, account_id, sum(amount) OVER w AS cumulative_sum, "
                    + "count(account_id) OVER w AS cumulative_count "
                    + "FROM tx WINDOW w AS (PARTITION BY account_id ORDER BY created_at "
                    + "RANGE BETWEEN 3 DAY PRECEDING AND CURRENT ROW)");
            final String[] rows = {
                    "'2026-01-01T09:00:00.000000Z', 'acct-1', 1.0",
                    "'2026-01-01T09:10:00.000000Z', 'acct-2', 2.0",
                    "'2026-01-02T09:00:00.000000Z', 'acct-1', 4.0",
                    "'2026-01-02T09:10:00.000000Z', 'acct-1', 8.0",
                    "'2026-01-03T09:00:00.000000Z', 'acct-1', 16.0",
                    "'2026-01-03T09:10:00.000000Z', 'acct-2', 32.0"
            };
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                for (String row : rows) {
                    execute("INSERT INTO tx (created_at, account_id, amount) VALUES (" + row + ")");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                }
            }
            Assert.assertEquals("one boundary per commit", 6, countSealedBoundaries("lv"));
            execute("ALTER TABLE tx DROP PARTITION LIST '2026-01-02'");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
            final LiveViewInstance instance = instance("lv");
            final TableToken lvToken = instance.getLiveViewToken();
            final long processedBefore = instance.getLastProcessedSeqTxn();
            final long generationBefore = newestGeneration(instance);
            final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(lvToken);
            // With RANGE 3 DAY and START FROM 2025-12-25: L=2025-12-29T08:55 > START FROM,
            // R=2026-01-01T08:55 < first root (09:00), and H=2026-01-04T08:55 > frontier
            // (2026-01-03T09:10), so the repair is EOF localized and replays through the primary
            // runtime while the dropped middle day keeps the restatement guard armed.
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-01T08:55:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            final String expectedRowsAfterRepair = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T08:55:00.000000Z\tacct-1\t64.0\t1
                    2026-01-01T09:00:00.000000Z\tacct-1\t65.0\t2
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-03T09:00:00.000000Z\tacct-1\t81.0\t3
                    2026-01-03T09:10:00.000000Z\tacct-2\t34.0\t2
                    """;
            final boolean[] isMarkerOnDiskAtFault = {false};
            final long[] generationAtFault = {Numbers.LONG_NULL};
            final long[] lvSeqTxnAtFault = {Numbers.LONG_NULL};
            try (Path checkpoints = checkpointsDir(instance).slash()) {
                final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                fault.arm(() -> {
                    isMarkerOnDiskAtFault[0] = LiveViewCheckpointRepairMarker.exists(ff, checkpoints);
                    generationAtFault[0] = newestGeneration(instance);
                    lvSeqTxnAtFault[0] = engine.getTableSequencerAPI().lastTxn(lvToken);
                });
                CairoEngine.setRoleSwitchMintObserver(fault::onMint);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                } finally {
                    CairoEngine.setRoleSwitchMintObserver(null);
                }
                Assert.assertTrue("the localized no-prefix repair must reach its marker-guarded commit", fault.hasFired());
                Assert.assertTrue("the marker must be durable ahead of the commit", isMarkerOnDiskAtFault[0]);
                Assert.assertEquals("nothing may publish or retire ahead of the commit", generationBefore, generationAtFault[0]);
                Assert.assertEquals("the fault must land ahead of the commit", lvSeqTxnBefore, lvSeqTxnAtFault[0]);
                capture.drain();
                Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
                capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=" + MID_DRAIN_CAUSE);
                capture.assertNotLogged("live view rebuild from the applied base refused");
                capture.assertLogged("live view O3 head miss declined the checkpoint splice, truncating instead [view=lv");
                capture.assertLogged("localized=true");
                capture.assertLogged("runtimeStatePreserved=false");
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("the commit fault is the one fault", 1, instance.getRefreshFaultCount());
                Assert.assertEquals("the retry must consume the correction", processedBefore + 1, instance.getLastProcessedSeqTxn());
                Assert.assertFalse("the completed repair owes no marker", LiveViewCheckpointRepairMarker.exists(ff, checkpoints));
                assertViewRows(expectedRowsAfterRepair);
                shutdown();
            }

            restart();
            assertRestoredFromTimeline("lv");
            final LiveViewInstance restored = instance("lv");
            Assert.assertFalse("the view must keep refreshing", restored.isCheckpointRecoveryBlocked());
            Assert.assertEquals("the correction must stay consumed", processedBefore + 1, restored.getLastProcessedSeqTxn());
            assertViewRows(expectedRowsAfterRepair);
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testACrashAtALocalizedNoPrefixRepairsReplacementCommitRestoresOverALostMiddleDay() throws Exception {
        // Same no-prefix localized window across a restart: the crash lands after the pre-commit
        // marker is durable and before the replacement commit lands. Restart reads the marker as
        // stale under the unchanged seqTxn, clears it, restores from the timeline, and retries the
        // localized repair cleanly without losing the dropped middle day.
        final ReplacementCommitFault fault = new ReplacementCommitFault();
        assertMemoryLeak(fault, () -> failLocalizedNoPrefixReplacementCommitOverALostMiddleDay(fault));
    }

    @Test
    public void testACrashBetweenALocalizedNoPrefixRepairsCommitAndItsRetireRebuildsBehindTheMarker() throws Exception {
        // The post-commit side of the deferred retire on a localized repair with no surviving
        // prefix: once the replacement commits, the view's WAL moves past the marker's recorded
        // seqTxn while the timeline still stands on disk. A crash before the post-commit retire
        // must leave the marker live so restart refuses to restore the stale roots.
        final RetireAfterCommitWitness witness = new RetireAfterCommitWitness();
        assertMemoryLeak(witness, () -> {
            seedSixRows("");
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
            final LiveViewInstance instance = instance("lv");
            final TableToken lvToken = instance.getLiveViewToken();
            final long generationBefore = newestGeneration(instance);
            final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(lvToken);
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-01T08:55:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            final boolean[] isMarkerOnDiskAtCrash = {false};
            final long[] generationAtCrash = {Numbers.LONG_NULL};
            final long[] lvSeqTxnAtCrash = {Numbers.LONG_NULL};
            try (
                    Path crashImage = new Path().of(engine.getConfiguration().getDbRoot()).concat(CRASH_IMAGE_DIR_NAME).slash();
                    Path checkpoints = checkpointsDir(instance).slash()
            ) {
                final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                witness.arm(() -> {
                    isMarkerOnDiskAtCrash[0] = LiveViewCheckpointRepairMarker.exists(ff, checkpoints);
                    generationAtCrash[0] = newestGeneration(instance);
                    lvSeqTxnAtCrash[0] = engine.getTableSequencerAPI().lastTxn(lvToken);
                    TestUtils.copyDirectory(checkpoints, crashImage, engine.getConfiguration().getMkDirMode());
                });
                CairoEngine.setRoleSwitchMintObserver(witness::onMint);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                } finally {
                    CairoEngine.setRoleSwitchMintObserver(null);
                }
                Assert.assertTrue("the deferred retire must run after the replacement commit", witness.hasFired());
                Assert.assertTrue("the pre-commit marker must still stand ahead of the retire", isMarkerOnDiskAtCrash[0]);
                Assert.assertEquals("the timeline must stand at its pre-repair generation until retired", generationBefore, generationAtCrash[0]);
                Assert.assertTrue("the replacement commit must have landed before the retire", lvSeqTxnAtCrash[0] > lvSeqTxnBefore);
                shutdown();
                Assert.assertTrue(ff.rmdir(checkpoints));
                TestUtils.copyDirectory(crashImage, checkpoints, engine.getConfiguration().getMkDirMode());
                Assert.assertTrue(ff.rmdir(crashImage));
            }
            restart();
            capture.drain();
            capture.assertLogged("live view restart rebuilding from applied base [view=lv, cause=prefix preservation repair marker present");
            assertRebuiltFromAppliedBase("lv");
            final LiveViewInstance restored = instance("lv");
            Assert.assertFalse(restored.isCheckpointRecoveryBlocked());
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T08:55:00.000000Z\tacct-1\t64.0\t1
                    2026-01-01T09:00:00.000000Z\tacct-1\t65.0\t2
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
                    2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
                    """);
        });
    }

    @Test
    public void testATruncatingRepairsReplacementCommitFaultKeepsItsMarkerLive() throws Exception {
        // The truncating arm of the replacement commit fault. Its marker records the view's
        // seqTxn as the splice's does, and the view's WAL still ends there after the fault, but
        // the truncate it guards publishes a generation ahead of the commit. The truncated head's
        // watermark still names the discarded head, so a restore standing on it would rehydrate
        // wrong state: the marker must stay live, in place and across a restart, and the rebuild
        // it sends the view to is refused over the day the base lost.
        final ReplacementCommitFault fault = new ReplacementCommitFault();
        assertMemoryLeak(fault, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
            final LiveViewInstance instance = instance("lv");
            final TableToken lvToken = instance.getLiveViewToken();
            final long processedBefore = instance.getLastProcessedSeqTxn();
            final long generationBefore = newestGeneration(instance);
            final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(lvToken);
            execute(EOF_CORRECTION);
            drainWalQueue();
            final long[] generationAtFault = {Numbers.LONG_NULL};
            final long[] recordedLvSeqTxn = {Numbers.LONG_NULL};
            try (Path checkpoints = checkpointsDir(instance)) {
                fault.arm(() -> {
                    generationAtFault[0] = newestGeneration(instance);
                    recordedLvSeqTxn[0] = LiveViewCheckpointRepairMarker.readLvSeqTxn(engine.getConfiguration(), checkpoints);
                });
                CairoEngine.setRoleSwitchMintObserver(fault::onMint);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                } finally {
                    CairoEngine.setRoleSwitchMintObserver(null);
                }
                Assert.assertTrue("the repair must have reached its replacement commit", fault.hasFired());
                Assert.assertTrue(
                        "a live marker must survive the refused rebuild",
                        LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), checkpoints)
                );
            }
            Assert.assertEquals("the truncate publishes ahead of the commit", generationBefore + 1, generationAtFault[0]);
            Assert.assertEquals("the marker records the seqTxn the commit follows", lvSeqTxnBefore, recordedLvSeqTxn[0]);
            Assert.assertEquals("the failed commit must not land", lvSeqTxnBefore, engine.getTableSequencerAPI().lastTxn(lvToken));
            capture.drain();
            capture.assertLogged("live view O3 head miss declined the checkpoint splice, truncating instead [view=lv");
            capture.assertLogged("live view cannot restore its runtime from the checkpoint timeline, rebuilding from the applied base "
                    + "[view=lv, cause=mid-drain refresh failure, reason=prefix preservation repair marker present]");
            assertRebuildBlocked(instance, MID_DRAIN_CAUSE);
            Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
            assertViewRows(ALL_ROWS);

            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "prefix preservation repair marker present");
            assertViewRows(ALL_ROWS);
        });
    }

    @Test
    public void testATruncatingRepairThatResumesInProcessTruncatesAtItsCommit() throws Exception {
        // A localized repair holding no capture owes the prefix truncate at its replacement
        // commit, and a repair that parks reaches that commit only on the turn that resumes it.
        // A resumed turn that skipped the truncate would leave the roots at or above the output
        // floor in place, describing the output the commit replaced, under a generation that
        // does not cover the correction: every restart would then replay the correction over
        // those stale roots.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
            // One base row per repair turn, so the repair over day two parks before it commits.
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
            seedSixRows("");
            final LiveViewInstance instance = instance("lv");
            final long processedBefore = instance.getLastProcessedSeqTxn();
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:05:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            try (
                    Path checkpoints = checkpointsDir(instance);
                    LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)
            ) {
                driveUntilParked(job, "lv");
                // The turn that parked moved nothing durable, so the truncate is still owed.
                Assert.assertEquals("a parked repair must not truncate", 6, countSealedBoundaries("lv"));
                Assert.assertFalse(
                        "a parked repair owes no repair marker",
                        LiveViewCheckpointRepairMarker.exists(ff, checkpoints)
                );

                driveRefreshToQuiescence(job);

                Assert.assertNull("the repair must have resumed to its commit", instance.getSuspendedRepair());
                Assert.assertFalse(
                        "the post-replay seal must resolve the truncate's marker",
                        LiveViewCheckpointRepairMarker.exists(ff, checkpoints)
                );
            }
            capture.drain();
            capture.assertLogged("live view O3 head miss declined the checkpoint splice, truncating instead [view=lv");
            capture.assertLogged("live view O3 repair yielded on its turn budget [view=lv");
            Assert.assertEquals("the resumed turn must consume the correction", processedBefore + 1, instance.getLastProcessedSeqTxn());
            Assert.assertEquals("no capture, no splice", 0, instance.getCheckpointRepairRootsVersioned());
            assertViewRows(CORRECTED_ROWS);
            assertNoRefreshFaults("lv");
            // The truncate kept the three roots below the correction and dropped the three at or
            // above it, and the post-replay seal added the head root the restart restores from.
            Assert.assertEquals(4, countSealedBoundaries("lv"));
            try (LiveViewCheckpointMetaStore store = openStore(instance)) {
                Assert.assertEquals(
                        "the published generation must cover the correction",
                        instance.getLastProcessedSeqTxn(),
                        store.getSuperblock().normalizedBaseSeqTxn
                );
            }

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            final LiveViewInstance restored = instance("lv");
            Assert.assertEquals(
                    "the restart must find the correction already covered and replay nothing",
                    0,
                    restored.getO3BoundaryReplayRows() + restored.getO3ResumeReplayRows()
            );
            Assert.assertFalse(restored.isCheckpointRecoveryBlocked());
            assertViewRows(CORRECTED_ROWS);
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testATruncatingRepairThatResumesInProcessTruncatesAtItsCommitInAsyncCommitMode() throws Exception {
        assertCheckpointFilesSyncInCommitMode(
                "async",
                TRUNCATE_SYNCED_FILE_KINDS,
                this::testATruncatingRepairThatResumesInProcessTruncatesAtItsCommit
        );
    }

    @Test
    public void testATruncatingRepairThatResumesInProcessTruncatesAtItsCommitInSyncCommitMode() throws Exception {
        assertCheckpointFilesSyncInCommitMode(
                "sync",
                TRUNCATE_SYNCED_FILE_KINDS,
                this::testATruncatingRepairThatResumesInProcessTruncatesAtItsCommit
        );
    }

    @Test
    public void testARestartDuringAParkedCopyAsideRepairRestoresOverTheDayTheBaseLost() throws Exception {
        // The copy-aside arm of the truncate. With the isolated runtime turned off, the converging
        // repair over day two replays through the primary runtime and takes that runtime's state
        // aside before it wipes it, so the discard puts the state back rather than leaving the
        // runtime dirty.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_ISOLATED_RUNTIME_ENABLED, "false");
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
            parkRepairAndRestart(
                    false,
                    "INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:05:00.000000Z', 'acct-1', 64.0)",
                    CORRECTED_ROWS,
                    parked -> {
                        final LiveViewCheckpointRepairSession session = parked.getSuspendedRepair();
                        Assert.assertTrue("the repair must converge", session.getPlan().isRuntimeStatePreserved());
                        Assert.assertTrue("the repair must copy the primary runtime aside", session.getOverlay().isCaptured());
                        Assert.assertNull("the repair must have no isolated runtime to replay through", parked.getRepairRuntime());
                    }
            );
            capture.drain();
            capture.assertLogged("live view O3 head miss declined the checkpoint splice, truncating instead [view=lv");
            capture.assertLogged("live view O3 repair yielded on its turn budget [view=lv");
            capture.assertNotLogged("live view rebuild from the applied base refused");
        });
    }

    @Test
    public void testARestartDuringAParkedRepairReachingTheBaseEndRestoresOverTheDayTheBaseLost() throws Exception {
        // The EOF arm of the truncate. The late row lands in the day the runtime stands in, so no
        // anchor reset sits above it before the base table ends: the localized repair reaches the
        // end of the base, replays through the primary runtime and leaves that runtime dirty. It
        // also enters straight from o3Replay rather than from the segment loop, because its day is
        // the active segment rather than a closed one.
        assertMemoryLeak(() -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
            parkRepairAndRestart(false, EOF_CORRECTION, EOF_CORRECTED_ROWS, parked -> {
                final LiveViewCheckpointRepairPlan plan = parked.getSuspendedRepair().getPlan();
                Assert.assertTrue("the repair must be localized", plan.isLocalized());
                Assert.assertFalse("the repair must reach the end of the base", plan.isRuntimeStatePreserved());
                Assert.assertTrue("the repair must replay through the primary runtime", parked.isWindowStateDirty());
            });
            capture.drain();
            capture.assertLogged("resumeFromAnchor=false");
            capture.assertLogged("live view O3 head miss declined the checkpoint splice, truncating instead [view=lv");
            capture.assertLogged("live view O3 repair yielded on its turn budget [view=lv");
            capture.assertNotLogged("live view segment repair [view=lv");
            capture.assertNotLogged("live view rebuild from the applied base refused");
        });
    }

    @Test
    public void testATruncatingResumeSealsOnlyTheKeysItsReplayTouched() throws Exception {
        // A resume holding no capture truncates the timeline at its replacement commit, after its
        // replay, so the anchor it restored - or reused the runtime at - heads no generation while
        // the replay runs. The restore stamps the provisional repair baseline, and the truncate
        // moves that stamp to the generation it publishes, keeping the keys the replay touched.
        // The seal that closes the repair then images those keys rather than the whole live
        // domain.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
            execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL, amount DOUBLE) "
                    + "TIMESTAMP(created_at) PARTITION BY DAY WAL");
            createView();
            final ObjList<String> commits = new ObjList<>(
                    """
                            ('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0),
                            ('2026-01-01T09:00:01.000000Z', 'acct-2', 2.0),
                            ('2026-01-01T09:00:02.000000Z', 'acct-3', 3.0),
                            ('2026-01-01T09:00:03.000000Z', 'acct-4', 4.0)""",
                    "('2026-01-01T09:10:00.000000Z', 'acct-1', 10.0)",
                    "('2026-01-01T09:11:00.000000Z', 'acct-2', 20.0)"
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                for (int i = 0, n = commits.size(); i < n; i++) {
                    execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + commits.getQuick(i));
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                }
                final LiveViewWindow window = instance("lv").getAnchorWindow();
                final long reusesBefore = job.getStatsForTest().get(RUNTIME_ANCHOR_REUSE_COUNT);

                // A late row two boundaries below the head. The resume restores the root the
                // four-row commit sealed, and its replay moves acct-1 and acct-2 alone.
                long imagedBefore = window.getCheckpointFreezeKeyCountTotal();
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-01T09:05:00.000000Z', 'acct-1', 5.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                Assert.assertEquals("the resume must restore its anchor", reusesBefore, job.getStatsForTest().get(RUNTIME_ANCHOR_REUSE_COUNT));
                Assert.assertEquals(
                        "the restoring resume must image the keys its replay touched, not the live domain",
                        2,
                        window.getCheckpointFreezeKeyCountTotal() - imagedBefore
                );
                Assert.assertEquals(2, window.getCheckpointLastFreezeKeyCount());

                // A commit out of order within itself and wholly above the head. The resume
                // anchors at the head, where the runtime already stands, so it reuses the runtime
                // instead of restoring it, and its replay moves acct-3 and acct-4 alone.
                imagedBefore = window.getCheckpointFreezeKeyCountTotal();
                execute("""
                        INSERT INTO tx (created_at, account_id, amount) VALUES
                            ('2026-01-01T09:20:00.000000Z', 'acct-3', 30.0),
                            ('2026-01-01T09:15:00.000000Z', 'acct-4', 40.0)""");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                Assert.assertEquals("the resume must reuse the runtime", reusesBefore + 1, job.getStatsForTest().get(RUNTIME_ANCHOR_REUSE_COUNT));
                Assert.assertEquals(
                        "the reusing resume must image the keys its replay touched, not the live domain",
                        2,
                        window.getCheckpointFreezeKeyCountTotal() - imagedBefore
                );
                Assert.assertEquals(2, window.getCheckpointLastFreezeKeyCount());
                assertNoRefreshFaults("lv");
            }
            capture.drain();
            capture.assertLogged("live view O3 resume declined the checkpoint chain, truncating instead [view=lv");
            final String expectedRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:00:01.000000Z\tacct-2\t2.0\t1
                    2026-01-01T09:00:02.000000Z\tacct-3\t3.0\t1
                    2026-01-01T09:00:03.000000Z\tacct-4\t4.0\t1
                    2026-01-01T09:05:00.000000Z\tacct-1\t6.0\t2
                    2026-01-01T09:10:00.000000Z\tacct-1\t16.0\t3
                    2026-01-01T09:11:00.000000Z\tacct-2\t22.0\t2
                    2026-01-01T09:15:00.000000Z\tacct-4\t44.0\t2
                    2026-01-01T09:20:00.000000Z\tacct-3\t33.0\t2
                    """;
            assertViewRows(expectedRows);

            // An incremental seal that dropped or staled an untouched key shows only once a
            // restart reads the root back.
            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertViewRows(expectedRows);
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testARestartDuringAParkedRepairRestoresOverTheDayTtlEvicted() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            // TTL measures a partition's age against the earlier of the table's newest row and
            // the wall clock, so the clock moves past the fixture's last day first.
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            execute("ALTER TABLE tx SET TTL 1 DAY");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertQuery("SELECT min(created_at), count() FROM tx")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            min\tcount
                            2026-01-02T09:00:00.000000Z\t4
                            """);
            assertViewRows(ALL_ROWS);
            parkRepairAndRestart(false);
        });
    }

    @Test
    public void testARestartDuringAnUnlocalizedRepairRestoresOverTheDayTheBaseLost() throws Exception {
        assertMemoryLeak(() -> {
            seedUnlocalizedView();
            dropPartitionAndRefresh("2026-01-01", UNLOCALIZED_ROWS);
            cancelUnlocalizedRepairAndRestart();
        });
    }

    @Test
    public void testABaseMetadataChangeUnderAnUnlocalizedRepairRestoresInPlaceOverTheDayTtlEvicted() throws Exception {
        // No shutdown this time. The TTL change moves the base's metadata version, which the view
        // first meets when its repair replay opens the base through the compiled SELECT, so that
        // replay throws and the drift recovery restores the runtime in place. It needs the timeline
        // the replay had not moved anything under: without one it rebuilds from the applied base,
        // meets the day TTL evicted and stops the view, with no restart involved.
        assertMemoryLeak(() -> {
            seedUnlocalizedView();
            // TTL measures a partition's age against the earlier of the table's newest row and
            // the wall clock, so the clock moves past the fixture's last day first.
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            execute("ALTER TABLE tx SET TTL 1 DAY");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertQuery("SELECT min(created_at), count() FROM tx")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            min\tcount
                            2026-01-02T09:00:00.000000Z\t4
                            """);
            assertViewRows(UNLOCALIZED_ROWS);
            final LiveViewInstance instance = instance("lv");
            final long processedBefore = instance.getLastProcessedSeqTxn();
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:05:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }

            Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
            capture.drain();
            capture.assertLogged("resumeFromAnchor=false");
            capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=base table metadata change");
            capture.assertLogged("live view O3 head-miss replay completed [view=lv");
            capture.assertLogged("localized=false");
            capture.assertNotLogged("live view rebuild from the applied base refused");
            Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
            Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertEquals("the retry must consume the correction", processedBefore + 1, instance.getLastProcessedSeqTxn());
            assertViewRows(UNLOCALIZED_CORRECTED_ROWS);

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertViewRows(UNLOCALIZED_CORRECTED_ROWS);
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testAReadFaultUnderAnUnlocalizedRepairRestoresInPlaceOverTheDayTheBaseLost() throws Exception {
        // A fault that is not a base metadata change, and one that lands past the wipe: the replay
        // has emitted day two when its read of day three fails. The wipe left the runtime dirty,
        // so the mid-drain recovery restores it in place, from the timeline the replay had not
        // moved anything under yet.
        final LiveViewBasePartitionReadFault fault = new LiveViewBasePartitionReadFault();
        assertMemoryLeak(fault, () -> {
            seedUnlocalizedView();
            dropPartitionAndRefresh("2026-01-01", UNLOCALIZED_ROWS);
            failRepairReadAndRestoreInPlace(
                    fault,
                    "INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:05:00.000000Z', 'acct-1', 64.0)",
                    UNLOCALIZED_CORRECTED_ROWS
            );
            capture.assertLogged("live view O3 head-miss replay completed [view=lv");
            capture.assertLogged("localized=false");
        });
    }

    @Test
    public void testAnUnlocalizedRepairOverACompleteBaseReportsNoLostRows() throws Exception {
        // The base removed nothing, so the rebuild from the view's boundary recomputes every row from
        // the rows it came from, and the repair reports no lost rows.
        assertMemoryLeak(() -> {
            seedUnlocalizedView();
            repairUnlocalizedView("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:05:00.000000Z', 'acct-1', 64.0)");
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            capture.assertNotLogged("live view out-of-order repair recomputed the view over a base that lost rows");
            assertLostRowsRebuilds(0);
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testAnUnlocalizedRepairOfAViewWithNoRowsReportsNoLostRows() throws Exception {
        // The first commit the view drains holds a row below another of its rows, so the view repairs
        // before its table holds a row, and has no row the base can have lost.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL, amount DOUBLE) "
                    + "TIMESTAMP(created_at) PARTITION BY DAY WAL");
            createUnlocalizedView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
            }
            repairUnlocalizedView("""
                    INSERT INTO tx (created_at, account_id, amount) VALUES
                        ('2026-01-01T09:10:00.000000Z', 'acct-1', 2.0),
                        ('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)""");
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            assertLostRowsRebuilds(0);
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testAnUnlocalizedRepairOverALostMiddleDayReportsTheDay() throws Exception {
        // The base drops its middle day, and a row late against the last day's newest one has the repair
        // rebuild the view from its boundary over the base that holds the first day and the last. The
        // rebuild replaces the view from the first day up, so the view drops the middle day's rows and
        // recomputes the last day's without them: it equals its SELECT over the base. The repair reports
        // the middle day's first row as the earliest one the base lost.
        assertMemoryLeak(() -> {
            seedUnlocalizedView();
            dropPartitionAndRefresh("2026-01-02", UNLOCALIZED_ROWS);
            repairUnlocalizedView("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            capture.assertLogged("live view out-of-order repair recomputed the view over a base that lost rows the view keeps, "
                    + "values those rows fed may have changed [view=lv, lostRowTs=2026-01-02T09:00:00.000000Z, "
                    + "baseMinTs=2026-01-01T09:00:00.000000Z, replaceLowTs=2026-01-01T09:00:00.000000Z]");
            assertLostRowsRebuilds(1);
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testAnUnlocalizedRepairOverALostOldestDayReportsTheDay() throws Exception {
        // The repair keeps the oldest day's rows and recomputes every row above them without them, and
        // reports the view's earliest row as the earliest one the base lost.
        assertMemoryLeak(() -> {
            seedUnlocalizedView();
            dropPartitionAndRefresh("2026-01-01", UNLOCALIZED_ROWS);
            repairUnlocalizedView("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:05:00.000000Z', 'acct-1', 64.0)");
            assertViewRows(UNLOCALIZED_CORRECTED_ROWS);
            capture.assertLogged("live view out-of-order repair recomputed the view over a base that lost rows the view keeps, "
                    + "values those rows fed may have changed [view=lv, lostRowTs=2026-01-01T09:00:00.000000Z, "
                    + "baseMinTs=2026-01-02T09:00:00.000000Z, replaceLowTs=2026-01-02T09:00:00.000000Z]");
            assertLostRowsRebuilds(1);
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testABusyViewReaderPoolUnderAnUnlocalizedRepairCommitsItOverTheDayTheBaseLost() throws Exception {
        // The view's reader pool fills while the repair's scan reads day three, so the repair's
        // check for rows the base lost - its next read of the view's table - finds the pool full.
        // That check only feeds o3_lost_rows_rebuild_count, so the repair commits without its
        // answer and logs why the count missed it. A repair that failed on the refusal instead
        // would leave the view to the recovery, and one that had retired the timeline first would
        // leave that recovery a rebuild from the applied base the guard refuses over the day the
        // base lost: the view would stop on a fault that cleared at the refusal.
        final LiveViewBasePartitionReadFault witness = new LiveViewBasePartitionReadFault();
        assertMemoryLeak(witness, () -> {
            seedUnlocalizedView();
            dropPartitionAndRefresh("2026-01-01", UNLOCALIZED_ROWS);
            final LiveViewInstance instance = instance("lv");
            final long processedBefore = instance.getLastProcessedSeqTxn();
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:05:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            // The base has applied the correction, and no pooled reader holds day three open, so the
            // repair's own scan is the first to read it.
            engine.releaseAllReaders();
            try (LiveViewReaderPoolExhaustion busyPool = new LiveViewReaderPoolExhaustion(engine, instance.getLiveViewToken())) {
                engine.setPoolListener(busyPool);
                try {
                    witness.runAtTheFirstRead(engine.verifyTableName("tx"), "2026-01-03", busyPool);
                    try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                        driveRefreshToQuiescence(job);
                    }
                } finally {
                    engine.setPoolListener(null);
                }
                Assert.assertTrue("the repair's scan must have read day three", witness.hasFired());
                Assert.assertEquals("the full pool must have refused once", 1, busyPool.getRefusals());
            }
            Assert.assertFalse("a busy reader pool must not stop the view", instance.isCheckpointRecoveryBlocked());
            capture.drain();
            capture.assertLogged("live view O3 head-miss replay completed [view=lv");
            capture.assertLogged("localized=false");
            capture.assertLogged("live view out-of-order repair could not check whether the base lost rows the view keeps "
                    + "[view=lv, errno=" + CairoException.NON_CRITICAL + ", error=table busy [reason=" + AbstractMultiTenantPool.POOL_SIZE + "]]");
            capture.assertNotLogged("live view out-of-order repair recomputed the view over a base that lost rows");
            Assert.assertEquals("the repair must consume the correction", processedBefore + 1, instance.getLastProcessedSeqTxn());
            assertViewRows(UNLOCALIZED_CORRECTED_ROWS);
            assertLostRowsRebuilds(0);
            assertNoRefreshFaults("lv");

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertViewRows(UNLOCALIZED_CORRECTED_ROWS);
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testAViewReadFaultInAnUnlocalizedRepairsLostRowCheckCommitsItOverALostMiddleDay() throws Exception {
        // The repair's check for rows the base lost walks the view's partitions for a row in a range
        // no base partition covers, and the open of the middle day's first column file fails with an
        // error a retry gets past. The check only feeds o3_lost_rows_rebuild_count, so the repair
        // commits without its answer, as testAnUnlocalizedRepairOverALostMiddleDayReportsTheDay's
        // does with it, and logs why the count missed it.
        final LostRowCheckOpenFault fault = new LostRowCheckOpenFault();
        assertMemoryLeak(fault, () -> {
            final long processedBefore = failLostRowCheckOverALostMiddleDay(fault, false);
            final LiveViewInstance instance = instance("lv");
            capture.assertLogged("live view out-of-order repair could not check whether the base lost rows the view keeps "
                    + "[view=lv, errno=" + TRANSIENT_ERRNO + ", error=could not open read-only [file=");
            capture.assertNotLogged("live view out-of-order repair recomputed the view over a base that lost rows");
            Assert.assertEquals("the repair must consume the correction", processedBefore + 1, instance.getLastProcessedSeqTxn());
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            assertLostRowsRebuilds(0);
            assertNoRefreshFaults("lv");

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testAnErrorInAnUnlocalizedRepairsLostRowCheckRestoresInPlaceOverALostMiddleDay() throws Exception {
        // The same open throws an error the check does not take for a read fault, so the repair fails
        // there. The check runs ahead of the timeline retire, so the mid-drain recovery restores the
        // runtime in place from the timeline the repair had not moved anything under, and the retry
        // repairs the correction and reports the day the base lost. A check that ran after the retire
        // would leave that recovery a rebuild from the applied base, which the guard refuses over
        // the day the base lost, on that turn and on every restart after it.
        final LostRowCheckOpenFault fault = new LostRowCheckOpenFault();
        assertMemoryLeak(fault, () -> {
            final long processedBefore = failLostRowCheckOverALostMiddleDay(fault, true);
            final LiveViewInstance instance = instance("lv");
            capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=" + MID_DRAIN_CAUSE);
            capture.assertNotLogged("live view rebuild from the applied base refused");
            capture.assertNotLogged("could not check whether the base lost rows the view keeps");
            Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
            Assert.assertEquals("the error is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertEquals("the retry must consume the correction", processedBefore + 1, instance.getLastProcessedSeqTxn());
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            capture.assertLogged("live view out-of-order repair recomputed the view over a base that lost rows the view keeps, "
                    + "values those rows fed may have changed [view=lv, lostRowTs=2026-01-02T09:00:00.000000Z, "
                    + "baseMinTs=2026-01-01T09:00:00.000000Z, replaceLowTs=2026-01-01T09:00:00.000000Z]");
            assertLostRowsRebuilds(1);

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testAnUnlocalizedRepairsReplacementCommitFaultRestoresInPlaceOverALostMiddleDay() throws Exception {
        // An unlocalized rebuild guards its replacement commit with a pre-commit repair marker and
        // retires the timeline only after the commit lands. A commit fault leaves the timeline
        // untouched and the marker stale under the unchanged seqTxn, so in-place recovery restores
        // from the timeline and the retry commits and counts the day the base lost.
        final ReplacementCommitFault fault = new ReplacementCommitFault();
        assertMemoryLeak(fault, () -> failUnlocalizedReplacementCommitOverALostMiddleDay(fault, false));
    }

    @Test
    public void testACrashAtAnUnlocalizedRepairsReplacementCommitRestoresOverALostMiddleDay() throws Exception {
        // Same window across a restart: the crash lands after the pre-commit marker is durable and
        // before the replacement commit lands. Restart reads the marker as stale under the unchanged
        // seqTxn, clears it, restores from the timeline, and retries the unlocalized repair cleanly.
        final ReplacementCommitFault fault = new ReplacementCommitFault();
        assertMemoryLeak(fault, () -> failUnlocalizedReplacementCommitOverALostMiddleDay(fault, true));
    }

    @Test
    public void testACrashBetweenAnUnlocalizedRepairsReplacementCommitAndItsRetireRebuildsBehindTheMarker() throws Exception {
        // The other side of the marker's window on an unlocalized rebuild. Once the replacement has
        // committed, the timeline on disk still stands at the generation the marker recorded while
        // the view's WAL has moved past the seqTxn it recorded. A crash before the post-commit
        // retire must leave the marker live so restart rebuilds from the applied base instead of
        // restoring stale roots.
        final RetireAfterCommitWitness witness = new RetireAfterCommitWitness();
        assertMemoryLeak(witness, () -> crashBetweenUnlocalizedReplacementCommitAndRetire(witness, false));
    }

    @Test
    public void testACrashThatLostTheViewsTxnLogTailOverAnUnlocalizedReplacementRebuildsBehindTheMarker() throws Exception {
        // NOSYNC/ASYNC crash variant of the post-commit window: the view's txnlog loses the record
        // of the unlocalized replacement while the view's table keeps the applied replacement. Only
        // the table's applied seqTxn proves output moved; the marker must still read as live.
        final RetireAfterCommitWitness witness = new RetireAfterCommitWitness();
        assertMemoryLeak(witness, () -> crashBetweenUnlocalizedReplacementCommitAndRetire(witness, true));
    }

    @Test
    public void testAnUnwritableMarkerRetiresAnUnlocalizedRepairAheadOfItsCommit() throws Exception {
        // When the pre-commit marker cannot be written, the retiring commit helper falls back to
        // retiring the timeline ahead of the commit so no stale root can outlive the replacement.
        final AtomicBoolean isArmed = new AtomicBoolean();
        final AtomicBoolean isTimelinePresentAtCommit = new AtomicBoolean(true);
        final AtomicInteger markerAttempts = new AtomicInteger();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (isArmed.get() && Utf8s.containsAscii(to, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME)) {
                    markerAttempts.incrementAndGet();
                    return Files.FILES_RENAME_ERR_OTHER;
                }
                return super.rename(from, to);
            }
        };
        assertMemoryLeak(ff, () -> {
            seedUnlocalizedView();
            dropPartitionAndRefresh("2026-01-02", UNLOCALIZED_ROWS);
            final LiveViewInstance instance = instance("lv");
            final long processedBefore = instance.getLastProcessedSeqTxn();
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            try (Path checkpoints = checkpointsDir(instance); Path timeline = new Path()) {
                LiveViewCheckpointLayout.timelinePath(timeline, checkpoints);
                isArmed.set(true);
                CairoEngine.setRoleSwitchMintObserver(() -> {
                    if (isArmed.get()) {
                        isTimelinePresentAtCommit.set(ff.exists(timeline.$()));
                    }
                });
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                } finally {
                    CairoEngine.setRoleSwitchMintObserver(null);
                    isArmed.set(false);
                }
                Assert.assertEquals("the helper must attempt the marker once", 1, markerAttempts.get());
                Assert.assertFalse("unwritable marker must retire the timeline ahead of the commit", isTimelinePresentAtCommit.get());
                Assert.assertFalse(
                        "a retired timeline owes no marker",
                        LiveViewCheckpointRepairMarker.exists(ff, checkpoints)
                );
            }
            capture.drain();
            capture.assertLogged("could not write the live view checkpoint repair marker [view=lv");
            capture.assertLogged("live view O3 head-miss replay completed [view=lv");
            capture.assertLogged("localized=false");
            Assert.assertEquals("the correction must be consumed", processedBefore + 1, instance.getLastProcessedSeqTxn());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            assertLostRowsRebuilds(1);
            assertNoRefreshFaults("lv");

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testAnUnlocalizedRepairWithAPendingTimelineRetireRetiresAheadOfItsCommit() throws Exception {
        // When an earlier retire left a refused _timeline on disk (isCheckpointTimelineRetirePending),
        // the next retiring commit must not write a new pre-commit marker over it: it retries the
        // retire ahead of its commit and clears the pending flag once _timeline is gone.
        final AtomicBoolean isBlockingTimelineRemove = new AtomicBoolean();
        final AtomicBoolean isTrackingSecondRepair = new AtomicBoolean();
        final AtomicInteger markerWritesDuringSecondRepair = new AtomicInteger();
        final AtomicBoolean isTimelinePresentAtSecondCommit = new AtomicBoolean(true);
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public boolean removeQuiet(LPSZ name) {
                if (isBlockingTimelineRemove.get()
                        && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TIMELINE_FILE_NAME)) {
                    return false;
                }
                return super.removeQuiet(name);
            }

            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (isTrackingSecondRepair.get()
                        && Utf8s.endsWithAscii(to, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME)) {
                    markerWritesDuringSecondRepair.incrementAndGet();
                }
                return super.rename(from, to);
            }
        };
        assertMemoryLeak(ff, () -> {
            seedUnlocalizedView();
            final LiveViewInstance instance = instance("lv");
            // First unlocalized repair: block _timeline removal so its post-commit retire leaves
            // _timeline on disk and arms isCheckpointTimelineRetirePending().
            isBlockingTimelineRemove.set(true);
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            Assert.assertTrue(
                    "a blocked timeline unlink must leave retire pending",
                    instance.isCheckpointTimelineRetirePending()
            );

            // Second unlocalized repair: lift the unlink block and verify the retiring commit
            // skips writing a pre-commit marker and removes _timeline ahead of the commit.
            isBlockingTimelineRemove.set(false);
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:06:00.000000Z', 'acct-2', 128.0)");
            drainWalQueue();
            try (Path checkpoints = checkpointsDir(instance); Path timeline = new Path()) {
                LiveViewCheckpointLayout.timelinePath(timeline, checkpoints);
                isTrackingSecondRepair.set(true);
                CairoEngine.setRoleSwitchMintObserver(() -> {
                    if (isTrackingSecondRepair.get()) {
                        isTimelinePresentAtSecondCommit.set(ff.exists(timeline.$()));
                    }
                });
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                } finally {
                    CairoEngine.setRoleSwitchMintObserver(null);
                    isTrackingSecondRepair.set(false);
                }
                Assert.assertEquals(
                        "a pending retire must not write a new pre-commit marker",
                        0,
                        markerWritesDuringSecondRepair.get()
                );
                Assert.assertFalse(
                        "a pending retire must remove _timeline ahead of the commit",
                        isTimelinePresentAtSecondCommit.get()
                );
                Assert.assertFalse(
                        "retire pending flag must clear once _timeline is removed",
                        instance.isCheckpointTimelineRetirePending()
                );
                Assert.assertFalse(
                        "no repair marker may remain once the timeline is gone",
                        LiveViewCheckpointRepairMarker.exists(ff, checkpoints)
                );
            }
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            assertNoRefreshFaults("lv");

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testAPureDeleteUnlocalizedRepairsReplacementCommitFaultRestoresInPlaceOverALostDay() throws Exception {
        // The no-replay-row pure-delete arm of o3HeadMissReplay must not retire the timeline ahead
        // of its commit either. A commit fault leaves the timeline intact behind a stale marker, so
        // in-place recovery restores from the timeline over the dropped first day instead of hitting
        // REBUILD_BLOCKED, and the retry clears only day two while keeping the frozen day-one row.
        final ReplacementCommitFault fault = new ReplacementCommitFault();
        assertMemoryLeak(fault, () -> failPureDeleteUnlocalizedReplacementCommitOverALostDay(fault, false));
    }

    @Test
    public void testACrashAtAPureDeleteUnlocalizedRepairsReplacementCommitRestoresOverALostDay() throws Exception {
        // Restart counterpart of the pure-delete commit fault: a crash inside the pre-commit marker
        // window restores from the timeline on restart and then completes the pure-delete cleanly.
        final ReplacementCommitFault fault = new ReplacementCommitFault();
        assertMemoryLeak(fault, () -> failPureDeleteUnlocalizedReplacementCommitOverALostDay(fault, true));
    }

    @Test
    public void testARestartDuringAFilteredResumeWithNoCaptureRestoresOverTheDayTheBaseLost() throws Exception {
        // A resume that declines the checkpoint chain truncates the timeline instead of
        // re-versioning the roots above its anchor. Its own row loop never consults the circuit
        // breaker, but the filter cursor under it does on every row it pulls, so an engine
        // shutdown trips a filtered resume in the middle of its replay. The view's refresh is
        // cancelled once the resume has restored its anchor and opened its cursors, which
        // consult the breaker too, and before its replay pulls a row. The breaker's throttle
        // then lets a later row of the replay find the flag, which the four rows committed above
        // the anchor make sure it reaches. Each pass drives one turn: a notification pass can
        // also run the lag scan, which would drive a second one.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
            seedSixRows("", "WHERE amount > 0");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (String row : ROWS_AHEAD) {
                    execute("INSERT INTO tx VALUES " + row);
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                }
            }
            final String rowsWithRowsAhead = ALL_ROWS + String.join("", ROWS_AHEAD_OUTPUT);
            dropPartitionAndRefresh("2026-01-01", rowsWithRowsAhead);
            final LiveViewInstance cancelled = instance("lv");
            final long generationBefore = newestGeneration(cancelled);
            final long processedBefore = cancelled.getLastProcessedSeqTxn();
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            final AtomicBoolean hasReplayStarted = new AtomicBoolean();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                hooks(job).setSimulateResumeReplayStart(() -> {
                    hasReplayStarted.set(true);
                    cancelled.cancelRefresh();
                });
                for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES && cancelled.getRefreshFaultCount() == 0; pass++) {
                    setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                    drainWalQueue();
                    job.refreshInstanceForTest(cancelled, engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("tx")));
                }
            }
            Assert.assertTrue("the resume replay must have started", hasReplayStarted.get());
            Assert.assertEquals("the breaker must have ended the replay exactly once", 1, cancelled.getRefreshFaultCount());
            capture.drain();
            capture.assertLogged("resumeFromAnchor=true");
            capture.assertLogged("live view O3 resume declined the checkpoint chain, truncating instead [view=lv");
            capture.assertLogged("live view refresh cancelled [view=lv");
            capture.assertNotLogged("live view O3 resume replay completed");
            Assert.assertEquals("a cancelled replay must not consume the correction", processedBefore, cancelled.getLastProcessedSeqTxn());
            assertViewRows(rowsWithRowsAhead);
            final long generationAfterCancel = newestGeneration(cancelled);
            final boolean isMarkerOnDiskAfterCancel;
            try (Path dir = checkpointsDir(cancelled)) {
                isMarkerOnDiskAfterCancel = LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir);
            }
            shutdown();

            restart();
            assertRestoredFromTimeline("lv");
            final LiveViewInstance restored = instance("lv");
            Assert.assertFalse("the view must keep refreshing", restored.isCheckpointRecoveryBlocked());
            Assert.assertEquals("the restart must consume the correction", processedBefore + 1, restored.getLastProcessedSeqTxn());
            assertViewRows(CORRECTED_DAY_THREE_ROWS_AHEAD);
            assertNoRefreshFaults("lv");
            capture.drain();
            capture.assertLogged("live view O3 resume replay completed [view=lv");
            capture.assertNotLogged("live view rebuild from the applied base refused");

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertViewRows(CORRECTED_DAY_THREE_ROWS_AHEAD);
            assertNoRefreshFaults("lv");

            // What made both recoveries sound: the cancelled replay had moved nothing durable,
            // so the restart found the timeline it resumed from intact and no marker over it.
            Assert.assertFalse("a cancelled replay owes no repair marker", isMarkerOnDiskAfterCancel);
            Assert.assertEquals("a cancelled replay must not publish a generation", generationBefore, generationAfterCancel);
        });
    }

    @Test
    public void testACrashAheadOfAResumesMarkerRenameRestoresOverTheDayTheBaseLost() throws Exception {
        // A crash between the marker's staged write and its rename leaves only _repairing.tmp,
        // holding the complete record. It is the record the rename would have published, and
        // nothing has moved past the generation and the seqTxn it carries, so the restart must
        // read it as stale and restore from the timeline, as it does for the published marker.
        // Reading it as live would rebuild from the applied base, meet the day the base lost and
        // stop the view, on this restart and on every one after it.
        final ReplacementCommitFault fault = new ReplacementCommitFault();
        assertMemoryLeak(fault, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            failReplacementCommitAndRestart(fault, true, true);
        });
    }

    @Test
    public void testACrashAheadOfATruncatingRepairsMarkerRenameRestoresOverTheDayTheBaseLost() throws Exception {
        // The truncating arm writes its marker ahead of the truncate, so a crash ahead of the
        // marker's rename also lands ahead of the truncate: the timeline still stands at the
        // generation the staged record carries, and the view's WAL still ends at the seqTxn it
        // carries. The restart must read the record as stale, restore from a timeline nothing
        // truncated and repair the correction again on its replay.
        final ReplacementCommitFault fault = new ReplacementCommitFault();
        assertMemoryLeak(fault, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
            final LiveViewInstance instance = instance("lv");
            final TableToken lvToken = instance.getLiveViewToken();
            final long processedBefore = instance.getLastProcessedSeqTxn();
            final long generationBefore = newestGeneration(instance);
            final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(lvToken);
            execute(EOF_CORRECTION);
            drainWalQueue();
            final long[] generationAtFault = {Numbers.LONG_NULL};
            try (
                    Path crashImage = new Path().of(engine.getConfiguration().getDbRoot()).concat(CRASH_IMAGE_DIR_NAME).slash();
                    Path checkpoints = checkpointsDir(instance).slash()
            ) {
                final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                fault.arm(
                        () -> generationAtFault[0] = newestGeneration(instance),
                        () -> TestUtils.copyDirectory(checkpoints, crashImage, engine.getConfiguration().getMkDirMode())
                );
                CairoEngine.setRoleSwitchMintObserver(fault::onMint);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES && !fault.hasFired(); pass++) {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        job.processNotificationsForTest();
                    }
                } finally {
                    CairoEngine.setRoleSwitchMintObserver(null);
                }
                Assert.assertTrue("the repair must have reached its replacement commit", fault.hasFired());
                capture.drain();
                capture.assertLogged("live view O3 head miss declined the checkpoint splice, truncating instead [view=lv");
                // The truncate published after the copy and ahead of the commit the fault stopped,
                // which is what makes the copy the state a crash ahead of the rename leaves.
                Assert.assertEquals("the truncate publishes ahead of the commit", generationBefore + 1, generationAtFault[0]);
                Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(lvSeqTxnBefore, engine.getTableSequencerAPI().lastTxn(lvToken));
                assertViewRows(ALL_ROWS);

                shutdown();
                Assert.assertTrue(ff.rmdir(checkpoints));
                TestUtils.copyDirectory(crashImage, checkpoints, engine.getConfiguration().getMkDirMode());
                Assert.assertTrue(ff.rmdir(crashImage));
                try (Path marker = new Path()) {
                    LiveViewCheckpointLayout.repairingMarkerPath(marker, checkpoints);
                    Assert.assertFalse("the crash must leave no published marker", ff.exists(marker.$()));
                    marker.put(LiveViewCheckpointLayout.TMP_SUFFIX);
                    Assert.assertTrue("the crash must leave the staged marker", ff.exists(marker.$()));
                }
            }
            Assert.assertEquals("the copy must hold the untruncated timeline", generationBefore, newestGeneration(instance));

            restart();
            assertRestoredFromTimeline("lv");
            final LiveViewInstance restored = instance("lv");
            Assert.assertFalse("the view must keep refreshing", restored.isCheckpointRecoveryBlocked());
            Assert.assertEquals("the correction must be consumed", processedBefore + 1, restored.getLastProcessedSeqTxn());
            assertViewRows(EOF_CORRECTED_ROWS);
            assertNoRefreshFaults("lv");
            try (Path dir = checkpointsDir(restored)) {
                Assert.assertFalse(
                        "a stale marker must be gone once the view restored past it",
                        LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
                );
            }

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertViewRows(EOF_CORRECTED_ROWS);
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testACrashAtAResumesReplacementCommitRestoresOverTheDayTheBaseLost() throws Exception {
        final ReplacementCommitFault fault = new ReplacementCommitFault();
        assertMemoryLeak(fault, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            failReplacementCommitAndRestart(fault, true);
        });
    }

    @Test
    public void testACrashBetweenAResumesReplacementCommitAndItsSpliceRebuildsBehindTheMarker() throws Exception {
        // The other side of the window the marker's seqTxn narrows. Once the replacement has
        // committed, the roots the splice re-versions describe output that is no longer on disk,
        // and nothing has published their new versions yet: the generation is still the one the
        // marker recorded, but the view's WAL has moved past the seqTxn it recorded. A crash
        // there must leave the marker live, so the restart rebuilds from the applied base rather
        // than restore a root the replacement moved under. The base holds every row, so the
        // rebuild passes the guard and reproduces the corrected output.
        final SplicePublicationWitness witness = new SplicePublicationWitness();
        assertMemoryLeak(witness, () -> crashBetweenAResumesReplacementCommitAndItsSplice(witness, false));
    }

    @Test
    public void testACrashDuringAResumeReplayRestoresOverTheDayTheBaseLost() throws Exception {
        final StagedSegmentOpenFault fault = new StagedSegmentOpenFault();
        assertMemoryLeak(fault, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            failResumeReplayAndRestart(fault, true);
        });
    }

    @Test
    public void testACrashInsideAWindowsMarkerRewriteOverALiveMarkerKeepsTheRowsOfTheDayTheBaseLost() throws Exception {
        // Windows MoveFileW refuses an existing destination, so a rewrite of the fixed-name marker
        // unlinks the previous record and then renames the staged one into the gap. A crash in
        // that gap leaves only _repairing.tmp, holding the complete new record: the shape a crash
        // ahead of a first rename leaves, and the record a POSIX rename would have published in
        // place of the previous one atomically. A repair clears a previous record that reads as
        // stale before it writes its own, so a rewrite meets one only when it reads as live, as
        // the one here does: a repair whose replacement committed leaves it. The new record keeps
        // that verdict and records no seqTxn, so each restart that finds it alone rebuilds from
        // the applied base, which the restatement guard refuses over the day the base lost: the
        // view stops with every row it held, the correction unconsumed.
        final ReplacementCommitFault fault = new ReplacementCommitFault(true);
        assertMemoryLeak(fault, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            final long generation = newestGeneration(instance("lv"));
            writeRepairMarker(instance("lv"));
            final long processedBefore = failReplacementCommit(fault, true, true);
            Assert.assertEquals("the rewrite must take the Windows unlink", 1, fault.getRefusedMarkerRenames());
            for (int restart = 0; restart < 2; restart++) {
                restart();
                final LiveViewInstance instance = instance("lv");
                assertRebuildBlocked(instance, "prefix preservation repair marker present");
                Assert.assertEquals("the correction stays unconsumed", processedBefore, instance.getLastProcessedSeqTxn());
                assertViewRows(ALL_ROWS);
                try (Path dir = checkpointsDir(instance)) {
                    // The staged record is the new one: it names the generation the previous
                    // record named, and records no seqTxn where the previous one recorded one.
                    Assert.assertEquals(generation, LiveViewCheckpointRepairMarker.readBaseGeneration(engine.getConfiguration(), dir));
                    Assert.assertEquals(Numbers.LONG_NULL, LiveViewCheckpointRepairMarker.readLvSeqTxn(engine.getConfiguration(), dir));
                }
                shutdown();
            }
        });
    }

    @Test
    public void testACrashThatLostTheViewsTxnLogTailOverAnAppliedReplacementRebuildsBehindTheMarker() throws Exception {
        // The same crash as an OS crash under the NOSYNC or ASYNC commit mode can leave it: the
        // view's txnlog loses its record of the replacement, and the view's table keeps the
        // replacement it applied. The txnlog then ends at the seqTxn the marker recorded, under
        // the generation it recorded, exactly as when the replacement never committed. Only the
        // table's applied seqTxn, one past the recorded one, shows that the output moved. The
        // marker must stay live, so the restart rebuilds rather than restore the roots the
        // replacement moved under.
        final SplicePublicationWitness witness = new SplicePublicationWitness();
        assertMemoryLeak(witness, () -> crashBetweenAResumesReplacementCommitAndItsSplice(witness, true));
    }

    @Test
    public void testAnUnwritableMarkerRetiresAResumeAheadOfItsCommit() throws Exception {
        // A resume that cannot write its repair marker must not splice unprotected. It learns that
        // at its replacement commit, after its replay has frozen the roots it re-versions, so it
        // drops them there, retires the timeline ahead of the commit and publishes as a resume
        // holding no capture. The retire costs the view its ladder and nothing else: the day the
        // base lost stays in the view, and the head seal opens a history the restart restores from.
        final AtomicBoolean isArmed = new AtomicBoolean();
        final AtomicInteger stagedSegmentOpens = new AtomicInteger();
        final LongList stagedSegmentOpensAtMarkerAttempts = new LongList();
        final LongList lvSeqTxnAtMarkerAttempts = new LongList();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (isArmed.get() && isStagedSegment(name)) {
                    stagedSegmentOpens.incrementAndGet();
                }
                return super.openRW(name, opts);
            }

            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (isArmed.get() && Utf8s.containsAscii(to, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME)) {
                    stagedSegmentOpensAtMarkerAttempts.add(stagedSegmentOpens.get());
                    lvSeqTxnAtMarkerAttempts.add(engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("lv")));
                    return Files.FILES_RENAME_ERR_OTHER;
                }
                return super.rename(from, to);
            }
        };
        assertMemoryLeak(ff, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final long processedBefore = instance.getLastProcessedSeqTxn();
            final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(instance.getLiveViewToken());
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            isArmed.set(true);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            isArmed.set(false);

            capture.drain();
            capture.assertLogged("resumeFromAnchor=true");
            capture.assertLogged("could not write the live view checkpoint repair marker [view=lv");
            Assert.assertEquals("the resume attempts its marker once", 1, lvSeqTxnAtMarkerAttempts.size());
            Assert.assertTrue(
                    "the marker attempt must follow the replay's first staged root",
                    stagedSegmentOpensAtMarkerAttempts.getQuick(0) > 0
            );
            Assert.assertEquals(
                    "the marker attempt must precede the replacement commit",
                    lvSeqTxnBefore,
                    lvSeqTxnAtMarkerAttempts.getQuick(0)
            );
            Assert.assertTrue(
                    "the replacement must have committed after the attempt",
                    engine.getTableSequencerAPI().lastTxn(instance.getLiveViewToken()) > lvSeqTxnBefore
            );
            Assert.assertEquals("the correction must be consumed", processedBefore + 1, instance.getLastProcessedSeqTxn());
            Assert.assertTrue("the repair must resume from the anchor", instance.getO3ResumeReplayRows() > 0);
            Assert.assertEquals("no marker, no splice", 0, instance.getCheckpointRepairRootsVersioned());
            Assert.assertTrue("the retire must have run", instance.getCheckpointTimelineResets() > 0);
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            try (Path dir = checkpointsDir(instance)) {
                Assert.assertFalse(
                        "a retired timeline owes no marker",
                        LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
                );
            }
            assertNoRefreshFaults("lv");
            assertViewRows(CORRECTED_DAY_THREE_ROWS);

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertViewRows(CORRECTED_DAY_THREE_ROWS);
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testAMarkerItsClearLeftOnASpliceThatSealedNoRootReadsAsLiveAndRefusesTheRebuild() throws Exception {
        // The late row's resume replays no row above the newest root it re-versions, so the
        // splice is the repair's only publication: the timeline stands one generation past the
        // marker's. Nothing on disk tells that splice from a truncate whose head seal never ran,
        // which the marker exists to protect, so a marker the clear left behind must read as
        // live. The restart rebuilds rather than restores, and the guard refuses the rebuild
        // over the day the base lost.
        final LiveViewMarkerClearFault fault = new LiveViewMarkerClearFault();
        assertMemoryLeak(fault, () -> {
            final LiveViewRebuildRestatementGuard guard = failMarkerClearAfterASpliceAndRestart(
                    fault,
                    "('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)",
                    1,
                    CORRECTED_DAY_THREE_ROWS
            );
            final LiveViewInstance instance = instance("lv");
            assertRebuildBlocked(instance, "prefix preservation repair marker present");
            Assert.assertEquals("rebuild_blocked", LiveViewCheckpointRecoveryPhase.routeName(instance.getCheckpointRestoreRoute()));
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            assertLiveViewsReportsTheBlock();
            assertViewRows(CORRECTED_DAY_THREE_ROWS);
            try (Path dir = checkpointsDir(instance)) {
                Assert.assertTrue(
                        "the marker must survive for the next restart to meet",
                        LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
                );
            }
        });
    }

    @Test
    public void testAMarkerItsClearLeftUnderASealAboveTheSpliceReadsAsStaleAndRestoresOverTheDayTheBaseLost() throws Exception {
        // The same commit also carries an in-order row above the newest root the splice
        // re-versions, so the head seal appends a root of its own: the timeline stands two
        // generations past the marker's, which only a completed repair publishes. A marker the
        // clear left behind is a leftover, and the restart must clear it and restore from the
        // timeline. Reading it as live would rebuild, meet the day the base lost and stop the
        // view.
        final LiveViewMarkerClearFault fault = new LiveViewMarkerClearFault();
        assertMemoryLeak(fault, () -> {
            final String forwardRow = "2026-01-03T10:00:00.000000Z\tacct-1\t144.0\t3\n";
            failMarkerClearAfterASpliceAndRestart(
                    fault,
                    "('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0), " + ROWS_AHEAD[0],
                    2,
                    CORRECTED_DAY_THREE_ROWS + forwardRow
            );
            assertRestoredFromTimeline("lv");
            final LiveViewInstance restarted = instance("lv");
            assertLiveViewsReportsNoRecovery(restarted);
            assertNoRefreshFaults("lv");
            assertViewRows(CORRECTED_DAY_THREE_ROWS + forwardRow);
            try (Path dir = checkpointsDir(restarted)) {
                Assert.assertFalse(
                        "a stale marker must be gone once the view restored past it",
                        LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
                );
            }

            execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertNoRefreshFaults("lv");
            assertLiveViewsReportsNoRecovery(restarted);
            assertViewRows(CORRECTED_DAY_THREE_ROWS + forwardRow + "2026-01-03T10:10:00.000000Z\tacct-2\t160.0\t2\n");
        });
    }

    @Test
    public void testAResumeReplayFaultRestoresInPlaceOverTheDayTheBaseLost() throws Exception {
        final StagedSegmentOpenFault fault = new StagedSegmentOpenFault();
        assertMemoryLeak(fault, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            failResumeReplayAndRestart(fault, false);
        });
    }

    @Test
    public void testAResumesReplacementCommitFaultRestoresInPlaceOverTheDayTheBaseLost() throws Exception {
        final ReplacementCommitFault fault = new ReplacementCommitFault();
        assertMemoryLeak(fault, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            failReplacementCommitAndRestart(fault, false);
        });
    }

    @Test
    public void testARepairReachingTheBaseEndThatFaultsRestoresInPlaceOverTheDayTheBaseLost() throws Exception {
        // The truncating head miss that reaches the end of the base replays through the primary
        // runtime and leaves it dirty, so a fault inside its replay unwinds into the in-place
        // recovery rather than costing only the candidate.
        final LiveViewBasePartitionReadFault fault = new LiveViewBasePartitionReadFault();
        assertMemoryLeak(fault, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
            failRepairReadAndRestoreInPlace(fault, EOF_CORRECTION, EOF_CORRECTED_ROWS);
            capture.assertLogged("live view O3 head miss declined the checkpoint splice, truncating instead [view=lv");
        });
    }

    @Test
    public void testARestartWithNoTimelineRefusesARebuildThatWouldDropTheOldestDay() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            assertViewRows(ALL_ROWS);
            final long processedBefore = instance("lv").getLastProcessedSeqTxn();
            shutdown();
            // A restart with no timeline to restore from, which is what a directory reset for its
            // format, a history-epoch replacement or a timeline an earlier failure retired leaves.
            removeTimeline();

            final LiveViewRebuildRestatementGuard guard = restart();

            // Refused before the rebuild read a row: the view's first row is older than anything
            // the base still holds, which two transaction-file reads are enough to see.
            capture.drain();
            capture.assertLogged("live view restart rebuilding from applied base");
            capture.assertLogged("live view rebuild from the applied base refused, it would drop rows the view retains");
            capture.assertNotLogged("live view O3 head-miss replay completed");
            final LiveViewInstance instance = instance("lv");
            assertRebuildBlocked(instance, "timeline is absent");
            Assert.assertEquals("rebuild_blocked", LiveViewCheckpointRecoveryPhase.routeName(instance.getCheckpointRestoreRoute()));
            Assert.assertFalse(
                    "a refused rebuild resolved no derived state, so it must not report success",
                    instance.isCheckpointRestoreSucceeded()
            );
            Assert.assertEquals(1, instance.getCheckpointRebuildAttempts());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            Assert.assertEquals("the floor needs no scan", 0, guard.getReproducedRows());
            assertViewRows(ALL_ROWS);
            assertLiveViewsReportsTheBlock();

            // Refresh is stopped, not merely the restore: a base commit moves neither the rows
            // nor the watermark, and nothing faults.
            execute("INSERT INTO tx VALUES ('2026-01-03T10:00:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertViewRows(ALL_ROWS);
            Assert.assertEquals(processedBefore, instance("lv").getLastProcessedSeqTxn());
            assertNoRefreshFaults("lv");

            // Nothing on disk records the block, and nothing needs to: the next restart asks the
            // same question of the same evidence.
            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "timeline is absent");
            assertViewRows(ALL_ROWS);

            // The operator's exit is a deliberate recomputation from what the base holds today.
            execute("DROP LIVE VIEW lv");
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);
            }
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
                    2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
                    2026-01-03T10:00:00.000000Z\tacct-1\t80.0\t2
                    """);
        });
    }

    @Test
    public void testARebuildAheadOfTheBaseApplyWaitsForItAndHealsACompleteBase() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            final LiveViewInstance instance = instance("lv");
            final long baseApplied = instance.getLastProcessedSeqTxn();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                flushAheadOfTheBaseApply(job);
                // Keeps the mid-drain recovery's restore off the timeline, so it asks for the
                // whole-view rebuild.
                writeRepairMarker(instance);
                failMidDrainAheadOfTheBaseApply(job, fault, 1);
                // Pinned where the base had applied, the rebuild would hold the view's table, which
                // has the flushed commit's row, against a snapshot that lacks it: seven rows held
                // against six reproduced, and a refusal of a rebuild that restates nothing. The
                // previous code stood the guard down there instead and ran the rebuild unchecked.
                assertRebuildDeferred(job, instance, baseApplied);
                assertViewRows(ALL_ROWS + rowsAheadOutput(2));

                // One turn after the base applies the four commits. The deferred recovery's
                // rebuild pins a snapshot holding every commit the view's table has output of, so
                // the guard compares - and finds every row the view holds reproduced.
                drainWalQueue();
                drainJob(job);
                final LiveViewRebuildRestatementGuard guard = job.rebuildRestatementGuardForTest();
                Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
                Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_NONE, guard.getVerdict());
                Assert.assertEquals(7, guard.getDurableRows());
                Assert.assertEquals(7, guard.getReproducedRows());
                // The cost of the wait: the rebuild commits at the base's head, four commits past
                // the point the base had applied when the fault landed, so it materializes the
                // lead's commit and the two the fault interrupted itself rather than leaving them
                // to the next drain.
                Assert.assertEquals(baseApplied + 4, instance.getLastProcessedSeqTxn());
                Assert.assertFalse(instance.isWindowStateDirty());
                // The rebuild ran, so the view no longer waits for anything, and says so.
                assertLiveViewsReportsNoRecovery(instance);
                driveRefreshToQuiescence(job);
            }

            capture.drain();
            capture.assertLogged("live view recomputed window state from applied base [view=lv, cause=mid-drain refresh failure]");
            capture.assertNotLogged("live view rebuild from the applied base runs without the restatement guard");
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse(instance.isInvalid());
            assertViewRows(ALL_ROWS + rowsAheadOutput(4));
        });
    }

    @Test
    public void testARebuildAheadOfTheBaseApplyWaitsForItAndRefusesToDropTheOldestDay() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final long baseApplied = instance.getLastProcessedSeqTxn();
            final long generationBefore;
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                flushAheadOfTheBaseApply(job);
                writeRepairMarker(instance);
                generationBefore = newestGeneration(instance);
                failMidDrainAheadOfTheBaseApply(job, fault, 1);
                // Pinned where the base had applied, the rebuild would have stood the guard down and
                // replaced the view with what the surviving days produce. It waits instead.
                assertRebuildDeferred(job, instance, baseApplied);
                final String deferralReason = instance.getCheckpointRecoveryReason();
                assertViewRows(ALL_ROWS + rowsAheadOutput(2));

                // The back-off only paces the retries. Once it has elapsed, a later commit's
                // notification brings the view back with the base still behind: the window-state
                // gate takes the debt, the restore declines again, and the rebuild defers again -
                // through the refresh turn's own apply-lag arm this time, with no fault counted and
                // no second log line for the same target.
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                engine.getLiveViewStateStore().notifyBaseTableCommit(engine.verifyTableName("tx"), baseApplied + 4);
                drainJob(job);
                capture.drain();
                // The retry reached the gate: the restore declined a second time.
                capture.assertLoggedRE("(?s)live view cannot restore its runtime from the checkpoint timeline.*"
                        + "live view cannot restore its runtime from the checkpoint timeline");
                capture.assertOnlyOnce("live view rebuild from the applied base waits for the base table to apply what the view consumed");
                Assert.assertTrue(instance.isWindowStateDirty());
                Assert.assertEquals(baseApplied + 1, instance.getApplyLagDeferTargetSeqTxn());
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertEquals(0, instance.getFlushRetryCount());
                Assert.assertEquals(
                        LiveViewRebuildRestatementGuard.ABSTAIN_NOT_EVALUATED,
                        job.rebuildRestatementGuardForTest().getAbstention()
                );
                Assert.assertEquals(baseApplied + 1, instance.getLastProcessedSeqTxn());
                assertViewRows(ALL_ROWS + rowsAheadOutput(2));
                // Still waiting, and still saying so with the reason the first deferral published:
                // a retry on the same target builds nothing new.
                Assert.assertTrue(instance.isCheckpointRebuildDeferred());
                Assert.assertSame(deferralReason, instance.getCheckpointRecoveryReason());

                drainWalQueue();
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            capture.drain();
            capture.assertLogged("live view rebuild from the applied base refused, it would drop rows the view retains");
            capture.assertNotLogged("live view rebuild from the applied base runs without the restatement guard");
            assertRebuildBlocked(instance, "mid-drain refresh failure");
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            TestUtils.assertContains(
                    instance.getCheckpointRecoveryReason(),
                    "the view holds rows from 2026-01-01T09:00:00.000000Z but the base table's earliest row is at 2026-01-02T09:00:00.000000Z"
            );
            Assert.assertEquals(baseApplied + 1, instance.getLastProcessedSeqTxn());
            Assert.assertEquals(generationBefore, newestGeneration(instance));
            try (Path dir = checkpointsDir(instance)) {
                Assert.assertTrue(LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir));
            }
            assertLiveViewsReportsTheBlock();
            // A view stopped at a running door keeps serving its in-memory lead.
            assertViewRows(ALL_ROWS + rowsAheadOutput(2));
        });
    }

    @Test
    public void testARebuildWaitingOnASuspendedBaseApplyReportsTheWaitUntilTheApplyResumes() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            final TableToken baseToken = engine.verifyTableName("tx");
            final LiveViewInstance instance = instance("lv");
            final long baseApplied = instance.getLastProcessedSeqTxn();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                flushAheadOfTheBaseApply(job);
                writeRepairMarker(instance);
                // The base's WAL apply stops with the view's table holding output of a commit it
                // never applied - an operator's SUSPEND WAL here, a failed apply in the wild. Nothing
                // on the view's side bounds the wait that follows: a deferral charges no retry, so
                // only the apply ends it.
                execute("ALTER TABLE tx SUSPEND WAL");
                failMidDrainAheadOfTheBaseApply(job, fault, 1);
                assertRebuildDeferred(job, instance, baseApplied);
                final String deferralReason = instance.getCheckpointRecoveryReason();

                // Retry after retry, the view waits and keeps saying what it waits for. Before the
                // phase existed, this stretch showed only as a lag behind the base.
                for (int i = 0; i < 3; i++) {
                    drainWalQueue();
                    setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                    engine.getLiveViewStateStore().notifyBaseTableCommit(baseToken, baseApplied + 4);
                    drainJob(job);
                }
                Assert.assertTrue(engine.isWalApplySuspended(baseToken));
                Assert.assertEquals(baseApplied, engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn());
                capture.drain();
                capture.assertOnlyOnce("live view rebuild from the applied base waits for the base table to apply what the view consumed");
                Assert.assertTrue(instance.isCheckpointRebuildDeferred());
                Assert.assertSame(deferralReason, instance.getCheckpointRecoveryReason());
                // Three retries, one wait. base_apply_wait_micros measures from the deferral that
                // opened it, not from the last retry, which is what makes a suspended base look
                // different from a base that is merely a window behind.
                assertQuery("SELECT base_apply_wait_seqtxn, base_apply_wait_micros "
                        + "FROM live_views() WHERE view_name = 'lv'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("base_apply_wait_seqtxn\tbase_apply_wait_micros\n"
                                + (baseApplied + 1) + "\t" + (3 * CLOCK_ADVANCE_MICROS) + "\n");
                Assert.assertTrue(instance.isWindowStateDirty());
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertEquals(0, instance.getFlushRetryCount());
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(baseApplied + 1, instance.getLastProcessedSeqTxn());
                assertViewRows(ALL_ROWS + rowsAheadOutput(2));

                // The apply resumes and lands the four commits, which ends the wait whatever the
                // rebuild then does. Here its first run fails on the applied base's scan: the view
                // owes the recovery still, and is charged for the failure, but no longer reports a
                // wait the base has already satisfied.
                execute("ALTER TABLE tx RESUME WAL");
                drainWalQueue();
                // A fresh base reader, so the rebuild's scan opens the column the fault fails. One
                // pass of the job rather than a drain, because the turn after the failure heals.
                engine.releaseInactive();
                fault.armAppliedScan();
                job.run();
                Assert.assertTrue("the rebuild's scan must have been failed once", fault.hasAppliedScanFired());
                capture.drain();
                capture.assertLogged("live view window-state recompute failed [view=lv, cause=mid-drain refresh failure");
                Assert.assertTrue(instance.isWindowStateDirty());
                Assert.assertEquals(2, instance.getRefreshFaultCount());
                Assert.assertEquals(1, instance.getFlushRetryCount());
                assertLiveViewsReportsNoRecovery(instance);

                // The next turn's rebuild pins a snapshot holding all four commits, compares,
                // finds every row the view holds, and heals.
                driveRefreshToQuiescence(job);
            }

            capture.drain();
            capture.assertLogged("live view recomputed window state from applied base [view=lv, cause=mid-drain refresh failure]");
            capture.assertNotLogged("live view rebuild from the applied base refused");
            assertLiveViewsReportsNoRecovery(instance);
            Assert.assertFalse(instance.isWindowStateDirty());
            Assert.assertEquals(baseApplied + 4, instance.getLastProcessedSeqTxn());
            assertViewRows(ALL_ROWS + rowsAheadOutput(4));
        });
    }

    @Test
    public void testARetryThatRestoresFromTheTimelineEndsTheWaitBeforeTheBaseApplies() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            final TableToken baseToken = engine.verifyTableName("tx");
            final LiveViewInstance instance = instance("lv");
            final long baseApplied = instance.getLastProcessedSeqTxn();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                flushAheadOfTheBaseApply(job);
                writeRepairMarker(instance);
                failMidDrainAheadOfTheBaseApply(job, fault, 1);
                assertRebuildDeferred(job, instance, baseApplied);

                // What kept the recovery off the timeline goes away while the base is still behind.
                // A retry tries the restore before the rebuild, so this one restores in place, which
                // needs nothing from the base's apply, and the wait ends without the apply landing.
                try (Path dir = checkpointsDir(instance)) {
                    LiveViewCheckpointRepairMarker.clear(engine.getConfiguration().getFilesFacade(), dir);
                }
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                engine.getLiveViewStateStore().notifyBaseTableCommit(baseToken, baseApplied + 4);
                drainJob(job);

                capture.drain();
                capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=mid-drain refresh failure");
                capture.assertNotLogged("live view recomputed window state from applied base");
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals(
                        "no whole-view rebuild may have run",
                        LiveViewRebuildRestatementGuard.ABSTAIN_NOT_EVALUATED,
                        job.rebuildRestatementGuardForTest().getAbstention()
                );
                Assert.assertEquals(baseApplied, engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn());
                Assert.assertFalse(instance.isWindowStateDirty());
                assertLiveViewsReportsNoRecovery(instance);

                driveRefreshToQuiescence(job);
            }

            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            assertLiveViewsReportsNoRecovery(instance);
            assertViewRows(ALL_ROWS + rowsAheadOutput(4));
        });
    }

    @Test
    public void testADroppedViewStopsWaitingForTheRebuildItWasDeferring() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            final TableToken baseToken = engine.verifyTableName("tx");
            final LiveViewInstance instance = instance("lv");
            final long baseApplied = instance.getLastProcessedSeqTxn();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                flushAheadOfTheBaseApply(job);
                writeRepairMarker(instance);
                failMidDrainAheadOfTheBaseApply(job, fault, 1);
                assertRebuildDeferred(job, instance, baseApplied);
            }

            // The operator drops the view rather than waiting the base's apply out - the exit the
            // suspended-base case shows an operator needs, taken. DROP LIVE VIEW fences the
            // refresh worker and closes the instance on the SQL thread, and tryCloseIfDropped's
            // two clears run there under the refresh latch. Nothing else on that path clears
            // either one: close() clears neither, and no refresh turn runs again.
            //
            // Unlike the invalidation the two clears mirror, this one cannot be read through
            // live_views() - the row is gone before the clear could be reported - so the drop's
            // disposition is read off the instance, which the caller still holds.
            execute("DROP LIVE VIEW lv");
            Assert.assertTrue(instance.isDropped());
            Assert.assertEquals(LiveViewCheckpointRecoveryPhase.NONE, instance.getCheckpointRecoveryPhase());
            Assert.assertNull(instance.getCheckpointRecoveryReason());
            Assert.assertFalse(instance.isCheckpointRebuildDeferred());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            // A deferred rebuild is an apply-lag wait as well, so the drop ends both halves.
            Assert.assertEquals(Numbers.LONG_NULL, instance.getApplyLagDeferTargetSeqTxn());
            Assert.assertEquals(Numbers.LONG_NULL, instance.getApplyLagDeferSinceUs());
            Assert.assertEquals(Numbers.LONG_NULL, instance.getApplyLagDeferUntilUs());

            // The base is left holding the commits the view never consumed, and is a table like
            // any other once the view that lagged it is gone: its apply lands them, and nothing
            // is waiting on it.
            drainWalQueue();
            Assert.assertEquals(baseApplied + 4, engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn());
            Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
        });
    }

    @Test
    public void testABaseSchemaChangeAheadOfTheBaseApplyDefersTheRebuildUntilTheApplyInvalidatesTheView() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            final TableToken baseToken = engine.verifyTableName("tx");
            final LiveViewInstance instance = instance("lv");
            final long baseApplied = instance.getLastProcessedSeqTxn();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                flushAheadOfTheBaseApply(job);
                // Keeps the drift's own recovery - restoring the accumulators from the timeline in
                // place - off the timeline, so it falls back to the whole-view rebuild.
                writeRepairMarker(instance);
                // The retype and the row that carries it into a fresh WAL segment are sequenced but
                // not applied. The sequencer notifies live views at COMMIT time, so the raw-WAL
                // drain reaches a segment whose 'amount' is no longer the DOUBLE the compiled
                // projection strides and bails with the drift, while the base's apply - and the
                // invalidation the retype earns there - is still behind the commit the view has
                // already flushed. That is what puts a drift in front of a rebuild the view's own
                // coordinate is ahead of; every other route to a drift reads the applied base and
                // so waits for the apply before it can drift at all.
                execute("ALTER TABLE tx ALTER COLUMN amount TYPE FLOAT");
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
                drainJob(job);

                // The drift door's own deferral arm. The rebuild it asked for would pin the base's
                // applied head, behind the commit the view's table already holds output of, so it
                // waits instead - and the wait reaches the back-off rather than escaping the turn's
                // failure handling, which has no other arm that would catch it.
                assertRebuildDeferred(job, instance, DRIFT_CAUSE, baseApplied);
                final String deferralReason = instance.getCheckpointRecoveryReason();
                Assert.assertFalse("the apply has not landed the retype yet", instance.isInvalid());
                assertViewRows(ALL_ROWS + rowsAheadOutput(1));

                // A retry once the back-off has elapsed, with the base still behind: the gate takes
                // the debt the drift left on the instance, the restore declines again, and the
                // rebuild defers again on the same target. The gate recovers any carried debt under
                // the mid-drain cause, so the retry's own line would name that one - there is no
                // second line, because the target has not moved.
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                engine.getLiveViewStateStore().notifyBaseTableCommit(baseToken, baseApplied + 3);
                drainJob(job);
                capture.drain();
                capture.assertOnlyOnce("live view rebuild from the applied base waits for the base table to apply what the view consumed");
                Assert.assertTrue(instance.isCheckpointRebuildDeferred());
                Assert.assertSame(deferralReason, instance.getCheckpointRecoveryReason());
                Assert.assertTrue(instance.isWindowStateDirty());
                Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
                Assert.assertEquals("a deferral charges no retry", 0, instance.getFlushRetryCount());
                Assert.assertEquals(baseApplied + 1, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(
                        LiveViewRebuildRestatementGuard.ABSTAIN_NOT_EVALUATED,
                        job.rebuildRestatementGuardForTest().getAbstention()
                );

                // The apply lands the retype, which invalidates the view on the referenced column
                // it changed. That is where this drift was always going to end: the rebuild the
                // wait was for never runs, and a view that has stopped refreshing waits for
                // nothing, so both the phase and the two apply-wait columns clear.
                drainWalQueue();
                drainJob(job);
            }

            capture.drain();
            capture.assertNotLogged("live view recomputed window state from applied base");
            capture.assertNotLogged("live view rebuild from the applied base refused");
            Assert.assertTrue(instance.isInvalid());
            TestUtils.assertContains(instance.getInvalidationReason(), "change column type operation [column=amount]");
            Assert.assertFalse(instance.isCheckpointRebuildDeferred());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            Assert.assertEquals(LiveViewCheckpointRecoveryPhase.NONE, instance.getCheckpointRecoveryPhase());
            Assert.assertNull(instance.getCheckpointRecoveryReason());
            Assert.assertEquals(Numbers.LONG_NULL, instance.getApplyLagDeferTargetSeqTxn());
            Assert.assertEquals(Numbers.LONG_NULL, instance.getApplyLagDeferSinceUs());
            assertQuery("SELECT view_status, checkpoint_recovery_phase, checkpoint_recovery_reason, "
                    + "base_apply_wait_seqtxn, base_apply_wait_micros "
                    + "FROM live_views() WHERE view_name = 'lv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_status\tcheckpoint_recovery_phase\tcheckpoint_recovery_reason\tbase_apply_wait_seqtxn\tbase_apply_wait_micros
                            invalid\t\t\tnull\tnull
                            """);
            // An invalidated view stays queryable, and the drift never let a row of the drifted
            // segment through: the view holds what it held before the retype was sequenced.
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));
        });
    }

    @Test
    public void testARebuildBehindTheViewsLeadComparesAtOnceAndRefuses() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final long baseApplied = instance.getLastProcessedSeqTxn();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                writeRepairMarker(instance);
                // The view drains the first of three unapplied commits into its lead, so the lead
                // runs past the base's apply while its table does not. The rebuild pins where the
                // base had applied, which holds every commit the table has output of, and drops the
                // lead: the guard compares without waiting for anything.
                failMidDrainAheadOfTheBaseApply(job, fault, 0);
                guard = job.rebuildRestatementGuardForTest();
            }

            capture.drain();
            capture.assertLogged("live view rebuild from the applied base refused, it would drop rows the view retains");
            capture.assertNotLogged("live view rebuild from the applied base waits for the base table");
            capture.assertNotLogged("live view rebuild from the applied base runs without the restatement guard");
            assertRebuildBlocked(instance, "mid-drain refresh failure");
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            Assert.assertEquals(6, guard.getDurableRows());
            Assert.assertEquals(baseApplied, instance.getLastProcessedSeqTxn());
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));
        });
    }

    @Test
    public void testAMidDrainBreachWhoseRebuildIsRefusedInvalidatesTheView() throws Exception {
        // A mid-drain fault that breaches the view's own refresh memory limit, over a base that
        // lost the day the view's oldest rows come from. The recovery's restore from the timeline
        // fails - the failed open of the timeline stands in for a restore no retry gets past, since
        // every natural variant restores in place - so the recovery falls back to the whole-view
        // rebuild, which the guard refuses on the history floor, stopping the view. A stopped view
        // refreshes no more, so handleRefreshFailure charges it nothing - except for a breach. The
        // view's working set does not fit the limit its operator set, so the breach invalidates
        // the view with the tracker's own message, as every other breach of that limit does.
        // Left rebuild_blocked instead, the view would report only the guard's reason, and the
        // breach that stopped it would appear nowhere.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        // Fits everything the view does here; the fault supplies the breach.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 67_108_864);
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final long processedBefore = instance.getLastProcessedSeqTxn();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The first commit gets a refresh task of its own and lands in the view's
                // un-flushed lead; the next two coalesce behind it and drain in one pass, which
                // breaches the limit reading the third after it has fed the second.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[2]);
                drainWalQueue();
                fault.armBreach(2, instance.getMemoryTracker());
                fault.armTimelineOpen();
                drainJob(job);
                Assert.assertTrue("the mid-drain segment read must have breached the limit", fault.hasFired());
                Assert.assertFalse("the recovery's restore must have been failed", fault.isTimelineOpenArmed());
                guard = job.rebuildRestatementGuardForTest();
            }

            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            Assert.assertEquals("the breach is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertTrue("a breach of the view's own limit must invalidate it", instance.isInvalid());
            TestUtils.assertContains(instance.getInvalidationReason(), "query memory limit exceeded [workload=LIVE_VIEW_REFRESH");
            Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
            capture.drain();
            capture.assertLogged("live view could not restore its runtime from the checkpoint timeline, rebuilding from the applied base "
                    + "[view=lv, cause=" + MID_DRAIN_CAUSE + ", error=");
            capture.assertLogged("live view rebuild from the applied base refused, it would drop rows the view retains");
            capture.assertLogged("live view exceeded its refresh memory limit, invalidating [view=lv");
            // The breach, not the guard's refusal, is what live_views() reports the view stopped on.
            assertLiveViewsReportsTheBreach();
            // The view serves only the rows it flushed before the breach.
            assertViewRows(ALL_ROWS);

            // The invalidation is durable: a restart does not retry the rebuild the guard refused.
            shutdown();
            restart();
            final LiveViewInstance restarted = instance("lv");
            Assert.assertTrue(restarted.isInvalid());
            TestUtils.assertContains(restarted.getInvalidationReason(), "query memory limit exceeded [workload=LIVE_VIEW_REFRESH");
            assertLiveViewsReportsTheBreach();
            assertViewRows(ALL_ROWS);
        });
    }

    @Test
    public void testAMidDrainRebuildRefusedOverALostMiddleDayRestartsFromTheTimelineItKept() throws Exception {
        // The base's earliest row stays where it was, so the history floor has nothing to see:
        // the lost partition check refuses, ahead of the rebuild's scan as the floor does.
        assertRefusedMidDrainRebuildRestartsFromTheTimelineItKept(
                "2026-01-02",
                null,
                LiveViewRebuildRestatementGuard.VERDICT_LOST_PARTITION
        );
    }

    @Test
    public void testAMidDrainRebuildRefusedOverAMiddleDayPutBackWithoutItsRowsRestartsFromTheTimelineItKept() throws Exception {
        // The base holds a partition for the lost day again, with one row the view's filter
        // rejects, so only the row shortfall sees the loss. It refuses after the rebuild's scan,
        // in the last step before its replacement commits, which is also where the rebuild
        // retires the timeline.
        assertRefusedMidDrainRebuildRestartsFromTheTimelineItKept(
                "2026-01-02",
                "INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T23:00:00.000000Z', 'acct-1', -1.0)",
                LiveViewRebuildRestatementGuard.VERDICT_ROW_SHORTFALL
        );
    }

    @Test
    public void testAMidDrainRebuildRefusedOverALostOldestDayRestartsFromTheTimelineItKept() throws Exception {
        assertRefusedMidDrainRebuildRestartsFromTheTimelineItKept(
                "2026-01-01",
                null,
                LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR
        );
    }

    @Test
    public void testATransientFaultAheadOfTheRestartRestoreRestoresBeforeTheNextDrain() throws Exception {
        // A restart's recovery attempt runs once per view lifetime. A fault a retry gets past
        // that ends it before the restore runs - here the compile of the view's SELECT failing to
        // open a base file - used to leave the attempt spent and no debt behind, so the next
        // turn drained over accumulators no restore had put back: acct-1's day three would start
        // over at the next commit. The attempt leaves the window-state debt standing instead,
        // and the next turn restores in place before it drains.
        final RestartCompileFault fault = new RestartCompileFault();
        assertMemoryLeak(fault, () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            shutdown();

            engine.buildViewGraphs();
            fault.arm();
            final LiveViewInstance instance = instance("lv");
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                Assert.assertTrue("the restart's compile must have been failed", fault.hasFired());
                Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
                assertViewRows(ALL_ROWS);

                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            // acct-1's day three carries on from 16.0 over one row, not from nothing.
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));
            assertTransientRestoreFaultRetried(instance, guard);

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));
        });
    }

    @Test
    public void testATransientAnchorRestoreFaultRetriesTheResumeOverTheDayTheBaseLost() throws Exception {
        // A late day-three row whose repair resumes from the root at day three's first row, with
        // the restore of that anchor failing once on an error a retry gets past. The repair used
        // to retire the whole timeline on any failed anchor restore, after it had already wiped
        // the runtime. The recovery of that runtime then found no timeline, fell back to the
        // whole-view rebuild, and the guard refused it over the day the base lost: the view
        // stopped, and every restart after it stopped again. The repair hands the fault to the
        // flush-retry accounting instead, with the window-state debt standing and the timeline as
        // it found it, and the turn after the back-off restores in place and resumes again.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            failAnchorRestoreOnceAndRetry(fault, 1);
        });
    }

    @Test
    public void testATransientAnchorRestoreFaultRetriesTheResumeOverTheDayTtlEvicted() throws Exception {
        // testATransientAnchorRestoreFaultRetriesTheResumeOverTheDayTheBaseLost over a base that
        // lost its oldest day to TTL rather than to DROP PARTITION. The TTL change moves the base's
        // metadata version, which the repair meets ahead of its anchor restore, so the case owes a
        // second refresh fault: the drift, which the view recovers from in place.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            // TTL measures a partition's age against the earlier of the table's newest row and
            // the wall clock, so the clock moves past the fixture's last day first.
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            execute("ALTER TABLE tx SET TTL 1 DAY");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertQuery("SELECT min(created_at), count() FROM tx")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            min\tcount
                            2026-01-02T09:00:00.000000Z\t4
                            """);
            assertViewRows(ALL_ROWS);
            failAnchorRestoreOnceAndRetry(fault, 2);
        });
    }

    @Test
    public void testATransientAnchorRestoreFaultThatPersistsRebuildsTheViewOverACompleteBase() throws Exception {
        // testATransientAnchorRestoreFaultThatPersistsStopsTheViewOverTheDayTheBaseLost over a base
        // that still holds every row the view retains. Once the flush-retry budget runs out, the
        // whole-view rebuild the view takes heals it, consuming the late row, rather than the view
        // being invalidated on a fault the rebuild does not need to get past.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            final LiveViewInstance instance = instance("lv");
            final long processedBefore = instance.getLastProcessedSeqTxn();
            fault.armAnchorRestoreOpenUntilDisarmed(PERSISTENT_ERRNO);
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            fault.disarmAll();

            Assert.assertEquals(
                    "every retry the budget allows must have met the fault",
                    configuration.getLiveViewFlushRetryMax(),
                    fault.getAnchorRestoreOpenFailures()
            );
            Assert.assertFalse("a restore fault that persists must not invalidate the view", instance.isInvalid());
            Assert.assertFalse("the rebuild over a complete base must pass the guard", instance.isCheckpointRecoveryBlocked());
            Assert.assertEquals("the rebuild must consume the late row", processedBefore + 1, instance.getLastProcessedSeqTxn());
            capture.drain();
            capture.assertLogged(RESTORE_RETRIES_EXHAUSTED_LINE);
            capture.assertLogged("live view recomputed window state from applied base [view=lv, cause=" + RESTART_RESTORE_CAUSE + ']');
            capture.assertNotLogged("live view refresh budget exhausted, invalidating");
            assertLiveViewsReportsNoRecovery(instance);
            assertViewRows(CORRECTED_DAY_THREE_ROWS);

            shutdown();
            restart();
            assertLiveViewsReportsNoRecovery(instance("lv"));
            assertNoRefreshFaults("lv");
            assertViewRows(CORRECTED_DAY_THREE_ROWS);
        });
    }

    @Test
    public void testATransientAnchorRestoreFaultThatPersistsStopsTheViewOverTheDayTheBaseLost() throws Exception {
        // testATransientAnchorRestoreFaultRetriesTheResumeOverTheDayTheBaseLost with a fault that
        // never clears: every open of the timeline an anchor restore makes fails, while the
        // recovery's restore and the seals open it unharmed. Each retry the back-off paces
        // restores the runtime in place and meets the fault again in the repair, until the
        // flush-retry budget runs out. The view then takes the whole-view rebuild, as a restore
        // that keeps failing does, and the guard refuses it over the day the base lost: the view
        // stops, keeping every row and the timeline the repair never retired. A restart once the
        // fault clears restores the runtime from that timeline and repairs the late row.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final long processedBefore = instance.getLastProcessedSeqTxn();
            final long generationBefore = newestGeneration(instance);
            final long resetsBefore = instance.getCheckpointTimelineResets();
            fault.armAnchorRestoreOpenUntilDisarmed(PERSISTENT_ERRNO);
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            fault.disarmAll();

            Assert.assertFalse("a restore fault that persists must not invalidate the view", instance.isInvalid());
            assertRebuildBlocked(instance, RESTART_RESTORE_CAUSE);
            assertLiveViewsReportsTheBlock();
            Assert.assertEquals(
                    "every retry the budget allows must have met the fault",
                    configuration.getLiveViewFlushRetryMax(),
                    fault.getAnchorRestoreOpenFailures()
            );
            Assert.assertEquals(configuration.getLiveViewFlushRetryMax(), instance.getRefreshFaultCount());
            Assert.assertEquals("the stop must keep the timeline", resetsBefore, instance.getCheckpointTimelineResets());
            Assert.assertEquals("the stop must keep the generation it found", generationBefore, newestGeneration(instance));
            Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
            capture.drain();
            capture.assertLogged(RESTORE_RETRIES_EXHAUSTED_LINE);
            capture.assertLogged("live view rebuild from the applied base refused");
            capture.assertNotLogged("live view refresh budget exhausted, invalidating");
            assertViewRows(ALL_ROWS);

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertLiveViewsReportsNoRecovery(instance("lv"));
            assertNoRefreshFaults("lv");
            Assert.assertEquals("the restart must repair the late row", processedBefore + 1, instance("lv").getLastProcessedSeqTxn());
            assertViewRows(CORRECTED_DAY_THREE_ROWS);
        });
    }

    @Test
    public void testATransientRestoreFaultAfterABaseSchemaChangeRetriesTheRestoreOverTheDayTheBaseLost() throws Exception {
        // The drift of testABaseSchemaChangeRestoresInsteadOfRebuildingAndKeepsTheDayTheBaseLost,
        // with the restore it asks for failing on an error a retry gets past. The whole-view
        // rebuild behind the restore would be refused over the day the base lost, and the view
        // would stop on a fault that clears. The recovery hands the error to the flush-retry
        // accounting instead, and the turn after the back-off restores in place.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("DEDUP UPSERT KEYS(created_at, account_id)");
            dropPartitionAndRefresh("2026-01-01");

            execute("ALTER TABLE tx ADD COLUMN note INT");
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 30.0), "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            fault.armTimelineOpen(TRANSIENT_ERRNO);
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }
            Assert.assertFalse("the drift recovery's restore must have been failed", fault.isTimelineOpenArmed());

            final LiveViewInstance instance = instance("lv");
            assertTransientRestoreFaultRetried(instance, guard);
            capture.assertLogged("live view could not restore its runtime from the checkpoint timeline, retrying [view=lv, cause="
                    + DRIFT_CAUSE + ", error=" + TRANSIENT_RESTORE_ERROR);
            // The day the base lost is still in the view, and the commit that met the drift is
            // materialized on top of the accumulation the retry put back.
            final String resumedRows = ALL_ROWS + "2026-01-03T10:00:00.000000Z\tacct-1\t80.0\t2\n";
            assertViewRows(resumedRows);

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertNoRefreshFaults("lv");
            assertViewRows(resumedRows);
        });
    }

    @Test
    public void testATransientRestoreFaultMidDrainRetriesTheRestoreOverTheDayTheBaseLost() throws Exception {
        // The mid-drain fault of testAMidDrainRebuildRefusedOverALostOldestDayRestartsFromTheTimelineItKept,
        // with the recovery's restore failing on an error a retry gets past. The rebuild behind the
        // restore would be refused over the day the base lost and stop the view, which only a
        // restart would take up again. The recovery hands the error to the flush-retry accounting
        // instead, the window-state debt keeps the drain off the runtime the failed restore left,
        // and the turn after the back-off restores in place and drains on.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final long generationBefore = newestGeneration(instance);
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The first commit lands in the view's un-flushed lead, and the next two coalesce
                // behind it into one pass, which fails reading the third.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[2]);
                drainWalQueue();
                fault.arm(2);
                fault.armTimelineOpen(TRANSIENT_ERRNO);
                drainJob(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertFalse("the recovery's restore must have been failed", fault.isTimelineOpenArmed());
                Assert.assertFalse(
                        "a restore fault a retry gets past must not stop the view",
                        instance.isCheckpointRecoveryBlocked()
                );
                Assert.assertTrue(
                        "the failed restore must leave the window-state debt for a later turn",
                        instance.isWindowStateDirty()
                );
                Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("the failed restore must have kept the generation it found", generationBefore, newestGeneration(instance));

                // The turn after the back-off restores in place and drains the three commits.
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            assertTransientRestoreFaultRetried(instance, guard);
            capture.assertLogged("live view could not restore its runtime from the checkpoint timeline, retrying [view=lv, cause="
                    + MID_DRAIN_CAUSE + ", error=" + TRANSIENT_RESTORE_ERROR);
            assertViewRows(ALL_ROWS + rowsAheadOutput(3));

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS + rowsAheadOutput(3));
        });
    }

    @Test
    public void testATransientRestoreFaultOnARestartRetriesTheRestoreOverTheDayTheBaseLost() throws Exception {
        // A restart whose restore from the timeline fails on an error a retry gets past. The
        // restart used to fall back to the whole-view rebuild, which the guard refuses over the
        // day the base lost, and the view stopped on a fault that clears. The restart leaves the
        // window-state debt instead and hands the error to the flush-retry accounting. The view
        // owes no base commit, so the next one drives it, and its turn restores in place before
        // it drains.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            shutdown();

            engine.buildViewGraphs();
            fault.armTimelineOpen(TRANSIENT_ERRNO);
            final LiveViewInstance instance = instance("lv");
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                Assert.assertFalse("the restart's restore must have been failed", fault.isTimelineOpenArmed());
                Assert.assertFalse(
                        "a restore fault a retry gets past must not stop the view",
                        instance.isCheckpointRecoveryBlocked()
                );
                Assert.assertTrue(
                        "the failed restore must leave the window-state debt for a later turn",
                        instance.isWindowStateDirty()
                );
                Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
                assertViewRows(ALL_ROWS);

                // The accumulators the retry puts back carry acct-1's day three on.
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            assertTransientRestoreFaultRetried(instance, guard);
            capture.assertLogged("could not restore live view from checkpoint timeline, retrying [view=lv, error="
                    + TRANSIENT_RESTORE_ERROR);
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));
        });
    }

    @Test
    public void testATransientRestoreFaultThatPersistsMidDrainStopsTheViewOverTheDayTheBaseLost() throws Exception {
        // testATransientRestoreFaultMidDrainRetriesTheRestoreOverTheDayTheBaseLost with a fault
        // that never clears: every open of the timeline fails. Each retry the back-off paces meets
        // it again, until the flush-retry budget runs out. The view then takes the whole-view
        // rebuild a restore that cannot run falls back to, and the guard refuses it over the day
        // the base lost: the view stops, keeping every row, and a restart once the fault clears
        // restores it from the timeline the stop left alone. A durable invalidation would have
        // ended the view, and the day the base lost with it.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final long generationBefore = newestGeneration(instance);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The first commit lands in the view's un-flushed lead, and the next two coalesce
                // behind it into one pass, which fails reading the third.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[2]);
                drainWalQueue();
                fault.arm(2);
                fault.armTimelineOpenUntilDisarmed(PERSISTENT_ERRNO);
                drainJob(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                // The commits the fault stopped keep the view behind the base, so every retry the
                // back-off paces drives it.
                driveRefreshToQuiescence(job);
            }
            fault.disarmAll();

            Assert.assertFalse("a restore fault that persists must not invalidate the view", instance.isInvalid());
            assertRebuildBlocked(instance, RESTART_RESTORE_CAUSE);
            assertLiveViewsReportsTheBlock();
            Assert.assertEquals(
                    "every retry the budget allows must have met the fault",
                    configuration.getLiveViewFlushRetryMax(),
                    instance.getRefreshFaultCount()
            );
            Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
            Assert.assertEquals("the stop must keep the generation it found", generationBefore, newestGeneration(instance));
            capture.drain();
            capture.assertLogged(RESTORE_RETRIES_EXHAUSTED_LINE);
            capture.assertLogged("live view rebuild from the applied base refused");
            capture.assertNotLogged("live view refresh budget exhausted, invalidating");
            capture.assertNotLogged(REFUSED_RESTORE_RETRY_LINE);
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertLiveViewsReportsNoRecovery(instance("lv"));
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS + rowsAheadOutput(3));
        });
    }

    @Test
    public void testATransientRestoreFaultThatPersistsOnARestartInvalidatesTheViewWhenItsRebuildFails() throws Exception {
        // testATransientRestoreFaultThatPersistsOnARestartRebuildsTheViewOverACompleteBase, with the
        // whole-view rebuild the view takes once the flush-retry budget runs out failing as well, on
        // a read of the applied base. Nothing then puts the window state back, and the budget is
        // spent, so the view invalidates, as it did before that rebuild existed. A rebuild that
        // failed and still counted as handled would leave the view valid with no back-off armed,
        // and every pass would run the restore and the rebuild again while a commit stood pending.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            shutdown();

            engine.buildViewGraphs();
            fault.armTimelineOpenUntilDisarmed(PERSISTENT_ERRNO);
            final LiveViewInstance instance = instance("lv");
            final int maxRetry = configuration.getLiveViewFlushRetryMax();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                Assert.assertTrue("the restart's restore must have been failed", fault.getTimelineOpenFailures() > 0);
                Assert.assertEquals(1, instance.getRefreshFaultCount());

                // A base commit keeps the view behind the base, so every retry the back-off paces
                // drives it. One pass per retry, up to the last one the budget allows.
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES && instance.getRefreshFaultCount() < maxRetry - 1; pass++) {
                    advanceClockToNextRefreshPass();
                    drainJob(job);
                }
                Assert.assertEquals(maxRetry - 1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isInvalid());
                Assert.assertFalse("no rebuild may run while the budget lasts", fault.hasAppliedScanFired());

                // The retry that runs the budget out. Pooled readers of the base keep the
                // partition files they opened, so give them back: the rebuild's scan then opens
                // the file the fault fails, and nothing else in the pass reads it.
                engine.releaseInactive();
                fault.armAppliedScan();
                advanceClockToNextRefreshPass();
                drainJob(job);
                Assert.assertTrue("the rebuild behind the spent budget must have been failed", fault.hasAppliedScanFired());
            }
            fault.disarmAll();

            Assert.assertTrue("a rebuild behind the spent budget that fails must invalidate the view", instance.isInvalid());
            TestUtils.assertEquals("flush retry budget exhausted", instance.getInvalidationReason());
            Assert.assertEquals(
                    "every retry the budget allows must have met the fault",
                    maxRetry,
                    instance.getRefreshFaultCount()
            );
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            capture.drain();
            capture.assertLogged(RESTORE_RETRIES_EXHAUSTED_LINE);
            capture.assertLogged("live view window-state recompute failed [view=lv, cause=" + RESTART_RESTORE_CAUSE + ", error=");
            capture.assertLogged("live view refresh budget exhausted, invalidating [view=lv, retryCount=" + maxRetry);
            capture.assertNotLogged("live view recomputed window state from applied base");
        });
    }

    @Test
    public void testATransientRestoreFaultThatPersistsOnARestartRebuildsTheViewOverACompleteBase() throws Exception {
        // A restart whose restore keeps failing on an error a retry may get past: every open of
        // the timeline fails, as for a timeline file the process can no longer open for writing.
        // The restart and every retry the back-off paces after it meet the same fault, until the
        // flush-retry budget runs out. The view then takes the whole-view rebuild a restore that
        // cannot run falls back to, and over a base that still holds every row the rebuild heals
        // it. A durable invalidation would have ended the view for want of a file the rebuild
        // does not need.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            shutdown();

            engine.buildViewGraphs();
            fault.armTimelineOpenUntilDisarmed(PERSISTENT_ERRNO);
            final LiveViewInstance instance = instance("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                Assert.assertTrue("the restart's restore must have been failed", fault.getTimelineOpenFailures() > 0);
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertTrue(
                        "the failed restore must leave the window-state debt for a later turn",
                        instance.isWindowStateDirty()
                );

                // A base commit keeps the view behind the base, so every retry the back-off paces
                // drives it.
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                Assert.assertFalse("a restore fault that persists must not invalidate the view", instance.isInvalid());
                Assert.assertEquals(
                        "every retry the budget allows must have met the fault",
                        configuration.getLiveViewFlushRetryMax(),
                        instance.getRefreshFaultCount()
                );

                // The rebuilt view drains on, the timeline still failing every open.
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            fault.disarmAll();

            Assert.assertFalse(instance.isInvalid());
            Assert.assertFalse("a rebuild over a complete base must not stop the view", instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse("the rebuild must have settled the window-state debt", instance.isWindowStateDirty());
            Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
            capture.drain();
            capture.assertLogged(RESTORE_RETRIES_EXHAUSTED_LINE);
            capture.assertLogged("live view recomputed window state from applied base [view=lv, cause=" + RESTART_RESTORE_CAUSE + "]");
            capture.assertNotLogged("live view refresh budget exhausted, invalidating");
            capture.assertNotLogged("live view rebuild from the applied base refused");
            assertViewRows(ALL_ROWS + rowsAheadOutput(2));

            // The fault clears and the process restarts over the same rows.
            shutdown();
            restart();
            final LiveViewInstance restarted = instance("lv");
            Assert.assertFalse(restarted.isInvalid());
            Assert.assertFalse(restarted.isCheckpointRecoveryBlocked());
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS + rowsAheadOutput(2));
        });
    }

    @Test
    public void testATransientRestoreFaultThatPersistsOnARestartStopsTheViewOverTheDayTheBaseLost() throws Exception {
        // testATransientRestoreFaultThatPersistsOnARestartRebuildsTheViewOverACompleteBase over a
        // base that lost the day the view's oldest rows come from. The guard refuses the rebuild
        // the view takes once the budget runs out, and the view stops: it keeps every row, and a
        // restart once the fault clears restores it from the timeline the stop left alone.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            final long generationBefore = newestGeneration(instance("lv"));
            shutdown();

            engine.buildViewGraphs();
            fault.armTimelineOpenUntilDisarmed(PERSISTENT_ERRNO);
            final LiveViewInstance instance = instance("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                Assert.assertTrue("the restart's restore must have been failed", fault.getTimelineOpenFailures() > 0);
                // A base commit keeps the view behind the base, so every retry the back-off paces
                // drives it.
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            fault.disarmAll();

            Assert.assertFalse("a restore fault that persists must not invalidate the view", instance.isInvalid());
            assertRebuildBlocked(instance, RESTART_RESTORE_CAUSE);
            assertLiveViewsReportsTheBlock();
            Assert.assertEquals(
                    "every retry the budget allows must have met the fault",
                    configuration.getLiveViewFlushRetryMax(),
                    instance.getRefreshFaultCount()
            );
            Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
            Assert.assertEquals("the stop must keep the generation it found", generationBefore, newestGeneration(instance));
            capture.drain();
            capture.assertLogged(RESTORE_RETRIES_EXHAUSTED_LINE);
            capture.assertLogged("live view rebuild from the applied base refused");
            capture.assertNotLogged("live view refresh budget exhausted, invalidating");
            assertViewRows(ALL_ROWS);

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertLiveViewsReportsNoRecovery(instance("lv"));
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));
        });
    }

    @Test
    public void testABusyReaderPoolMidDrainRetriesTheRestoreOverTheDayTheBaseLost() throws Exception {
        // The mid-drain fault of testATransientRestoreFaultMidDrainRetriesTheRestoreOverTheDayTheBaseLost,
        // with the recovery's restore finding the reader pool of the view's table full. The pool
        // refuses with "table busy" and errno -1, which names no operating system error. Its
        // readers come back the moment it refuses the restore, before the whole-view rebuild
        // behind the restore reads the view's table, so a recovery that took the refusal for a
        // timeline it cannot restore from would have the guard refuse that rebuild over the day
        // the base lost, and the view would stop on a fault that had already cleared. The
        // recovery retries the restore instead, and the turn after the back-off restores in place.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final long generationBefore = newestGeneration(instance);
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewReaderPoolExhaustion busyPool = new LiveViewReaderPoolExhaustion(engine, instance.getLiveViewToken())) {
                engine.setPoolListener(busyPool);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    // The first commit lands in the view's un-flushed lead, and the next two coalesce
                    // behind it into one pass, which fails reading the third.
                    setCurrentMicros(instance.getLastFlushTimeUs());
                    execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                    drainWalQueue();
                    execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
                    execute("INSERT INTO tx VALUES " + ROWS_AHEAD[2]);
                    drainWalQueue();
                    fault.arm(2);
                    fault.armRuntimeRestore(busyPool);
                    drainJob(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                    Assert.assertEquals("the full pool must have refused the recovery's restore", 1, busyPool.getRefusals());
                    Assert.assertFalse("a busy reader pool must not stop the view", instance.isCheckpointRecoveryBlocked());
                    Assert.assertTrue(
                            "the failed restore must leave the window-state debt for a later turn",
                            instance.isWindowStateDirty()
                    );
                    Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
                    Assert.assertEquals("the failed restore must have kept the generation it found", generationBefore, newestGeneration(instance));

                    // The turn after the back-off restores in place and drains the three commits.
                    driveRefreshToQuiescence(job);
                    guard = job.rebuildRestatementGuardForTest();
                } finally {
                    engine.setPoolListener(null);
                }
            }

            assertTransientRestoreFaultRetried(instance, guard);
            capture.assertLogged("live view could not restore its runtime from the checkpoint timeline, retrying [view=lv, cause="
                    + MID_DRAIN_CAUSE + ", error=io.questdb.cairo.EntryUnavailableException: [-1] table busy [reason="
                    + AbstractMultiTenantPool.POOL_SIZE + "]");
            assertViewRows(ALL_ROWS + rowsAheadOutput(3));

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS + rowsAheadOutput(3));
        });
    }

    @Test
    public void testAnUnclassifiedRestoreFaultMidDrainRetriesTheRestoreOverTheDayTheBaseLost() throws Exception {
        // The mid-drain fault of testATransientRestoreFaultMidDrainRetriesTheRestoreOverTheDayTheBaseLost,
        // with the recovery's restore failing on an error that names no cause - errno 0, as a
        // table reader's spin timeouts report. It says nothing about the timeline either, so the
        // recovery still falls back to the whole-view rebuild, which heals a view over a complete
        // base. Over the day the base lost the guard refuses that rebuild, and the refusal no
        // longer stops the view at once: the recovery hands it to the flush-retry accounting, the
        // window-state debt keeps the drain off the runtime, and the turn after the back-off
        // restores in place.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final long generationBefore = newestGeneration(instance);
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The first commit lands in the view's un-flushed lead, and the next two coalesce
                // behind it into one pass, which fails reading the third.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[2]);
                drainWalQueue();
                fault.arm(2);
                fault.armTimelineOpen(0);
                drainJob(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertFalse("the recovery's restore must have been failed", fault.isTimelineOpenArmed());
                Assert.assertEquals(
                        "the guard must have refused the rebuild behind the failed restore",
                        LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR,
                        job.rebuildRestatementGuardForTest().getVerdict()
                );
                Assert.assertFalse(
                        "a refusal behind a restore fault that names no cause must not stop the view at once",
                        instance.isCheckpointRecoveryBlocked()
                );
                Assert.assertTrue(
                        "the refused rebuild must leave the window-state debt for a later turn",
                        instance.isWindowStateDirty()
                );
                Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("the refusal must have kept the generation it found", generationBefore, newestGeneration(instance));
                assertViewRows(ALL_ROWS + rowsAheadOutput(1));

                // The turn after the back-off restores in place and drains the three commits.
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            assertRefusedRebuildRetried(instance, guard, MID_DRAIN_CAUSE, 0);
            capture.assertLogged("live view could not restore its runtime from the checkpoint timeline, rebuilding from the applied base "
                    + "[view=lv, cause=" + MID_DRAIN_CAUSE + ", error=" + UNCLASSIFIED_RESTORE_ERROR);
            assertViewRows(ALL_ROWS + rowsAheadOutput(3));

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS + rowsAheadOutput(3));
        });
    }

    @Test
    public void testAnUnclassifiedRestoreFaultOnARestartRetriesTheRestoreOverTheDayTheBaseLost() throws Exception {
        // testATransientRestoreFaultOnARestartRetriesTheRestoreOverTheDayTheBaseLost with the
        // restore failing on an error that names no cause, errno 0. The restart falls back to the
        // whole-view rebuild as before, and the guard refuses it over the day the base lost. The
        // refusal no longer stops the view: the restart leaves the window-state debt and hands
        // the refusal to the flush-retry accounting, and the turn the next base commit drives
        // restores in place before it drains.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            shutdown();

            engine.buildViewGraphs();
            fault.armTimelineOpen(0);
            final LiveViewInstance instance = instance("lv");
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                Assert.assertFalse("the restart's restore must have been failed", fault.isTimelineOpenArmed());
                Assert.assertEquals(
                        "the guard must have refused the rebuild behind the failed restore",
                        LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR,
                        job.rebuildRestatementGuardForTest().getVerdict()
                );
                Assert.assertFalse(
                        "a refusal behind a restore fault that names no cause must not stop the view at once",
                        instance.isCheckpointRecoveryBlocked()
                );
                Assert.assertTrue(
                        "the refused rebuild must leave the window-state debt for a later turn",
                        instance.isWindowStateDirty()
                );
                Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
                assertViewRows(ALL_ROWS);

                // The accumulators the retry puts back carry acct-1's day three on.
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            assertRefusedRebuildRetried(instance, guard, RESTART_RESTORE_CAUSE, 1);
            capture.assertLogged("could not restore live view from checkpoint timeline, rebuilding derived state [view=lv, error="
                    + UNCLASSIFIED_RESTORE_ERROR);
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));
        });
    }

    @Test
    public void testAnUnclassifiedRestoreFaultThatPersistsStopsTheViewOnceTheRetryBudgetRunsOut() throws Exception {
        // testAnUnclassifiedRestoreFaultMidDrainRetriesTheRestoreOverTheDayTheBaseLost with the
        // restore failing the same way on every retry, as a fault in the restore's own code would.
        // The view retries until the flush-retry budget runs out, and then stops the way a refusal
        // behind a timeline that cannot be restored stops it at once: a stop that keeps every row
        // and that a restart takes up again, not a durable invalidation.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("");
            fault.of(engine.verifyTableName("tx").getDirName());
            dropPartitionAndRefresh("2026-01-01");
            final LiveViewInstance instance = instance("lv");
            final long generationBefore = newestGeneration(instance);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[2]);
                drainWalQueue();
                fault.arm(2);
                fault.armTimelineOpen(0);
                drainJob(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                // Every retry the back-off paces meets the same failed restore.
                for (int i = 0; i < RETRY_BACKOFF_WAITS && !instance.isCheckpointRecoveryBlocked(); i++) {
                    Assert.assertFalse("a retried refusal must not invalidate the view", instance.isInvalid());
                    final long retryUs = nextRefreshRetryMicros();
                    Assert.assertNotEquals("a view that retries must be backing off", Numbers.LONG_NULL, retryUs);
                    setCurrentMicros(retryUs);
                    fault.armTimelineOpen(0);
                    drainJob(job);
                }
            }

            Assert.assertEquals(
                    "every turn up to the budget must have retried the restore",
                    configuration.getLiveViewFlushRetryMax(),
                    instance.getRefreshFaultCount()
            );
            assertRebuildBlocked(instance, MID_DRAIN_CAUSE);
            assertLiveViewsReportsTheBlock();
            Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
            Assert.assertEquals("the stop must keep the generation it found", generationBefore, newestGeneration(instance));
            capture.drain();
            capture.assertLogged(REFUSED_RESTORE_RETRY_LINE + MID_DRAIN_CAUSE);
            capture.assertNotLogged("live view refresh budget exhausted, invalidating");
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertLiveViewsReportsNoRecovery(instance("lv"));
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS + rowsAheadOutput(3));
        });
    }

    @Test
    public void testATurnedOffGuardLetsTheRebuildFollowTheBase() throws Exception {
        assertMemoryLeak(() -> {
            seedSixRows("");
            dropPartitionAndRefresh("2026-01-01");
            shutdown();
            removeTimeline();
            // The escape hatch: an operator who would rather the view track the base's retention
            // than stop gets the rebuild every release before the guard ran.
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_REBUILD_RESTATEMENT_GUARD_ENABLED, "false");

            final LiveViewRebuildRestatementGuard guard = restart();

            assertRebuiltFromAppliedBase("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_DISABLED, guard.getAbstention());
            // The restatement the guard exists to refuse, now asked for: the dropped day's rows
            // are gone from the view.
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
                    2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
                    """);
        });
    }

    @Test
    public void testABacklogThatLegitimatelyRemovesARowIsNotRefused() throws Exception {
        assertMemoryLeak(() -> {
            // A deduplicating base under a filtering view: a replacement that fails the filter
            // takes the replaced row out of the view, and incremental refresh would propagate
            // exactly that. So a rebuild whose snapshot holds such a replacement the view has not
            // consumed yet reproduces fewer rows, and is right to.
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS "
                    + "SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts "
                    + "RANGE BETWEEN '9' MINUTE PRECEDING AND CURRENT ROW) AS v FROM base WHERE i > 0");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                execute("INSERT INTO base (ts, sym, i) VALUES "
                        + "('2026-01-01T00:01:00.000000Z', 'a', 297), "
                        + "('2026-01-01T00:05:00.000000Z', 'a', 500), "
                        + "('2026-01-01T00:09:00.000000Z', 'a', 900)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            // The replacement: applied to the base, never refreshed into the view.
            execute("INSERT INTO base (ts, sym, i) VALUES ('2026-01-01T00:01:00.000000Z', 'a', -108)");
            drainWalQueue();
            shutdown();
            removeTimeline();

            final LiveViewRebuildRestatementGuard guard = restart();

            assertRebuiltFromAppliedBase("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            Assert.assertEquals(
                    "a backlog commit that can legitimately remove an output row must stand the row shortfall down",
                    LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                    guard.getAbstention()
            );
            // A rebuild that stands the row shortfall down over rows the view could lose says so,
            // so a restatement found later has a line explaining why the row shortfall did not
            // stop it. The history floor and the lost partition check held: the replacement left
            // a base row at the view's first timestamp, in the partition it replaced a row of.
            capture.drain();
            capture.assertLogged(ROW_SHORTFALL_STAND_DOWN_LINE + " [view=lv, reason=backlog may remove rows]");
            capture.assertNotLogged("live view rebuild from the applied base refused");
            assertQuery("SELECT ts, sym, i FROM lv")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsym\ti
                            2026-01-01T00:05:00.000000Z\ta\t500
                            2026-01-01T00:09:00.000000Z\ta\t900
                            """);
        });
    }

    @Test
    public void testABacklogThatAddsAColumnAfterAFilteredCommitStillRefusesADayTtlEvicted() throws Exception {
        // The wall clock moves past the base's rows, so TTL measures against the newest one. The
        // backlog's commit reaches the frontier and pushes that newest row to day three, which
        // evicts day one: the loss rides on the commit itself, not on a partition operation.
        setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
        assertLostDayRebuildRefused(
                "TTL 1 DAY WAL",
                true,
                false,
                "INSERT INTO base (ts, sym, i) VALUES ('2026-01-02T00:05:00.000000Z', 'a', -1), ('2026-01-03T12:00:00.000000Z', 'a', -2)",
                "ALTER TABLE base ADD COLUMN note INT"
        );
    }

    @Test
    public void testABacklogThatAddsAColumnAfterAFilteredCommitStillRefusesALostDay() throws Exception {
        // The commit ran without dedup, so it only added a row the filter rejects. A schema change
        // behind it that leaves dedup alone changes nothing about that, and the day the base lost
        // is the restatement the guard refuses.
        assertLostDayRebuildRefused(
                "WAL",
                true,
                false,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'",
                FILTERED_FRONTIER_COMMIT,
                "ALTER TABLE base ADD COLUMN note INT"
        );
    }

    @Test
    public void testABacklogThatAddsAColumnAndDisablesDedupAfterARemovingReplacementIsNotRefused() throws Exception {
        // A schema change that leaves dedup alone sits between the replacement and the DEDUP
        // DISABLE. The walk looks past it to the change that did touch dedup.
        assertDedupBacklogRebuildFollowsTheBase(
                false,
                "DEDUP UPSERT KEYS(ts, sym)",
                FILTERED_REPLACEMENT,
                "ALTER TABLE base ADD COLUMN note INT",
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testABacklogThatChangesTheSchemaButNotDedupAfterAFilteredCommitStillRefusesALostDay() throws Exception {
        // Every structural change a WAL table takes that is not a DEDUP change, in one backlog.
        // None of them can switch dedup on or off: the designated timestamp, which every dedup
        // key set holds, can be neither renamed, retyped nor dropped. RENAME TABLE is the one
        // left out: renaming a view's base invalidates the view, so no rebuild follows it.
        assertLostDayRebuildRefused(
                "WAL",
                true,
                false,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'",
                FILTERED_FRONTIER_COMMIT,
                "ALTER TABLE base ADD COLUMN note INT",
                "ALTER TABLE base RENAME COLUMN note TO memo",
                "ALTER TABLE base ALTER COLUMN memo TYPE LONG",
                "ALTER TABLE base DROP COLUMN memo"
        );
    }

    @Test
    public void testABacklogThatDisablesDedupAfterARemovingReplacementIsNotRefused() throws Exception {
        // The replacement ran under dedup, and the DEDUP DISABLE behind it leaves the snapshot
        // reporting a base without dedup keys. The snapshot's flag does not speak for a commit
        // an earlier schema governed, so the rebuild still follows the base.
        assertDedupBacklogRebuildFollowsTheBase(
                false,
                "DEDUP UPSERT KEYS(ts, sym)",
                FILTERED_REPLACEMENT,
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testABacklogThatDisablesDedupAheadOfAFilteredCommitAndAddsAColumnStillRefusesALostDay() throws Exception {
        // The base deduplicated until the backlog's DEDUP DISABLE, and the commit came after it,
        // so it ran without dedup as the snapshot says. The schema change behind the commit
        // leaves that alone.
        assertLostDayRebuildRefused(
                "WAL DEDUP UPSERT KEYS(ts, sym)",
                true,
                false,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'",
                "ALTER TABLE base DEDUP DISABLE",
                FILTERED_FRONTIER_COMMIT,
                "ALTER TABLE base ADD COLUMN note INT"
        );
    }

    @Test
    public void testABacklogThatDisablesDedupTheBaseNeverHadAfterAFilteredCommitStillRefusesALostDay() throws Exception {
        // The base never deduplicated, so the DEDUP DISABLE changes nothing, but the sequencer
        // cannot say so: its record reads the same as one that ended dedup under a replacement.
        // The row shortfall stands down for that, and the history floor still sees the lost day.
        // A replacement keeps a base row at the timestamp it replaced, so no commit the backlog
        // may hold can move the base's earliest row past the view's.
        assertLostDayRebuildRefused(
                "WAL",
                true,
                false,
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'",
                FILTERED_FRONTIER_COMMIT,
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testABacklogThatEnablesDedupAheadOfARemovingReplacementIsNotRefused() throws Exception {
        // The mirror: the view consumed commits over a base without dedup keys, and the backlog
        // turns dedup on before the replacement. The snapshot deduplicates, as the replacement did.
        assertDedupBacklogRebuildFollowsTheBase(
                false,
                "",
                "ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts, sym)",
                FILTERED_REPLACEMENT
        );
    }

    @Test
    public void testABacklogThatReplacesARangeAfterADedupReplacementIsNotRefused() throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            // A dedup replacement the filter rejects stands only the row shortfall down, and the
            // walk goes on past it. The REPLACE_RANGE commit behind it deletes the base's first
            // day, which moves the base's earliest row past the view's, and incremental refresh
            // would propagate that deletion. So it stands the whole guard down, and the rebuild
            // follows the base rather than meeting the history floor. The commit goes through
            // WalWriter directly, as LiveViewFuzzTest's REPLACE_RANGE operation does.
            seedTwoDayView("WAL DEDUP UPSERT KEYS(ts, sym)", true, fault);
            final long processedBefore = instance("lv").getLastProcessedSeqTxn();
            execute(FILTERED_FRONTIER_COMMIT);
            drainWalQueue();
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("base"))) {
                walWriter.commitWithParams(
                        ts("2026-01-01T00:00:00.000000Z"),
                        ts("2026-01-02T00:00:00.000000Z"),
                        WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
            drainWalQueue();
            Assert.assertEquals("the view must not consume the backlog", processedBefore, instance("lv").getLastProcessedSeqTxn());
            fault.disarm();
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            final LiveViewInstance instance = instance("lv");
            Assert.assertFalse(
                    "the rebuild must follow the base, not stop the view: " + instance.getCheckpointRecoveryReason(),
                    instance.isCheckpointRecoveryBlocked()
            );
            assertRebuiltFromAppliedBase("lv");
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE, guard.getAbstention());
            capture.drain();
            capture.assertLogged("live view rebuild from the applied base runs without the restatement guard [view=lv, reason=backlog may remove rows]");
            capture.assertNotLogged(ROW_SHORTFALL_STAND_DOWN_LINE);
            final String rows = """
                    ts\tsym\ti\tv
                    2026-01-02T00:09:00.000000Z\ta\t900\t900.0
                    """;
            assertFilteredViewRows(rows);
            assertLiveViewsReportsNoRecovery(instance);

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertFilteredViewRows(rows);
        });
    }

    @Test
    public void testABacklogThatReplacesARowAfterTheBaseLostADayOfRowsTheFilterRejectedIsNotRefused() throws Exception {
        // The base loses a day the view holds no row of, then replaces a row the view holds with
        // one the filter rejects. Neither is a loss of the view's rows: the day took only rows the
        // filter rejected, and the replacement is what incremental refresh would propagate.
        assertRejectedDayLossRebuildFollowsTheBase("");
    }

    @Test
    public void testABacklogThatReplacesARowWhileTheViewsFrontierSitsOnAPartitionBoundaryIsNotRefused() throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            // Every row the view holds sits at midnight, so its newest is exactly where the base's
            // last partition begins. A replacement leaves a base row at the timestamp it replaced,
            // so the base still holds a partition over every row the view holds, and the walk over
            // the base's partitions has to cover the view's frontier rather than stop below it:
            // the rebuild follows the base.
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            createFilteredView();
            refreshIntoFilteredView("""
                    INSERT INTO base (ts, sym, i) VALUES
                        ('2026-01-01T00:00:00.000000Z', 'a', 297),
                        ('2026-01-02T00:00:00.000000Z', 'a', 500),
                        ('2026-01-03T00:00:00.000000Z', 'a', 900)""");
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            // A day apart, every row leads its own window, so the sum is the row's own value.
            assertFilteredViewRows("""
                    ts\tsym\ti\tv
                    2026-01-01T00:00:00.000000Z\ta\t297\t297.0
                    2026-01-02T00:00:00.000000Z\ta\t500\t500.0
                    2026-01-03T00:00:00.000000Z\ta\t900\t900.0
                    """);
            applyUnconsumedBacklog(
                    "INSERT INTO base (ts, sym, i) VALUES ('2026-01-02T00:00:00.000000Z', 'a', -108)",
                    "ALTER TABLE base DEDUP DISABLE"
            );
            // The base holds a partition over each of the view's three rows: the replacement kept
            // the middle day, with the row that took the place of the one the view holds.
            assertQuery("SELECT name, numRows FROM table_partitions('base')")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            name\tnumRows
                            2026-01-01\t1
                            2026-01-02\t1
                            2026-01-03\t1
                            """);
            fault.disarm();
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            final LiveViewInstance instance = instance("lv");
            Assert.assertFalse(
                    "the rebuild must follow the base, not stop the view: " + instance.getCheckpointRecoveryReason(),
                    instance.isCheckpointRecoveryBlocked()
            );
            assertRebuiltFromAppliedBase("lv");
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_NONE, guard.getVerdict());
            capture.drain();
            // The stand-down the lost partition check runs behind: the walk this case pins over the
            // base's partitions happens only under it.
            capture.assertLogged(ROW_SHORTFALL_STAND_DOWN_LINE + " [view=lv, reason="
                    + LiveViewRebuildRestatementGuard.abstentionName(LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE)
                    + "]");
            final String replacedRows = """
                    ts\tsym\ti\tv
                    2026-01-01T00:00:00.000000Z\ta\t297\t297.0
                    2026-01-03T00:00:00.000000Z\ta\t900\t900.0
                    """;
            assertFilteredViewRows(replacedRows);
            assertLiveViewsReportsNoRecovery(instance);

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertFilteredViewRows(replacedRows);

            execute("INSERT INTO base (ts, sym, i) VALUES ('2026-01-03T00:05:00.000000Z', 'a', 1000)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertFilteredViewRows(replacedRows + "2026-01-03T00:05:00.000000Z\ta\t1000\t1900.0\n");
            assertLiveViewsReportsNoRecovery(instance("lv"));
        });
    }

    @Test
    public void testABacklogThatReplacesTheBasesEarliestRowWithOneTheFilterRejectsIsNotRefused() throws Exception {
        // The replacement takes the view's first row, the only row of the base's first day, out
        // of the view, and the DEDUP DISABLE behind it leaves the guard unable to tell it from a
        // plain commit. The history floor stays armed over it and must not mistake it for the
        // day the base lost: the base still holds a row at that timestamp, the one that replaced
        // it, so its earliest row does not move.
        assertDedupBacklogRebuildOverRowsFollowsTheBase(
                false,
                "DEDUP UPSERT KEYS(ts, sym)",
                FILTERED_TWO_DAY_ROWS_INSERT,
                FILTERED_TWO_DAY_ROWS,
                """
                        ts\tsym\ti\tv
                        2026-01-02T00:05:00.000000Z\ta\t500\t500.0
                        2026-01-02T00:09:00.000000Z\ta\t900\t1400.0
                        """,
                "INSERT INTO base (ts, sym, i) VALUES ('2026-01-02T00:10:00.000000Z', 'a', 1000)",
                "2026-01-02T00:10:00.000000Z\ta\t1000\t2400.0\n",
                FILTERED_REPLACEMENT,
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testABacklogThatTogglesDedupAheadOfAFilteredCommitStillRefusesALostDay() throws Exception {
        // The DEDUP changes precede the backlog's only commit, which ran without dedup like the
        // snapshot says. So the commit adds a row the filter rejects and removes nothing, and the
        // day the base lost is still the restatement the guard refuses.
        assertLostDayRebuildRefused(
                "WAL",
                true,
                false,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'",
                "ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts, sym)",
                "ALTER TABLE base DEDUP DISABLE",
                FILTERED_FRONTIER_COMMIT
        );
    }

    @Test
    public void testABacklogThatTogglesDedupAfterAFilteredCommitStillRefusesALostDay() throws Exception {
        // The commit ran without dedup, and the DEDUP ENABLE and DISABLE behind it leave the
        // sequencer's record unable to say so. The history floor still sees the lost day.
        assertLostDayRebuildRefused(
                "WAL",
                true,
                false,
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'",
                FILTERED_FRONTIER_COMMIT,
                "ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts, sym)",
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testABacklogThatTogglesDedupAroundARemovingReplacementIsNotRefused() throws Exception {
        // Neither end of the backlog deduplicates, only the replacement between them did.
        assertDedupBacklogRebuildFollowsTheBase(
                false,
                "",
                "ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts, sym)",
                FILTERED_REPLACEMENT,
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testADedupDisableAfterAFilteredCommitStillRefusesALostNewestDay() throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            // The base loses the day that holds the view's frontier, which leaves its earliest row
            // where it was, and the backlog's DEDUP change stands the row shortfall down. The
            // view's last row now sits above every partition the base holds.
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            createFilteredView();
            refreshIntoFilteredView(FILTERED_THREE_DAY_ROWS_INSERT);
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            assertFilteredViewRows(FILTERED_THREE_DAY_ROWS);
            applyUnconsumedBacklog(
                    "ALTER TABLE base DROP PARTITION LIST '2026-01-03'",
                    "INSERT INTO base (ts, sym, i) VALUES ('2026-01-02T00:07:00.000000Z', 'a', -1)",
                    "ALTER TABLE base DEDUP DISABLE"
            );
            fault.disarm();
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            assertLostPartitionRefused(
                    guard,
                    "timeline is absent",
                    LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                    "the view holds a row at 2026-01-03T00:09:00.000000Z but the base table holds no partition "
                            + "between 2026-01-03T00:00:00.000000Z and 2026-01-04T00:00:00.000000Z",
                    FILTERED_THREE_DAY_ROWS
            );

            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "timeline is absent");
            assertFilteredViewRows(FILTERED_THREE_DAY_ROWS);
        });
    }

    @Test
    public void testADedupDisableAfterAFilteredCommitStillRefusesALostNewestDayWhoseRowSitsOnItsBoundary() throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            // The same loss, with the view's frontier exactly at the midnight the day the base lost
            // begins. The range above the base's last partition starts where that row sits, so a
            // refusal that stopped at the frontier rather than reaching it would let the row go.
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            createFilteredView();
            refreshIntoFilteredView("""
                    INSERT INTO base (ts, sym, i) VALUES
                        ('2026-01-01T00:01:00.000000Z', 'a', 297),
                        ('2026-01-02T00:05:00.000000Z', 'a', 500),
                        ('2026-01-03T00:00:00.000000Z', 'a', 900)""");
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            final String rows = """
                    ts\tsym\ti\tv
                    2026-01-01T00:01:00.000000Z\ta\t297\t297.0
                    2026-01-02T00:05:00.000000Z\ta\t500\t500.0
                    2026-01-03T00:00:00.000000Z\ta\t900\t900.0
                    """;
            assertFilteredViewRows(rows);
            applyUnconsumedBacklog(
                    "ALTER TABLE base DROP PARTITION LIST '2026-01-03'",
                    "INSERT INTO base (ts, sym, i) VALUES ('2026-01-02T00:07:00.000000Z', 'a', -1)",
                    "ALTER TABLE base DEDUP DISABLE"
            );
            fault.disarm();
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            assertLostPartitionRefused(
                    guard,
                    "timeline is absent",
                    LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                    "the view holds a row at 2026-01-03T00:00:00.000000Z but the base table holds no partition "
                            + "between 2026-01-03T00:00:00.000000Z and 2026-01-04T00:00:00.000000Z",
                    rows
            );

            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "timeline is absent");
            assertFilteredViewRows(rows);
        });
    }

    @Test
    public void testADedupDisableAfterAFilteredCommitStillRefusesAnOldestDayLostAboveARowTheFilterRejects() throws Exception {
        // The base loses the view's oldest day but keeps an older row the filter rejected, so its
        // earliest row stays below the view's and the history floor cannot see the loss. The
        // backlog's DEDUP change stands the row shortfall down.
        assertLostOldestDayRebuildRefused(
                "",
                false,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-02'",
                FILTERED_LATER_DAYS_FRONTIER_COMMIT,
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testADedupDisableAfterAFilteredCommitStillRefusesAnOldestDayLostAboveTheStartFrom() throws Exception {
        // The same, with the older base row one the view's START FROM leaves out.
        assertLostOldestDayRebuildRefused(
                "",
                true,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-02'",
                FILTERED_LATER_DAYS_FRONTIER_COMMIT,
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testALateRowInTheBacklogStillRefusesAnOldestDayLostAboveARowTheFilterRejects() throws Exception {
        // The base loses the view's oldest day, which held one row of the view, but keeps an
        // older row the filter rejected, so the history floor cannot see the loss. The backlog
        // adds one late row below the view's frontier, in a day the base still holds: the rebuild
        // reproduces three rows for the three the view holds, so the row shortfall, which nothing
        // stood down, finds nothing either. The base partition the view's oldest row lost does.
        assertLostOldestDayRebuildRefused(
                "",
                false,
                LiveViewRebuildRestatementGuard.ABSTAIN_NONE,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-02'",
                FILTERED_LATER_DAYS_LATE_ROW
        );
    }

    @Test
    public void testALateRowInTheBacklogStillRefusesAnOldestDayLostAboveTheStartFrom() throws Exception {
        // The same, with the older base row one the view's START FROM leaves out.
        assertLostOldestDayRebuildRefused(
                "",
                true,
                LiveViewRebuildRestatementGuard.ABSTAIN_NONE,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-02'",
                FILTERED_LATER_DAYS_LATE_ROW
        );
    }

    @Test
    public void testALateRowInTheBacklogStillRefusesADetachedOldestDay() throws Exception {
        // A detached partition is as gone from the base as a dropped one.
        assertLostOldestDayRebuildRefused(
                "",
                false,
                LiveViewRebuildRestatementGuard.ABSTAIN_NONE,
                "ALTER TABLE base DETACH PARTITION LIST '2026-01-02'",
                FILTERED_LATER_DAYS_LATE_ROW
        );
    }

    @Test
    public void testADedupToggleAfterAFilteredCommitStillRefusesADetachedOldestDay() throws Exception {
        // A detached partition is as gone from the base as a dropped one.
        assertLostOldestDayRebuildRefused(
                "",
                false,
                "ALTER TABLE base DETACH PARTITION LIST '2026-01-02'",
                FILTERED_LATER_DAYS_FRONTIER_COMMIT,
                "ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts, sym)",
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testADeduplicatingBacklogThatReachesTheFrontierStillRefusesALostDay() throws Exception {
        // The commit replaces a row the view holds with one the filter rejects, and the base lost
        // its first day. The row shortfall cannot tell the two apart, the history floor can: only
        // the lost day moves the base's earliest row.
        assertLostDayRebuildRefused(
                "WAL DEDUP UPSERT KEYS(ts, sym)",
                true,
                false,
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'",
                FILTERED_FRONTIER_COMMIT
        );
    }

    @Test
    public void testADeduplicatingBacklogThatReachesTheFrontierStillRefusesALostMiddleDay() throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            // The commit may replace a row the view holds with one the filter rejects, so the row
            // shortfall stands down, and the middle day the base lost leaves its earliest row
            // where it was. The view's row from that day sits in no partition the base holds.
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            createFilteredView();
            refreshIntoFilteredView(FILTERED_THREE_DAY_ROWS_INSERT);
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            assertFilteredViewRows(FILTERED_THREE_DAY_ROWS);
            applyUnconsumedBacklog(
                    "ALTER TABLE base DROP PARTITION LIST '2026-01-02'",
                    "INSERT INTO base (ts, sym, i) VALUES ('2026-01-03T00:05:00.000000Z', 'a', -1)"
            );
            fault.disarm();
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            assertLostPartitionRefused(
                    guard,
                    "timeline is absent",
                    LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                    FILTERED_THREE_DAY_LOST_DAY_EVIDENCE,
                    FILTERED_THREE_DAY_ROWS
            );

            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "timeline is absent");
            assertFilteredViewRows(FILTERED_THREE_DAY_ROWS);
        });
    }

    @Test
    public void testADeduplicatingBacklogThatReachesTheFrontierStillRefusesALostHourInACompositeViewPartition() throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            // testADeduplicatingBacklogThatReachesTheFrontierStillRefusesALostMiddleDay, over a
            // base partitioned by HOUR and a view's table partitioned by DAY, so the lost partition
            // check has to find the view's row inside one partition of the view's table rather
            // than read it off that table's partition list. A late row the view repairs in makes
            // the day composite: the repair rewrites the day from the late row up at the tail of
            // the column files and leaves the rows it superseded behind as dead space, and every
            // row after it appends at the tail too. The base then loses the hour of a row appended
            // after the repair, which sits past the day's first liveRows file rows, where the check
            // only finds it by walking the day's pieces. A binary search of those file rows reads
            // the dead rows instead, misses the row, and lets the rebuild drop it.
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            createBaseView("PARTITION BY DAY START FROM BEGINNING", true);
            // Ten minutes apart, so no row falls inside another's 9-minute RANGE frame.
            refreshIntoFilteredView("""
                    INSERT INTO base (ts, sym, i) VALUES
                        ('2026-01-01T00:01:00.000000Z', 'a', 100),
                        ('2026-01-01T00:21:00.000000Z', 'a', 200),
                        ('2026-01-01T00:31:00.000000Z', 'a', 300),
                        ('2026-01-01T00:41:00.000000Z', 'a', 400),
                        ('2026-01-01T00:51:00.000000Z', 'a', 500)""");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (String row : new String[]{
                        "('2026-01-01T00:11:00.000000Z', 'a', 150)",
                        "('2026-01-01T01:05:00.000000Z', 'a', 600)",
                        "('2026-01-01T02:05:00.000000Z', 'a', 700)"
                }) {
                    execute("INSERT INTO base (ts, sym, i) VALUES " + row);
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                }
            }
            assertNoRefreshFaults("lv");
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            final String rows = """
                    ts\tsym\ti\tv
                    2026-01-01T00:01:00.000000Z\ta\t100\t100.0
                    2026-01-01T00:11:00.000000Z\ta\t150\t150.0
                    2026-01-01T00:21:00.000000Z\ta\t200\t200.0
                    2026-01-01T00:31:00.000000Z\ta\t300\t300.0
                    2026-01-01T00:41:00.000000Z\ta\t400\t400.0
                    2026-01-01T00:51:00.000000Z\ta\t500\t500.0
                    2026-01-01T01:05:00.000000Z\ta\t600\t600.0
                    2026-01-01T02:05:00.000000Z\ta\t700\t700.0
                    """;
            assertFilteredViewRows(rows);
            assertViewRowPastLiveFilePrefix("lv", "2026-01-01T01:05:00.000000Z");
            applyUnconsumedBacklog(
                    "ALTER TABLE base DROP PARTITION LIST '2026-01-01T01'",
                    "INSERT INTO base (ts, sym, i) VALUES ('2026-01-01T02:03:00.000000Z', 'a', -1)"
            );
            fault.disarm();
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            assertLostPartitionRefused(
                    guard,
                    "timeline is absent",
                    LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                    "the view holds a row at 2026-01-01T01:05:00.000000Z but the base table holds no partition "
                            + "between 2026-01-01T01:00:00.000000Z and 2026-01-01T02:00:00.000000Z",
                    rows
            );
        });
    }

    @Test
    public void testAFilteredCommitAboveTheFrontierKeepsTheRowShortfallBehindADedupChange() throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            // The base loses the newest of the view's three days, which leaves its earliest row
            // where it was, and the backlog's commit puts a partition back in that day's place:
            // only the row shortfall sees that loss. The commit lies above the view's frontier, so
            // a DEDUP change behind it cannot have taken a row out of the view, and the shortfall
            // must still compare.
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            createFilteredView();
            refreshIntoFilteredView(FILTERED_THREE_DAY_ROWS_INSERT);
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            assertFilteredViewRows(FILTERED_THREE_DAY_ROWS);
            applyUnconsumedBacklog(
                    "ALTER TABLE base DROP PARTITION LIST '2026-01-03'",
                    "INSERT INTO base (ts, sym, i) VALUES ('2026-01-03T00:10:00.000000Z', 'a', -1)",
                    "ALTER TABLE base DEDUP DISABLE"
            );
            fault.disarm();
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            final LiveViewInstance instance = instance("lv");
            assertRebuildBlocked(instance, "timeline is absent");
            TestUtils.assertContains(
                    instance.getCheckpointRecoveryReason(),
                    "the rebuild reproduces 2 of the 3 rows the view holds up to 2026-01-03T00:09:00.000000Z"
            );
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_ROW_SHORTFALL, guard.getVerdict());
            capture.drain();
            capture.assertNotLogged("live view rebuild from the applied base runs without the restatement guard");
            capture.assertNotLogged(ROW_SHORTFALL_STAND_DOWN_LINE);
            assertFilteredViewRows(FILTERED_THREE_DAY_ROWS);

            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "timeline is absent");
            assertFilteredViewRows(FILTERED_THREE_DAY_ROWS);
        });
    }

    @Test
    public void testABaseDedupDisableAfterAFilteredCommitStillRefusesAnOldestDayLostAboveTheStartFromWithNoTimeline() throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            // The running route: a view with no timeline walks past the loss of its oldest day, and
            // the base keeps an older row the view's START FROM leaves out.
            seedLaterDaysView("", true);
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            execute("ALTER TABLE base DROP PARTITION LIST '2026-01-02'");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertFilteredViewRows(FILTERED_LATER_DAYS_ROWS);
            fault.disarm();

            // A commit that reaches the frontier, then the DEDUP DISABLE, which is itself the schema
            // change the drain meets. With no timeline to restore from, it asks for the rebuild.
            execute(FILTERED_LATER_DAYS_FRONTIER_COMMIT);
            execute("ALTER TABLE base DEDUP DISABLE");
            drainWalQueue();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            assertLostPartitionRefused(
                    guard,
                    DRIFT_CAUSE,
                    LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                    FILTERED_LATER_DAYS_LOST_DAY_EVIDENCE,
                    FILTERED_LATER_DAYS_ROWS
            );
            assertDriftRestoreFoundNoGeneration();
        });
    }

    @Test
    public void testABaseSchemaChangeAfterAFilteredCommitStillRefusesALostDayWithNoTimeline() throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            // The running route: a view with no timeline walks past the loss of its base's first
            // day and keeps that day's row.
            seedTwoDayView("WAL", true, fault);
            execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertFilteredViewRows(FILTERED_TWO_DAY_ROWS);
            fault.disarm();

            // A commit that reaches the frontier, then a schema change the view survives. The
            // drain meets the drift, and with no timeline to restore from, asks for the rebuild.
            execute(FILTERED_FRONTIER_COMMIT);
            execute("ALTER TABLE base ADD COLUMN note INT");
            drainWalQueue();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            final LiveViewInstance instance = instance("lv");
            assertRebuildBlocked(instance, DRIFT_CAUSE);
            TestUtils.assertContains(instance.getCheckpointRecoveryReason(), FILTERED_LOST_DAY_EVIDENCE);
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            assertFilteredViewRows(FILTERED_TWO_DAY_ROWS);
            capture.drain();
            assertDriftRestoreFoundNoGeneration();
            capture.assertNotLogged("live view rebuild from the applied base runs without the restatement guard");
        });
    }

    @Test
    public void testALostCommitBehindADedupDisableAfterARemovingReplacementIsNotRefused() throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            // The walk reads the replacement and the DEDUP DISABLE behind it, and goes on past
            // them to a commit whose WAL is gone. That commit ran without dedup and adds a row the
            // filter rejects, but the replacement the walk already read still stands the row
            // shortfall down: a comparison would refuse the rebuild, on every restart.
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            createFilteredView();
            refreshIntoFilteredView(FILTERED_ROWS_INSERT);
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            applyUnconsumedBacklog(FILTERED_REPLACEMENT, "ALTER TABLE base DEDUP DISABLE");
            final TableToken baseToken = engine.verifyTableName("base");
            final long processedBefore = instance("lv").getLastProcessedSeqTxn();
            try (WalWriter held = engine.getWalWriter(baseToken)) {
                Assert.assertEquals("every earlier commit must sit in the first WAL", 1, held.getWalId());
                execute("INSERT INTO base (ts, sym, i) VALUES ('2026-01-01T00:07:00.000000Z', 'a', -3)");
            }
            drainWalQueue();
            Assert.assertEquals("the view must not consume the backlog", processedBefore, instance("lv").getLastProcessedSeqTxn());
            fault.disarm();
            shutdown();
            final File secondWal = new File(
                    new File(engine.getConfiguration().getDbRoot(), baseToken.getDirName()),
                    WalUtils.WAL_NAME_BASE + 2
            );
            Assert.assertTrue("the insert must have taken a second WAL", secondWal.isDirectory());
            try (Path p = new Path()) {
                p.of(secondWal.getAbsolutePath());
                Assert.assertTrue("could not remove " + secondWal, engine.getConfiguration().getFilesFacade().rmdir(p));
            }

            final LiveViewRebuildRestatementGuard guard = restart();

            final LiveViewInstance instance = instance("lv");
            Assert.assertFalse(
                    "the rebuild must follow the base, not stop the view: " + instance.getCheckpointRecoveryReason(),
                    instance.isCheckpointRecoveryBlocked()
            );
            assertRebuiltFromAppliedBase("lv");
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_UNREADABLE, guard.getAbstention());
            capture.drain();
            capture.assertLogged("guardChecks=history floor and base partitions,");
            capture.assertLogged(ROW_SHORTFALL_STAND_DOWN_LINE + " [view=lv, reason=backlog unreadable]");
            assertFilteredViewRows(FILTERED_REPLACED_ROWS);
            assertLiveViewsReportsNoRecovery(instance);

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertFilteredViewRows(FILTERED_REPLACED_ROWS);
        });
    }

    @Test
    public void testALostBaseWalRederiveOverABacklogThatDisablesDedupAfterARemovingReplacementIsNotRefused() throws Exception {
        assertMemoryLeak(() -> {
            // The view restores from its timeline, and its drain meets the lost segment. The
            // replacement's commit is exactly what the re-derive cannot read, and the DEDUP
            // DISABLE after it is on the sequencer, which the loss left readable. That commit may
            // have run under dedup, so the guard abstains and the re-derive follows the base.
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            createFilteredView();
            refreshIntoFilteredView(FILTERED_ROWS_INSERT);
            assertFilteredViewRows(FILTERED_ROWS);
            execute(FILTERED_REPLACEMENT);
            execute("ALTER TABLE base DEDUP DISABLE");
            drainWalQueue();
            shutdown();
            removeBaseWal("base");

            final LiveViewRebuildRestatementGuard guard = restart();

            final LiveViewInstance instance = instance("lv");
            Assert.assertFalse(
                    "the re-derive must follow the base, not stop the view: " + instance.getCheckpointRecoveryReason(),
                    instance.isCheckpointRecoveryBlocked()
            );
            Assert.assertFalse(instance.isInvalid());
            capture.drain();
            capture.assertLogged("live view re-derived from the applied base after base WAL loss");
            capture.assertNotLogged("live view rebuild from the applied base refused");
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_UNREADABLE, guard.getAbstention());
            assertFilteredViewRows(FILTERED_REPLACED_ROWS);
            assertLiveViewsReportsNoRecovery(instance);

            execute(FILTERED_APPEND);
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertFilteredViewRows(FILTERED_REPLACED_ROWS + FILTERED_APPEND_OUTPUT);
        });
    }

    @Test
    public void testALostBaseWalBacklogOverADeduplicatingBaseStillRefusesALostDay() throws Exception {
        // The same, with the backlog's commits unreadable: over a base that deduplicates, any of
        // them may be a replacement, and none of them can move the base's earliest row.
        assertLostDayRebuildRefused(
                "WAL DEDUP UPSERT KEYS(ts, sym)",
                true,
                true,
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_UNREADABLE,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'",
                FILTERED_FRONTIER_COMMIT
        );
    }

    @Test
    public void testALostBaseWalBacklogThatAddsAColumnAndDisablesDedupAfterARemovingReplacementIsNotRefused() throws Exception {
        // The replacement's commit is what the rebuild cannot read. The sequencer still records
        // what followed it, and the check looks past the schema change that leaves dedup alone to
        // the DEDUP DISABLE that leaves the replacement's dedup unknown.
        assertDedupBacklogRebuildFollowsTheBase(
                true,
                "DEDUP UPSERT KEYS(ts, sym)",
                FILTERED_REPLACEMENT,
                "ALTER TABLE base ADD COLUMN note INT",
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testALostBaseWalBacklogThatDisablesDedupAfterAFilteredCommitStillRefusesALostDay() throws Exception {
        // The base never deduplicated, and the rebuild cannot read the backlog's commits. The
        // DEDUP DISABLE the sequencer records after them stands the row shortfall down, and the
        // history floor still sees the lost day.
        assertLostDayRebuildRefused(
                "WAL",
                true,
                true,
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_UNREADABLE,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'",
                FILTERED_FRONTIER_COMMIT,
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testAPurgedBacklogBehindARefusalStaysRefusedAcrossASchemaChange() throws Exception {
        // WalPurgeJob.runSerially is interval-gated off the millisecond clock, which this class
        // freezes. Without this the sweep below silently does nothing.
        setProperty(PropertyKey.CAIRO_WAL_PURGE_INTERVAL, 0);
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            // A filtering view over a base without dedup walks past the loss of the base's first
            // day, and the restart that finds no timeline refuses the rebuild.
            seedTwoDayView("WAL", true, fault);
            execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertFilteredViewRows(FILTERED_TWO_DAY_ROWS);
            fault.disarm();
            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "timeline is absent");

            // Ingestion goes on while the view is stopped, and a blocked view holds no WAL floor:
            // the routine sweep takes every base WAL the restart closed. The sequencer keeps the
            // record of each commit, not the commit.
            execute("INSERT INTO base (ts, sym, i) VALUES ('2026-01-03T00:05:00.000000Z', 'a', 7)");
            drainWalQueue();
            // Under ADAPTIVE the base keeps its WAL back to its own save points, which would hide
            // the view's floor; save points at the applied head lift that hold.
            releaseSavePointHolds("base");
            engine.releaseInactive();
            setCurrentMicros(currentMicros + 60_000_000L);
            try (WalPurgeJob purgeJob = new WalPurgeJob(engine)) {
                purgeJob.drain(0);
            }
            Assert.assertEquals("the sweep must have taken the base's WAL", 0, countBaseWalDirs("base"));
            // A schema change that leaves dedup alone, behind the commit the sweep took.
            execute("ALTER TABLE base ADD COLUMN note INT");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            // The commit ran without dedup, as the base always has, so it cannot have taken a row
            // out of the view. The guard compares and refuses again, as it did before the sweep.
            final LiveViewInstance instance = instance("lv");
            assertRebuildBlocked(instance, "timeline is absent");
            TestUtils.assertContains(instance.getCheckpointRecoveryReason(), FILTERED_LOST_DAY_EVIDENCE);
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            assertFilteredViewRows(FILTERED_TWO_DAY_ROWS);
            capture.drain();
            capture.assertLogged("live view could not read the rebuild's base backlog [view=lv, fromSeqTxn=2, toSeqTxn=4, guardChecks=history floor, base partitions and row shortfall,");
            capture.assertNotLogged("live view rebuild from the applied base runs without the restatement guard");

            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "timeline is absent");
            assertFilteredViewRows(FILTERED_TWO_DAY_ROWS);
        });
    }

    @Test
    public void testAPurgedBacklogBehindALostMiddleDayRefusalStaysRefusedAcrossADedupDisable() throws Exception {
        assertPurgedMiddleDayRefusalSurvivesADedupDisable("WAL");
    }

    @Test
    public void testAPurgedBacklogOverADeduplicatingBaseStaysRefusedAcrossADedupDisable() throws Exception {
        assertPurgedMiddleDayRefusalSurvivesADedupDisable("WAL DEDUP UPSERT KEYS(ts, sym)");
    }

    @Test
    public void testARestartThatLostTheBaseWalBehindADedupDisableStillRefusesAnOldestDayLostAboveARowTheFilterRejects() throws Exception {
        assertMemoryLeak(() -> {
            // No fault: the view keeps its timeline and walks past the loss of its oldest day, and
            // the base keeps an older row the filter rejected. A restore that captured the applied
            // base and not its WAL leaves the timeline nothing to replay the backlog from, and the
            // rebuild cannot read the backlog either. The sequencer still records its DEDUP DISABLE.
            seedLaterDaysView("", false);
            execute("ALTER TABLE base DROP PARTITION LIST '2026-01-02'");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertFilteredViewRows(FILTERED_LATER_DAYS_ROWS);
            applyUnconsumedBacklog(FILTERED_LATER_DAYS_FRONTIER_COMMIT, "ALTER TABLE base DEDUP DISABLE");
            shutdown();
            removeBaseWal("base");

            final LiveViewRebuildRestatementGuard guard = restart();

            assertLostPartitionRefused(
                    guard,
                    "timeline restore failed",
                    LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_UNREADABLE,
                    FILTERED_LATER_DAYS_LOST_DAY_EVIDENCE,
                    FILTERED_LATER_DAYS_ROWS
            );

            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "timeline restore failed");
            assertFilteredViewRows(FILTERED_LATER_DAYS_ROWS);
        });
    }

    @Test
    public void testAViewPartitionedByMonthFollowsABaseThatLostADayOfRowsTheFilterRejected() throws Exception {
        // The view's one partition spans the day the base lost, and holds no row inside it.
        assertRejectedDayLossRebuildFollowsTheBase("PARTITION BY MONTH");
    }

    @Test
    public void testAViewPartitionedByMonthRefusesADayItsBaseLostBehindADedupDisable() throws Exception {
        // The view's one partition spans the day the base lost and the days around it, so only
        // the rows inside that partition can say whether the view holds any of the lost day.
        assertLostOldestDayRebuildRefused(
                "PARTITION BY MONTH",
                false,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-02'",
                FILTERED_LATER_DAYS_FRONTIER_COMMIT,
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testAnUnfilteredViewRefusesALostDayBehindAFrontierCommitThatDedupDisableFollows() throws Exception {
        // A view without a filter loses no row to a replacement, whatever dedup did to it, so a
        // DEDUP DISABLE behind a commit that reached the frontier is no reason to stand down.
        assertLostDayRebuildRefused(
                "WAL DEDUP UPSERT KEYS(ts, sym)",
                false,
                false,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'",
                FILTERED_FRONTIER_COMMIT,
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testAnUnfilteredViewRefusesALostDayBehindAnUnreadableCommitThatDedupDisableFollows() throws Exception {
        // The same, with the backlog's commits unreadable: without a filter, a commit the rebuild
        // cannot read still cannot take a row out of the view.
        assertLostDayRebuildRefused(
                "WAL DEDUP UPSERT KEYS(ts, sym)",
                false,
                true,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'",
                FILTERED_FRONTIER_COMMIT,
                "ALTER TABLE base DEDUP DISABLE"
        );
    }

    @Test
    public void testAnUnreadableBacklogBehindADedupDisableStillRefusesALostDay() throws Exception {
        // The DEDUP DISABLE comes before the first commit the rebuild cannot read, and no commit
        // ahead of it reached the frontier. So the unreadable commit ran without dedup, as the
        // snapshot says, and only a DEDUP change after it could leave that in doubt.
        assertLostDayRebuildRefused(
                "WAL DEDUP UPSERT KEYS(ts, sym)",
                true,
                true,
                "ALTER TABLE base DEDUP DISABLE",
                FILTERED_FRONTIER_COMMIT,
                "ALTER TABLE base DROP PARTITION LIST '2026-01-01'"
        );
    }

    @Test
    public void testAnUnreadableBacklogIgnoresDedupChangesTheSnapshotHasNotApplied() throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            seedTwoDayView("WAL", true, fault);
            applyUnconsumedBacklog("ALTER TABLE base DROP PARTITION LIST '2026-01-01'", FILTERED_FRONTIER_COMMIT);
            // The base's apply stops, and DEDUP changes land on the sequencer past everything the
            // rebuild's snapshot holds. The base applied the backlog's commits without dedup, and
            // what the sequencer records after the snapshot has no say in that.
            execute("ALTER TABLE base SUSPEND WAL");
            applyUnconsumedBacklog("ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts, sym)", "ALTER TABLE base DEDUP DISABLE");
            final TableToken baseToken = engine.verifyTableName("base");
            Assert.assertEquals(
                    "the DEDUP changes must stay unapplied",
                    engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn() + 2,
                    engine.getTableSequencerAPI().lastTxn(baseToken)
            );
            fault.disarm();

            assertLostDayRebuildRefusedOnRestart(true, LiveViewRebuildRestatementGuard.ABSTAIN_NONE);
        });
    }

    @Test
    public void testAnUnreadableDedupHistoryRefusesUntilARestartCanReadIt() throws Exception {
        final DedupHistoryOpenFault fault = new DedupHistoryOpenFault();
        assertMemoryLeak(fault, () -> {
            // The finding's backlog: a replacement under dedup, then DEDUP DISABLE. Whether the
            // replacement ran under dedup is on the sequencer's record of that DEDUP DISABLE, and
            // the restart cannot read it. With the history unknown, the guard compares, as it
            // would over a base that never deduplicated, and a restart retries the question.
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            createFilteredView();
            refreshIntoFilteredView(FILTERED_ROWS_INSERT);
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            applyUnconsumedBacklog(FILTERED_REPLACEMENT, "ALTER TABLE base DEDUP DISABLE");
            fault.disarm();
            fault.armDedupHistory(engine.verifyTableName("base"));
            shutdown();

            LiveViewRebuildRestatementGuard guard = restart();

            assertRebuildBlocked(instance("lv"), "timeline is absent");
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_ROW_SHORTFALL, guard.getVerdict());
            assertFilteredViewRows(FILTERED_ROWS);
            Assert.assertTrue("the restart must have tried to read the dedup history", fault.getDedupHistoryFailures() > 0);
            capture.drain();
            capture.assertLogged("live view could not read a base schema change, the rebuild guard compares [view=lv");
            capture.assertNotLogged("live view rebuild from the applied base runs without the restatement guard");

            // The history reads again, and the next restart finds the replacement ran under dedup.
            fault.disarmDedupHistory();
            shutdown();

            guard = restart();

            final LiveViewInstance instance = instance("lv");
            Assert.assertFalse(
                    "the rebuild must follow the base, not stop the view: " + instance.getCheckpointRecoveryReason(),
                    instance.isCheckpointRecoveryBlocked()
            );
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE, guard.getAbstention());
            assertFilteredViewRows(FILTERED_REPLACED_ROWS);
            assertLiveViewsReportsNoRecovery(instance);

            execute(FILTERED_APPEND);
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertFilteredViewRows(FILTERED_REPLACED_ROWS + FILTERED_APPEND_OUTPUT);
        });
    }

    @Test
    public void testGuardAbstentionsCompareNothing() {
        final LiveViewRebuildRestatementGuard guard = new LiveViewRebuildRestatementGuard();
        Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NOT_EVALUATED, guard.getAbstention());
        final int[] abstentions = {
                LiveViewRebuildRestatementGuard.ABSTAIN_DISABLED,
                LiveViewRebuildRestatementGuard.ABSTAIN_NOTHING_RETAINED,
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_UNREADABLE,
                LiveViewRebuildRestatementGuard.ABSTAIN_FORMAT_UPGRADE,
                LiveViewRebuildRestatementGuard.ABSTAIN_DEDUP_RESTORE_MISMATCH,
                LiveViewRebuildRestatementGuard.ABSTAIN_MAT_VIEW_BASE
        };
        for (int abstention : abstentions) {
            // Armed over evidence both checks would refuse, then stood down: nothing it held
            // survives the disarm, and nothing it is shown afterwards counts.
            guard.arm(10, ts("2026-01-01T00:00:00.000000Z"), ts("2026-01-02T00:00:00.000000Z"), 0, 0);
            guard.disarm(abstention);
            guard.observe(ts("2026-01-01T12:00:00.000000Z"));
            Assert.assertEquals(abstention, guard.getAbstention());
            Assert.assertFalse(guard.isHistoryFloorBreached());
            Assert.assertFalse(guard.isBasePartitionLost());
            Assert.assertFalse(guard.isRowShortfall());
            Assert.assertEquals(0, guard.getReproducedRows());
            Assert.assertNotEquals("not evaluated", LiveViewRebuildRestatementGuard.abstentionName(abstention));
        }
        // The name the stand-down line of a rebuild over a materialized view reports.
        Assert.assertEquals(
                "materialized view base",
                LiveViewRebuildRestatementGuard.abstentionName(LiveViewRebuildRestatementGuard.ABSTAIN_MAT_VIEW_BASE)
        );
    }

    @Test
    public void testGuardHistoryFloorIsStrictAndCoversAnEmptyBase() {
        final LiveViewRebuildRestatementGuard guard = new LiveViewRebuildRestatementGuard();
        final long viewMin = ts("2026-01-01T09:00:00.000000Z");
        final long viewMax = ts("2026-01-03T09:00:00.000000Z");

        // A base row AT the view's earliest timestamp may be the one that produced it.
        guard.arm(6, viewMin, viewMax, 4, viewMin);
        Assert.assertFalse(guard.isHistoryFloorBreached());
        guard.arm(6, viewMin, viewMax, 4, viewMin - 1);
        Assert.assertFalse(guard.isHistoryFloorBreached());
        guard.arm(6, viewMin, viewMax, 4, viewMin + 1);
        Assert.assertTrue(guard.isHistoryFloorBreached());

        // An empty base has no earliest row to compare against, and every row the view holds is
        // below its floor - whatever the minimum the reader reports for no rows.
        guard.arm(6, viewMin, viewMax, 0, Long.MIN_VALUE);
        Assert.assertTrue(guard.isHistoryFloorBreached());
        guard.refuse(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR);
        final StringSink sink = new StringSink();
        guard.appendEvidence(sink, MicrosTimestampDriver.INSTANCE);
        TestUtils.assertEquals("the view holds rows from 2026-01-01T09:00:00.000000Z but the base table holds no rows", sink);
    }

    @Test
    public void testGuardLostPartitionRefusesOnlyWhatWasRecordedSinceArming() {
        final LiveViewRebuildRestatementGuard guard = new LiveViewRebuildRestatementGuard();
        final long viewMin = ts("2026-01-01T09:00:00.000000Z");
        final long viewMax = ts("2026-01-03T09:00:00.000000Z");
        final long lostRow = ts("2026-01-02T09:00:00.000000Z");
        final long lostPartitionLo = ts("2026-01-02T00:00:00.000000Z");
        final long lostPartitionHi = ts("2026-01-03T00:00:00.000000Z");
        final int[] abstentions = {
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_UNREADABLE
        };
        for (int abstention : abstentions) {
            // Stood down to the history floor and the lost partition check over a floor that
            // holds: nothing is lost until a row is recorded.
            guard.arm(3, viewMin, viewMax, 3, viewMin);
            guard.disarmRowShortfall(abstention);
            Assert.assertFalse(guard.isBasePartitionLost());
            guard.observeLostPartition(lostRow, lostPartitionLo, lostPartitionHi);
            Assert.assertTrue(guard.isBasePartitionLost());
            Assert.assertFalse(guard.isHistoryFloorBreached());
            Assert.assertFalse(guard.isRowShortfall());
            guard.refuse(LiveViewRebuildRestatementGuard.VERDICT_LOST_PARTITION);
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_LOST_PARTITION, guard.getVerdict());
            final StringSink sink = new StringSink();
            guard.appendEvidence(sink, MicrosTimestampDriver.INSTANCE);
            TestUtils.assertEquals(
                    "the view holds a row at 2026-01-02T09:00:00.000000Z but the base table holds no partition "
                            + "between 2026-01-02T00:00:00.000000Z and 2026-01-03T00:00:00.000000Z",
                    sink
            );

            // The next rebuild's arming forgets the row and the verdict, and so does a full
            // stand-down.
            guard.arm(3, viewMin, viewMax, 3, viewMin);
            Assert.assertFalse(guard.isBasePartitionLost());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_NONE, guard.getVerdict());
            guard.disarmRowShortfall(abstention);
            guard.observeLostPartition(lostRow, lostPartitionLo, lostPartitionHi);
            guard.disarm(abstention);
            Assert.assertFalse(guard.isBasePartitionLost());
        }
    }

    @Test
    public void testGuardLostPartitionRefusesBesideAnArmedRowShortfall() {
        final LiveViewRebuildRestatementGuard guard = new LiveViewRebuildRestatementGuard();
        final long viewMin = ts("2026-01-01T09:00:00.000000Z");
        final long viewMax = ts("2026-01-03T09:00:00.000000Z");
        final long lostRow = ts("2026-01-02T09:00:00.000000Z");

        // Armed with nothing stood down, over a floor that holds: a row recorded in a base
        // partition that is gone is a loss whatever the recompute goes on to count.
        guard.arm(3, viewMin, viewMax, 3, viewMin);
        Assert.assertFalse(guard.isBasePartitionLost());
        guard.observeLostPartition(lostRow, ts("2026-01-02T00:00:00.000000Z"), ts("2026-01-03T00:00:00.000000Z"));
        Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
        Assert.assertTrue(guard.isBasePartitionLost());
        Assert.assertFalse(guard.isHistoryFloorBreached());

        // The recompute reproduces as many rows as the view holds: a late row the backlog added
        // stands where the lost one did, so the count alone finds nothing.
        guard.observe(viewMin);
        guard.observe(viewMax - 1);
        guard.observe(viewMax);
        Assert.assertEquals(3, guard.getReproducedRows());
        Assert.assertFalse(guard.isRowShortfall());
        Assert.assertTrue("the count must not clear the lost partition", guard.isBasePartitionLost());

        guard.refuse(LiveViewRebuildRestatementGuard.VERDICT_LOST_PARTITION);
        Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_LOST_PARTITION, guard.getVerdict());
        final StringSink sink = new StringSink();
        guard.appendEvidence(sink, MicrosTimestampDriver.INSTANCE);
        TestUtils.assertEquals(
                "the view holds a row at 2026-01-02T09:00:00.000000Z but the base table holds no partition "
                        + "between 2026-01-02T00:00:00.000000Z and 2026-01-03T00:00:00.000000Z",
                sink
        );

        // The row shortfall still compares when no partition is lost.
        guard.arm(3, viewMin, viewMax, 3, viewMin);
        guard.observe(viewMin);
        Assert.assertFalse(guard.isBasePartitionLost());
        Assert.assertTrue(guard.isRowShortfall());
    }

    @Test
    public void testGuardRowShortfallCountsOnlyRowsAtOrBelowTheFrontier() {
        final LiveViewRebuildRestatementGuard guard = new LiveViewRebuildRestatementGuard();
        final long viewMax = ts("2026-01-03T09:00:00.000000Z");
        guard.arm(3, ts("2026-01-01T09:00:00.000000Z"), viewMax, 3, ts("2026-01-01T09:00:00.000000Z"));

        guard.observe(ts("2026-01-01T09:00:00.000000Z"));
        guard.observe(viewMax);
        // Above the frontier: a row from a base transaction the view had not consumed. It adds
        // to the recompute, not to what the recompute reproduces of the view.
        guard.observe(viewMax + 1);
        Assert.assertEquals(2, guard.getReproducedRows());
        Assert.assertTrue(guard.isRowShortfall());
        guard.refuse(LiveViewRebuildRestatementGuard.VERDICT_ROW_SHORTFALL);
        final StringSink sink = new StringSink();
        guard.appendEvidence(sink, MicrosTimestampDriver.INSTANCE);
        TestUtils.assertEquals("the rebuild reproduces 2 of the 3 rows the view holds up to 2026-01-03T09:00:00.000000Z", sink);

        guard.observe(viewMax);
        Assert.assertFalse("a recompute that reproduces every row is no shortfall", guard.isRowShortfall());
    }

    @Test
    public void testGuardRowShortfallDisarmKeepsTheHistoryFloor() {
        final LiveViewRebuildRestatementGuard guard = new LiveViewRebuildRestatementGuard();
        final long viewMin = ts("2026-01-01T09:00:00.000000Z");
        final long viewMax = ts("2026-01-03T09:00:00.000000Z");
        final int[] abstentions = {
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_UNREADABLE
        };
        for (int abstention : abstentions) {
            // Armed over evidence both checks would refuse, then stood down over a backlog that
            // may hold a dedup replacement: the recompute's count no longer counts, and the
            // history floor still refuses.
            guard.arm(10, viewMin, viewMax, 4, viewMin + 1);
            guard.disarmRowShortfall(abstention);
            guard.observe(viewMin);
            Assert.assertEquals(abstention, guard.getAbstention());
            Assert.assertEquals(0, guard.getReproducedRows());
            Assert.assertFalse(guard.isRowShortfall());
            Assert.assertTrue(guard.isHistoryFloorBreached());
            guard.refuse(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR);
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            final StringSink sink = new StringSink();
            guard.appendEvidence(sink, MicrosTimestampDriver.INSTANCE);
            TestUtils.assertEquals(
                    "the view holds rows from 2026-01-01T09:00:00.000000Z but the base table's earliest row is at 2026-01-01T09:00:00.000001Z",
                    sink
            );

            // A replacement at the view's earliest timestamp leaves the base's earliest row there.
            guard.arm(10, viewMin, viewMax, 4, viewMin);
            guard.disarmRowShortfall(abstention);
            Assert.assertFalse(guard.isHistoryFloorBreached());
            Assert.assertFalse(guard.isRowShortfall());
        }
    }

    /**
     * Asserts the disposition every refusal leaves: a stopped view that is not a durable
     * invalidation, blocked on the rebuild phase with a reason naming the route that asked for
     * the rebuild and the operator's ways out.
     */
    private static void assertRebuildBlocked(LiveViewInstance instance, String cause) {
        Assert.assertTrue("the view must be stopped", instance.isCheckpointRecoveryBlocked());
        Assert.assertFalse("a rebuild block is not a format block", instance.isCheckpointFormatBlocked());
        Assert.assertEquals(LiveViewCheckpointRecoveryPhase.REBUILD_BLOCKED, instance.getCheckpointRecoveryPhase());
        Assert.assertFalse("a refused rebuild must not write _lv.s.invalid", instance.isInvalid());
        final String reason = instance.getCheckpointRecoveryReason();
        TestUtils.assertContains(reason, "rebuilding the view from its base table would drop rows it retains [cause=" + cause + "]");
        TestUtils.assertContains(reason, "DROP and re-create the view");
        TestUtils.assertContains(reason, "cairo.live.view.rebuild.restatement.guard.enabled=false");
    }

    /**
     * The operator text a deferred rebuild publishes, waiting for the base to apply
     * {@code rebuildSeqTxn} on behalf of the recovery {@code cause} names.
     */
    private static String deferralReason(String cause, long rebuildSeqTxn) {
        return "rebuilding the view from its base table waits for the base table to apply what the view consumed "
                + "[cause=" + cause + ", baseTable=tx, rebuildSeqTxn=" + rebuildSeqTxn + "]: the view's table "
                + "holds output of base commits the base table has not applied yet, and nothing has moved. Refresh "
                + "resumes on its own once the base table applies seqTxn " + rebuildSeqTxn + "; a base table whose WAL "
                + "apply is suspended (see wal_tables()) keeps the view waiting until the apply resumes";
    }

    /**
     * The watermarks {@code _lv.s} holds on disk for {@code viewToken}: last processed, applied
     * and consumed, in that order.
     */
    private static String durableWatermarks(TableToken viewToken) {
        try (
                BlockFileReader reader = new BlockFileReader(configuration);
                Path path = new Path()
        ) {
            path.of(configuration.getDbRoot()).concat(viewToken).concat(LiveViewState.LIVE_VIEW_STATE_FILE_NAME);
            reader.of(path.$());
            final LiveViewStateReader state = new LiveViewStateReader().of(reader, viewToken);
            return state.getLastProcessedSeqTxn() + "," + state.getAppliedWatermark() + "," + state.getLvConsumedSeqTxn();
        }
    }

    /**
     * Whether {@code name} is a checkpoint data segment still carrying its temporary suffix: the
     * file a repair's replay opens when it freezes a root, and a seal opens when it stages one.
     */
    private static boolean isStagedSegment(LPSZ name) {
        return Utf8s.containsAscii(name, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME)
                && Utf8s.containsAscii(name, DATA_SEGMENT_PATH_PART)
                && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TMP_SUFFIX);
    }

    /**
     * The view rows the first {@code count} of {@link #ROWS_AHEAD} produce, in order.
     */
    private static String rowsAheadOutput(int count) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++) {
            sb.append(ROWS_AHEAD_OUTPUT[i]);
        }
        return sb.toString();
    }

    /**
     * Applies each of {@code backlog} to the base, one apply at a time, without refreshing the
     * view.
     */
    private void applyUnconsumedBacklog(String... backlog) throws Exception {
        final long processedBefore = instance("lv").getLastProcessedSeqTxn();
        for (String statement : backlog) {
            execute(statement);
            drainWalQueue();
        }
        Assert.assertEquals("the view must not consume the backlog", processedBefore, instance("lv").getLastProcessedSeqTxn());
    }

    /**
     * Refreshes three positive rows into a view filtering {@code i > 0} while every open of its
     * {@code _timeline} fails, so the view's table holds their output and no checkpoint describes
     * it. Then applies {@code backlog} to the base without refreshing the view - a replacement of
     * the first row with one the filter rejects, around DEDUP changes - and restarts, first
     * removing the base's WAL when {@code isBaseWalLost}. The restart finds no timeline and
     * rebuilds from the applied base, which legitimately holds one output row fewer: the rebuild
     * must follow the base, a second restart must keep it, and a later commit must still reach
     * the view.
     */
    private void assertDedupBacklogRebuildFollowsTheBase(
            boolean isBaseWalLost,
            String dedupClause,
            String... backlog
    ) throws Exception {
        assertDedupBacklogRebuildOverRowsFollowsTheBase(
                isBaseWalLost,
                dedupClause,
                FILTERED_ROWS_INSERT,
                FILTERED_ROWS,
                FILTERED_REPLACED_ROWS,
                FILTERED_APPEND,
                FILTERED_APPEND_OUTPUT,
                backlog
        );
    }

    /**
     * The same, over the rows {@code rowsInsert} commits, which the view holds as {@code rows}
     * and a rebuild that follows the base holds as {@code replacedRows}. {@code append} is the
     * later commit that must still reach the view, as {@code appendOutput}.
     */
    private void assertDedupBacklogRebuildOverRowsFollowsTheBase(
            boolean isBaseWalLost,
            String dedupClause,
            String rowsInsert,
            String rows,
            String replacedRows,
            String append,
            String appendOutput,
            String... backlog
    ) throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL " + dedupClause);
            createFilteredView();
            refreshIntoFilteredView(rowsInsert);
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            assertFilteredViewRows(rows);
            applyUnconsumedBacklog(backlog);
            fault.disarm();
            shutdown();
            if (isBaseWalLost) {
                removeBaseWal("base");
            }

            final LiveViewRebuildRestatementGuard guard = restart();

            final LiveViewInstance instance = instance("lv");
            Assert.assertFalse(
                    "the rebuild must follow the base, not stop the view: " + instance.getCheckpointRecoveryReason(),
                    instance.isCheckpointRecoveryBlocked()
            );
            assertRebuiltFromAppliedBase("lv");
            Assert.assertEquals(
                    "a replacement that ran under dedup can legitimately remove an output row",
                    isBaseWalLost
                            ? LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_UNREADABLE
                            : LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                    guard.getAbstention()
            );
            assertFilteredViewRows(replacedRows);
            assertLiveViewsReportsNoRecovery(instance);

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertFilteredViewRows(replacedRows);
            assertLiveViewsReportsNoRecovery(instance("lv"));

            execute(append);
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertFilteredViewRows(replacedRows + appendOutput);
            assertLiveViewsReportsNoRecovery(instance("lv"));
        });
    }

    /**
     * Asserts the base metadata drift recovery tried to restore the runtime from the view's
     * timeline and found no generation in it, which is what sends it to the rebuild the caller
     * asserts refused. The view never published a generation, and the anchor lookup of the repair
     * the drift interrupts opens the view's {@code _timeline}, which creates an empty one. That
     * repair retires the timeline only once its replay has ended, so the empty file is still there
     * when the recovery reads it.
     */
    private void assertDriftRestoreFoundNoGeneration() {
        capture.assertLogged("live view could not restore its runtime from the checkpoint timeline, rebuilding from the applied base "
                + "[view=lv, cause=base table metadata change, error=");
        capture.assertLogged("live view checkpoint has no valid generation to restore");
    }

    private void assertFilteredViewRows(String expected) throws Exception {
        assertQuery("SELECT ts, sym, i, v FROM lv")
                .noLeakCheck()
                .timestamp("ts")
                .expectSize()
                .returns(expected);
    }

    /**
     * Seeds {@link #FILTERED_TWO_DAY_ROWS} into a view over a base created with
     * {@code tableOptions}, filtering {@code i > 0} when {@code isFiltered}, while every open of
     * its {@code _timeline} fails. Then applies {@code backlog} to the base without refreshing
     * the view - a loss of the base's first day among it, and the base's WAL with it when
     * {@code isBaseWalLost} - and restarts. See {@link #assertLostDayRebuildRefusedOnRestart}.
     */
    private void assertLostDayRebuildRefused(
            String tableOptions,
            boolean isFiltered,
            boolean isBaseWalLost,
            String... backlog
    ) throws Exception {
        assertLostDayRebuildRefused(
                tableOptions,
                isFiltered,
                isBaseWalLost,
                LiveViewRebuildRestatementGuard.ABSTAIN_NONE,
                backlog
        );
    }

    /**
     * The same, for a guard that compares with {@code abstention} in force: either
     * {@link LiveViewRebuildRestatementGuard#ABSTAIN_NONE}, both checks, or the row shortfall's
     * stand-down over a backlog that may hold a dedup replacement, which keeps the history floor.
     */
    private void assertLostDayRebuildRefused(
            String tableOptions,
            boolean isFiltered,
            boolean isBaseWalLost,
            int abstention,
            String... backlog
    ) throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            seedTwoDayView(tableOptions, isFiltered, fault);
            applyUnconsumedBacklog(backlog);
            fault.disarm();
            assertLostDayRebuildRefusedOnRestart(isBaseWalLost, abstention);
        });
    }

    /**
     * Restarts a view that holds {@link #FILTERED_TWO_DAY_ROWS} and no timeline over a base that
     * lost its first day, first removing the base's WAL when {@code isBaseWalLost}. The restart
     * rebuilds from the applied base, whose history floor sees the lost day, so the guard must
     * refuse, on that restart and the next, and keep every row. {@code abstention} is what the
     * guard compares with: {@link LiveViewRebuildRestatementGuard#ABSTAIN_NONE} when no backlog
     * commit can have taken a row out of the view, and otherwise the row shortfall's stand-down,
     * which leaves the history floor to refuse.
     */
    private void assertLostDayRebuildRefusedOnRestart(boolean isBaseWalLost, int abstention) throws Exception {
        shutdown();
        if (isBaseWalLost) {
            removeBaseWal("base");
        }

        final LiveViewRebuildRestatementGuard guard = restart();

        final LiveViewInstance instance = instance("lv");
        assertRebuildBlocked(instance, "timeline is absent");
        TestUtils.assertContains(instance.getCheckpointRecoveryReason(), FILTERED_LOST_DAY_EVIDENCE);
        Assert.assertEquals(abstention, guard.getAbstention());
        Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
        capture.drain();
        capture.assertNotLogged("live view rebuild from the applied base runs without the restatement guard");
        if (abstention == LiveViewRebuildRestatementGuard.ABSTAIN_NONE) {
            capture.assertNotLogged(ROW_SHORTFALL_STAND_DOWN_LINE);
        } else {
            capture.assertLogged(ROW_SHORTFALL_STAND_DOWN_LINE + " [view=lv, reason="
                    + LiveViewRebuildRestatementGuard.abstentionName(abstention) + "]");
        }
        if (isBaseWalLost) {
            capture.assertLogged(abstention == LiveViewRebuildRestatementGuard.ABSTAIN_NONE
                    ? "guardChecks=history floor, base partitions and row shortfall,"
                    : "guardChecks=history floor and base partitions,");
        } else {
            capture.assertNotLogged("live view could not read the rebuild's base backlog");
        }
        assertFilteredViewRows(FILTERED_TWO_DAY_ROWS);

        shutdown();
        restart();
        assertRebuildBlocked(instance("lv"), "timeline is absent");
        assertFilteredViewRows(FILTERED_TWO_DAY_ROWS);
    }

    /**
     * Seeds {@link #FILTERED_LATER_DAYS_ROWS} into a view created with {@code viewPartitionBy}
     * while every open of its {@code _timeline} fails, over a base without dedup keys that also
     * holds an older row the view does not - see {@link #seedLaterDaysView}. Then applies
     * {@code backlog} to the base without refreshing the view - a loss of the base's second day
     * and a DEDUP change behind a commit that reaches the frontier among it - and restarts. The
     * history floor cannot see the lost day and the DEDUP change stands the row shortfall down,
     * so the refusal has to come from the base partition the view's oldest row lost, on that
     * restart and the next.
     */
    private void assertLostOldestDayRebuildRefused(
            String viewPartitionBy,
            boolean isOlderRowBelowStartFrom,
            String... backlog
    ) throws Exception {
        assertLostOldestDayRebuildRefused(
                viewPartitionBy,
                isOlderRowBelowStartFrom,
                LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE,
                backlog
        );
    }

    /**
     * The same, for a guard that compares with {@code abstention} in force: the row shortfall's
     * stand-down behind a DEDUP change, or {@link LiveViewRebuildRestatementGuard#ABSTAIN_NONE}
     * for a backlog that leaves the row shortfall armed and adds as many rows below the view's
     * frontier as the lost day held, so the recompute's count comes out even.
     */
    private void assertLostOldestDayRebuildRefused(
            String viewPartitionBy,
            boolean isOlderRowBelowStartFrom,
            int abstention,
            String... backlog
    ) throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            seedLaterDaysView(viewPartitionBy, isOlderRowBelowStartFrom);
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            applyUnconsumedBacklog(backlog);
            fault.disarm();
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            assertLostPartitionRefused(
                    guard,
                    "timeline is absent",
                    abstention,
                    FILTERED_LATER_DAYS_LOST_DAY_EVIDENCE,
                    FILTERED_LATER_DAYS_ROWS
            );
            capture.assertNotLogged("live view could not read the rebuild's base backlog");

            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "timeline is absent");
            assertFilteredViewRows(FILTERED_LATER_DAYS_ROWS);
        });
    }

    /**
     * Asserts the refusal a whole-view rebuild meets when the view holds a row in a base partition
     * that no longer exists, behind a backlog that stood the row shortfall down with
     * {@code abstention}, or left it armed when that is
     * {@link LiveViewRebuildRestatementGuard#ABSTAIN_NONE}: a stopped view whose reason names the
     * route {@code cause} and the {@code evidence}, a refusal that came ahead of the scan, no
     * rebuild that ran without the guard, and every one of {@code rows} kept.
     */
    private void assertLostPartitionRefused(
            LiveViewRebuildRestatementGuard guard,
            String cause,
            int abstention,
            String evidence,
            String rows
    ) throws Exception {
        final LiveViewInstance instance = instance("lv");
        assertRebuildBlocked(instance, cause);
        TestUtils.assertContains(instance.getCheckpointRecoveryReason(), evidence);
        Assert.assertEquals(abstention, guard.getAbstention());
        Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_LOST_PARTITION, guard.getVerdict());
        Assert.assertEquals("the lost partition check needs no scan", 0, guard.getReproducedRows());
        capture.drain();
        if (abstention == LiveViewRebuildRestatementGuard.ABSTAIN_NONE) {
            capture.assertNotLogged(ROW_SHORTFALL_STAND_DOWN_LINE);
        } else {
            capture.assertLogged(ROW_SHORTFALL_STAND_DOWN_LINE + " [view=lv, reason="
                    + LiveViewRebuildRestatementGuard.abstentionName(abstention) + "]");
        }
        capture.assertNotLogged("live view rebuild from the applied base runs without the restatement guard");
        if (abstention == LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_UNREADABLE) {
            capture.assertLogged("guardChecks=history floor and base partitions,");
        }
        assertFilteredViewRows(rows);
    }

    /**
     * Asserts a view whose deferred rebuild ran, or whose recovery otherwise finished, reports no
     * recovery at all: both recovery columns NULL beside an {@code active} status.
     */
    private void assertLiveViewsReportsNoRecovery(LiveViewInstance instance) throws Exception {
        Assert.assertFalse(instance.isCheckpointRebuildDeferred());
        Assert.assertEquals(LiveViewCheckpointRecoveryPhase.NONE, instance.getCheckpointRecoveryPhase());
        Assert.assertNull(instance.getCheckpointRecoveryReason());
        // The wait the rebuild was in goes with the phase: a view that owes nothing waits for
        // nothing, so the two base_apply_wait_* columns read NULL beside the two recovery ones.
        Assert.assertEquals(Numbers.LONG_NULL, instance.getApplyLagDeferSinceUs());
        Assert.assertEquals(Numbers.LONG_NULL, instance.getApplyLagDeferTargetSeqTxn());
        assertQuery("SELECT view_status, checkpoint_recovery_phase, invalidation_reason, checkpoint_recovery_reason, "
                + "base_apply_wait_seqtxn, base_apply_wait_micros "
                + "FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("""
                        view_status\tcheckpoint_recovery_phase\tinvalidation_reason\tcheckpoint_recovery_reason\tbase_apply_wait_seqtxn\tbase_apply_wait_micros
                        active\t\t\t\tnull\tnull
                        """);
    }

    private void assertLiveViewsReportsTheBlock() throws Exception {
        assertQuery("SELECT view_status, checkpoint_recovery_phase, "
                + "invalidation_reason = checkpoint_recovery_reason AS reason_mirrored "
                + "FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("""
                        view_status\tcheckpoint_recovery_phase\treason_mirrored
                        invalid\trebuild_blocked\ttrue
                        """);
    }

    private void assertLiveViewsReportsTheBreach() throws Exception {
        assertQuery("SELECT view_status, invalidation_reason LIKE 'query memory limit exceeded%' AS breach_reported "
                + "FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("""
                        view_status\tbreach_reported
                        invalid\ttrue
                        """);
    }

    /**
     * Refreshes {@link #FILTERED_THREE_DAY_ROWS} into a view with no timeline over a base created
     * with {@code tableOptions}, which then loses the middle day behind a commit above the view's
     * frontier, and restarts: the lost partition check refuses, beside a row shortfall nothing
     * stood down. A blocked view holds no WAL
     * floor, so the routine sweep takes the base's WAL behind the refusal, and a DEDUP DISABLE
     * lands on the base after the commits the sweep took. The restart that follows cannot read
     * those commits, and the DEDUP DISABLE leaves it unable to say they ran without dedup, so the
     * row shortfall stands down. The day the base lost must still refuse, on that restart and the
     * next, and every row must stay.
     */
    private void assertPurgedMiddleDayRefusalSurvivesADedupDisable(String tableOptions) throws Exception {
        // WalPurgeJob.runSerially is interval-gated off the millisecond clock, which this class
        // freezes. Without this the sweep below silently does nothing.
        setProperty(PropertyKey.CAIRO_WAL_PURGE_INTERVAL, 0);
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY " + tableOptions);
            createFilteredView();
            refreshIntoFilteredView(FILTERED_THREE_DAY_ROWS_INSERT);
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            assertFilteredViewRows(FILTERED_THREE_DAY_ROWS);
            applyUnconsumedBacklog(
                    "ALTER TABLE base DROP PARTITION LIST '2026-01-02'",
                    "INSERT INTO base (ts, sym, i) VALUES ('2026-01-04T00:05:00.000000Z', 'a', 7)"
            );
            fault.disarm();
            shutdown();
            final LiveViewRebuildRestatementGuard firstGuard = restart();
            assertRebuildBlocked(instance("lv"), "timeline is absent");
            TestUtils.assertContains(instance("lv").getCheckpointRecoveryReason(), FILTERED_THREE_DAY_LOST_DAY_EVIDENCE);
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, firstGuard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_LOST_PARTITION, firstGuard.getVerdict());

            // Under ADAPTIVE the base keeps its WAL back to its own save points, which would hide
            // the view's floor; save points at the applied head lift that hold.
            releaseSavePointHolds("base");
            engine.releaseInactive();
            setCurrentMicros(currentMicros + 60_000_000L);
            try (WalPurgeJob purgeJob = new WalPurgeJob(engine)) {
                purgeJob.drain(0);
            }
            Assert.assertEquals("the sweep must have taken the base's WAL", 0, countBaseWalDirs("base"));
            execute("ALTER TABLE base DEDUP DISABLE");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            assertLostPartitionRefused(
                    guard,
                    "timeline is absent",
                    LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_UNREADABLE,
                    FILTERED_THREE_DAY_LOST_DAY_EVIDENCE,
                    FILTERED_THREE_DAY_ROWS
            );

            shutdown();
            restart();
            assertRebuildBlocked(instance("lv"), "timeline is absent");
            assertFilteredViewRows(FILTERED_THREE_DAY_ROWS);
        });
    }

    /**
     * Asserts the whole-view rebuild a mid-drain recovery asked for waited for the base's apply
     * instead of running: nothing pinned a snapshot, nothing was refused, rebuilt or charged to the
     * retry budget, and the window-state debt stands on the instance behind an apply-lag back-off
     * that names the commit the view flushed past the base's applied head. The wait is reported:
     * the view is not stopped, so {@code live_views()} keeps it {@code active} and says what it
     * waits for through the two recovery columns alone.
     */
    private void assertRebuildDeferred(LiveViewRefreshJob job, LiveViewInstance instance, long baseApplied) throws Exception {
        assertRebuildDeferred(job, instance, MID_DRAIN_CAUSE, baseApplied);
    }

    /**
     * The same, for a deferral a named recovery asked for. Both running doors reach the rebuild
     * the same way, so both report the same pair of columns under the same phase; only the cause
     * the reason and the log line carry tells them apart.
     */
    private void assertRebuildDeferred(
            LiveViewRefreshJob job,
            LiveViewInstance instance,
            String cause,
            long baseApplied
    ) throws Exception {
        capture.drain();
        capture.assertLogged("live view rebuild from the applied base waits for the base table to apply what the view consumed "
                + "[view=lv, cause=" + cause + ", rebuildSeqTxn=" + (baseApplied + 1)
                + ", appliedSeqTxn=" + baseApplied + "]");
        capture.assertNotLogged("live view recomputed window state from applied base");
        Assert.assertEquals(
                "no whole-view rebuild may have pinned a snapshot",
                LiveViewRebuildRestatementGuard.ABSTAIN_NOT_EVALUATED,
                job.rebuildRestatementGuardForTest().getAbstention()
        );
        Assert.assertTrue("the recovery the rebuild owes must carry to a later turn", instance.isWindowStateDirty());
        Assert.assertEquals(baseApplied + 1, instance.getApplyLagDeferTargetSeqTxn());
        Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
        Assert.assertFalse(instance.isInvalid());
        Assert.assertEquals("the fault that asked for the recovery is the one fault", 1, instance.getRefreshFaultCount());
        Assert.assertEquals("a deferral charges no retry", 0, instance.getFlushRetryCount());
        Assert.assertEquals(baseApplied + 1, instance.getLastProcessedSeqTxn());

        Assert.assertTrue("the wait must be reported", instance.isCheckpointRebuildDeferred());
        Assert.assertEquals(LiveViewCheckpointRecoveryPhase.REBUILD_DEFERRED, instance.getCheckpointRecoveryPhase());
        Assert.assertEquals(deferralReason(cause, baseApplied + 1), instance.getCheckpointRecoveryReason());
        // A deferred rebuild is an apply-lag wait like any other, so it reports through the two
        // base_apply_wait_* columns as well: the seqTxn the phase's reason names, and a duration
        // the frozen test clock pins to the stamp the deferral took.
        Assert.assertEquals(currentMicros, instance.getApplyLagDeferSinceUs());
        assertQuery("SELECT view_status, checkpoint_recovery_phase, invalidation_reason, checkpoint_recovery_reason, "
                + "base_apply_wait_seqtxn, base_apply_wait_micros "
                + "FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tcheckpoint_recovery_phase\tinvalidation_reason\tcheckpoint_recovery_reason\t"
                        + "base_apply_wait_seqtxn\tbase_apply_wait_micros\n"
                        + "active\trebuild_deferred\t\t" + deferralReason(cause, baseApplied + 1) + "\t"
                        + (baseApplied + 1) + "\t0\n");
    }

    /**
     * Has the base lose {@code lostDay}, then fails a turn mid-drain together with the restore
     * its recovery tries first: a transient fault fails the one open of the view's timeline the
     * restore makes. The recovery falls back to the whole-view rebuild, which the guard refuses
     * with {@code verdict}, stopping the view. With {@code putBack}, the view filters
     * {@code amount > 0} and the base takes that commit after it lost the day: a row the filter
     * rejects, above every row the view holds of the lost day, which gives the day a partition
     * again and the view no row. The refusal must leave the timeline as the fault
     * found it, so the restart that runs the recovery again, with the fault gone, restores from
     * that timeline rather than meeting the same refusal on a rebuild: the view keeps every row,
     * drains the commits the failed turn stopped at, and folds a commit made after the restart
     * onto the restored accumulators.
     */
    private void assertRefusedMidDrainRebuildRestartsFromTheTimelineItKept(
            String lostDay,
            @Nullable String putBack,
            int verdict
    ) throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            seedSixRows("", putBack != null ? "WHERE amount > 0" : "");
            fault.of(engine.verifyTableName("tx").getDirName());
            dropPartitionAndRefresh(lostDay);
            if (putBack != null) {
                execute(putBack);
                drainWalQueue();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                }
                assertViewRows(ALL_ROWS);
                assertNoRefreshFaults("lv");
            }
            final LiveViewInstance instance = instance("lv");
            final long generationBefore = newestGeneration(instance);
            final int boundariesBefore = countSealedBoundaries("lv");
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The first commit lands in the view's un-flushed lead, and the next two coalesce
                // behind it into one pass, which fails reading the third.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
                drainWalQueue();
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[1]);
                execute("INSERT INTO tx VALUES " + ROWS_AHEAD[2]);
                drainWalQueue();
                fault.arm(2);
                fault.armTimelineOpen();
                drainJob(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertFalse("the recovery's restore must have been failed", fault.isTimelineOpenArmed());
                guard = job.rebuildRestatementGuardForTest();
            }

            capture.drain();
            capture.assertLogged("live view could not restore its runtime from the checkpoint timeline, rebuilding from the applied base "
                    + "[view=lv, cause=" + MID_DRAIN_CAUSE + ", error=");
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(verdict, guard.getVerdict());
            assertRebuildBlocked(instance, MID_DRAIN_CAUSE);
            assertLiveViewsReportsTheBlock();
            Assert.assertEquals("the refusal must keep the generation it found", generationBefore, newestGeneration(instance));
            Assert.assertEquals("the refusal must keep every root it found", boundariesBefore, countSealedBoundaries("lv"));
            assertViewRows(ALL_ROWS + rowsAheadOutput(1));

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            final LiveViewInstance restarted = instance("lv");
            assertLiveViewsReportsNoRecovery(restarted);
            assertNoRefreshFaults("lv");
            assertViewRows(ALL_ROWS + rowsAheadOutput(3));

            execute("INSERT INTO tx VALUES " + ROWS_AHEAD[3]);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertNoRefreshFaults("lv");
            assertLiveViewsReportsNoRecovery(restarted);
            assertViewRows(ALL_ROWS + rowsAheadOutput(4));
        });
    }

    /**
     * Refreshes rows on three days into a view created with {@code viewPartitionBy} while every
     * open of its {@code _timeline} fails, over a deduplicating base whose middle day holds only a
     * row the filter rejects. Then the base loses that day, replaces a row the view holds with one
     * the filter rejects, and disables dedup, all without refreshing the view, and the view
     * restarts. The base holds no partition for the middle day, but the view holds no row of it:
     * the rebuild must follow the base, a second restart must keep it, and a later commit must
     * still reach the view.
     */
    private void assertRejectedDayLossRebuildFollowsTheBase(String viewPartitionBy) throws Exception {
        final TimelineOpenFault fault = new TimelineOpenFault();
        assertMemoryLeak(fault, () -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            createBaseView(viewPartitionBy + " START FROM BEGINNING", true);
            refreshIntoFilteredView("""
                    INSERT INTO base (ts, sym, i) VALUES
                        ('2026-01-01T00:01:00.000000Z', 'a', 297),
                        ('2026-01-02T00:05:00.000000Z', 'a', -5),
                        ('2026-01-03T00:05:00.000000Z', 'a', 500),
                        ('2026-01-03T00:09:00.000000Z', 'a', 900)""");
            Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
            assertFilteredViewRows("""
                    ts\tsym\ti\tv
                    2026-01-01T00:01:00.000000Z\ta\t297\t297.0
                    2026-01-03T00:05:00.000000Z\ta\t500\t500.0
                    2026-01-03T00:09:00.000000Z\ta\t900\t1400.0
                    """);
            applyUnconsumedBacklog(
                    "ALTER TABLE base DROP PARTITION LIST '2026-01-02'",
                    "INSERT INTO base (ts, sym, i) VALUES ('2026-01-03T00:05:00.000000Z', 'a', -108)",
                    "ALTER TABLE base DEDUP DISABLE"
            );
            fault.disarm();
            shutdown();

            final LiveViewRebuildRestatementGuard guard = restart();

            final LiveViewInstance instance = instance("lv");
            Assert.assertFalse(
                    "the rebuild must follow the base, not stop the view: " + instance.getCheckpointRecoveryReason(),
                    instance.isCheckpointRecoveryBlocked()
            );
            assertRebuiltFromAppliedBase("lv");
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_BACKLOG_MAY_REMOVE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_NONE, guard.getVerdict());
            final String replacedRows = """
                    ts\tsym\ti\tv
                    2026-01-01T00:01:00.000000Z\ta\t297\t297.0
                    2026-01-03T00:09:00.000000Z\ta\t900\t900.0
                    """;
            assertFilteredViewRows(replacedRows);
            assertLiveViewsReportsNoRecovery(instance);

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertFilteredViewRows(replacedRows);

            execute("INSERT INTO base (ts, sym, i) VALUES ('2026-01-03T00:10:00.000000Z', 'a', 1000)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertFilteredViewRows(replacedRows + "2026-01-03T00:10:00.000000Z\ta\t1000\t1900.0\n");
            assertLiveViewsReportsNoRecovery(instance("lv"));
        });
    }

    /**
     * Asserts that a whole-view rebuild the guard refused behind a restore that failed on an error
     * naming no cause had the recovery retry the restore rather than stop the view: the view runs,
     * the guard's last verdict is the refusal, the restart rebuilt {@code restartRebuildAttempts}
     * times, one restore from the timeline settled the window-state debt, and the turn after it
     * ended the retry streak the one faulting turn started.
     */
    private void assertRefusedRebuildRetried(
            LiveViewInstance instance,
            LiveViewRebuildRestatementGuard guard,
            String cause,
            int restartRebuildAttempts
    ) throws Exception {
        Assert.assertFalse("a retried refusal must not stop the view", instance.isCheckpointRecoveryBlocked());
        Assert.assertFalse(instance.isInvalid());
        Assert.assertEquals(
                "the guard must have refused the rebuild behind the failed restore",
                LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR,
                guard.getVerdict()
        );
        Assert.assertEquals(restartRebuildAttempts, instance.getCheckpointRebuildAttempts());
        Assert.assertEquals(0, instance.getCheckpointTimelineResets());
        Assert.assertEquals("the retry must have restored from the timeline", 1, instance.getCheckpointRuntimeRestores());
        Assert.assertEquals("one turn must have faulted", 1, instance.getRefreshFaultCount());
        Assert.assertFalse("the retry must have settled the window-state debt", instance.isWindowStateDirty());
        Assert.assertEquals("the turn after the retry must have ended the retry streak", 0, instance.getFlushRetryCount());
        capture.drain();
        capture.assertLogged(REFUSED_RESTORE_RETRY_LINE + cause + ", evidence=the view holds rows from ");
        capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=");
        capture.assertNotLogged("live view rebuild from the applied base refused");
        capture.assertNotLogged("live view recomputed window state from applied base");
        assertLiveViewsReportsNoRecovery(instance);
    }

    /**
     * Asserts that a restore that failed on an error a retry gets past was retried rather than
     * sent to the whole-view rebuild: the view runs, nothing rebuilt or consulted the guard, one
     * restore from the timeline settled the window-state debt, and the turn after it ended the
     * retry streak the one faulting turn started.
     */
    private void assertTransientRestoreFaultRetried(LiveViewInstance instance, LiveViewRebuildRestatementGuard guard) throws Exception {
        Assert.assertFalse("a restore fault a retry gets past must not stop the view", instance.isCheckpointRecoveryBlocked());
        Assert.assertFalse(instance.isInvalid());
        Assert.assertEquals(
                "no whole-view rebuild may have been asked for",
                LiveViewRebuildRestatementGuard.ABSTAIN_NOT_EVALUATED,
                guard.getAbstention()
        );
        Assert.assertEquals(0, instance.getCheckpointRebuildAttempts());
        Assert.assertEquals(0, instance.getCheckpointTimelineResets());
        Assert.assertEquals("the retry must have restored from the timeline", 1, instance.getCheckpointRuntimeRestores());
        Assert.assertEquals("one turn must have faulted", 1, instance.getRefreshFaultCount());
        Assert.assertFalse("the retry must have settled the window-state debt", instance.isWindowStateDirty());
        Assert.assertEquals("the turn after the retry must have ended the retry streak", 0, instance.getFlushRetryCount());
        capture.drain();
        capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=");
        capture.assertNotLogged("live view rebuild from the applied base refused");
        capture.assertNotLogged("live view restart rebuilding from applied base");
        capture.assertNotLogged("live view recomputed window state from applied base");
        assertLiveViewsReportsNoRecovery(instance);
    }

    private void assertLostRowsRebuilds(long expected) throws Exception {
        assertQuery("SELECT o3_lost_rows_rebuild_count FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("o3_lost_rows_rebuild_count\n" + expected + "\n");
    }

    private void assertUnlocalizedViewMatchesItsSelectOverTheBase() throws Exception {
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(SELECT created_at, account_id, "
                        + "sum(amount) OVER (PARTITION BY account_id ORDER BY created_at ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS cumulative_sum, "
                        + "count(account_id) OVER (PARTITION BY account_id ORDER BY created_at ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS cumulative_count "
                        + "FROM tx) ORDER BY created_at, account_id",
                "(" + VIEW_ROWS_QUERY + ") ORDER BY created_at, account_id",
                LOG,
                true
        );
    }

    // Commits a row late against the unlocalized view's newest one and refreshes the view, whose repair
    // rebuilds it from its boundary: the view has no root below the row.
    private void repairUnlocalizedView(String lateRow) throws Exception {
        execute(lateRow);
        drainWalQueue();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
        }
        capture.drain();
        capture.assertLogged("live view O3 head-miss replay completed [view=lv");
        capture.assertLogged("localized=false");
    }

    private void assertViewRows(String expected) throws Exception {
        assertQuery(VIEW_ROWS_QUERY)
                .noLeakCheck()
                .timestamp("created_at")
                .expectSize()
                .returns(expected);
    }

    /**
     * A view over {@code base} with a bounded RANGE sum, filtering {@code i > 0} when
     * {@code isFiltered}.
     */
    private void createBaseView(boolean isFiltered) throws Exception {
        createBaseView("START FROM BEGINNING", isFiltered);
    }

    /**
     * The same, created with {@code viewOptions} - the clauses between FLUSH EVERY and AS.
     */
    private void createBaseView(String viewOptions, boolean isFiltered) throws Exception {
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms " + viewOptions + " AS\n" + """
                SELECT ts, sym, i,
                       sum(i) OVER (
                           PARTITION BY sym ORDER BY ts
                           RANGE BETWEEN '9' MINUTE PRECEDING AND CURRENT ROW
                       ) AS v
                FROM base""" + (isFiltered ? " WHERE i > 0" : ""));
    }

    /**
     * A view over {@code base} whose filter the cases' replacement row fails, with a bounded
     * RANGE sum the replacement changes for the rows after it.
     */
    private void createFilteredView() throws Exception {
        createBaseView(true);
    }

    /**
     * The same accumulators as {@link #createView()} over a ROWS frame wider than any account's
     * history in these cases, beside a lag that ignores nulls. That lag reaches back an unbounded
     * number of rows, so no dependency bounds the window: an out-of-order repair either resumes
     * from a sealed boundary below the change or replays the whole base from the view boundary.
     */
    private void createUnlocalizedView() throws Exception {
        execute("""
                CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS
                SELECT created_at, account_id,
                       sum(amount) OVER (PARTITION BY account_id ORDER BY created_at ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS cumulative_sum,
                       count(account_id) OVER (PARTITION BY account_id ORDER BY created_at ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS cumulative_count,
                       lag(amount, 1) IGNORE NULLS OVER (PARTITION BY account_id ORDER BY created_at ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS previous_amount
                FROM tx""");
    }

    private void createView() throws Exception {
        createView("");
    }

    /**
     * The same, with {@code whereClause} between the FROM and the WINDOW clauses, or none when
     * it is empty.
     */
    private void createView(String whereClause) throws Exception {
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS "
                + "SELECT created_at, account_id, sum(amount) OVER w AS cumulative_sum, "
                + "count(account_id) OVER w AS cumulative_count "
                + "FROM tx" + (whereClause.isEmpty() ? "" : " " + whereClause)
                + " WINDOW w AS (PARTITION BY account_id ORDER BY created_at ANCHOR DAILY '00:00')");
    }

    /**
     * Drops one base partition the view has already derived rows from, and lets the view walk
     * past the DROP PARTITION the way it always has: it keeps those rows.
     */
    private void dropPartitionAndRefresh(String day) throws Exception {
        dropPartitionAndRefresh(day, ALL_ROWS);
    }

    private void dropPartitionAndRefresh(String day, String expectedViewRows) throws Exception {
        execute("ALTER TABLE tx DROP PARTITION LIST '" + day + "'");
        drainWalQueue();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
        }
        Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
        assertViewRows(expectedViewRows);
        assertNoRefreshFaults("lv");
    }

    /**
     * Commits a late day-three row whose anchor restore fails once on an error a retry gets past,
     * then an in-order row on top, and restarts. {@code refreshFaults} counts the anchor restore's
     * fault, plus one for a base metadata change the repair meets first, when the case made one.
     */
    private void failAnchorRestoreOnceAndRetry(LiveViewMidDrainFault fault, int refreshFaults) throws Exception {
        final LiveViewInstance instance = instance("lv");
        final long processedBefore = instance.getLastProcessedSeqTxn();
        final long resetsBefore = instance.getCheckpointTimelineResets();
        fault.armAnchorRestoreOpen(TRANSIENT_ERRNO);
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
        drainWalQueue();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
        }
        Assert.assertEquals("the anchor restore must have been failed once", 1, fault.getAnchorRestoreOpenFailures());
        Assert.assertFalse(fault.isAnchorRestoreOpenArmed());
        assertQuery("SELECT view_status, checkpoint_recovery_phase, last_processed_seqtxn FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tcheckpoint_recovery_phase\tlast_processed_seqtxn\n"
                        + "active\t\t" + (processedBefore + 1) + "\n");
        capture.drain();
        capture.assertLogged("resumeFromAnchor=true");
        capture.assertLogged(ANCHOR_RESTORE_RETRY_LINE);
        capture.assertLogged(TRANSIENT_RESTORE_ERROR);
        capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=" + MID_DRAIN_CAUSE);
        capture.assertNotLogged("live view cannot restore its runtime from the checkpoint timeline");
        capture.assertNotLogged("live view rebuild from the applied base refused");
        capture.assertNotLogged("live view recomputed window state from applied base");
        Assert.assertFalse(instance.isInvalid());
        Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
        Assert.assertEquals("a fault a retry gets past must not retire the timeline", resetsBefore, instance.getCheckpointTimelineResets());
        Assert.assertEquals("no whole-view rebuild may have been asked for", 0, instance.getCheckpointRebuildAttempts());
        Assert.assertEquals(refreshFaults, instance.getRefreshFaultCount());
        Assert.assertTrue("the retry must resume from the anchor", instance.getO3ResumeReplayRows() > 0);
        Assert.assertFalse("the retry must have settled the window-state debt", instance.isWindowStateDirty());
        Assert.assertEquals("the turn that repaired the late row must have ended the retry streak", 0, instance.getFlushRetryCount());
        assertLiveViewsReportsNoRecovery(instance);
        assertViewRows(CORRECTED_DAY_THREE_ROWS);

        // The runtime the retry left carries acct-1's day three on from the late row.
        final String correctedRowsAhead = CORRECTED_DAY_THREE_ROWS + "2026-01-03T10:00:00.000000Z\tacct-1\t144.0\t3\n";
        execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
        drainWalQueue();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
        }
        Assert.assertEquals(processedBefore + 2, instance.getLastProcessedSeqTxn());
        Assert.assertEquals("the in-order commit must not fault", refreshFaults, instance.getRefreshFaultCount());
        assertViewRows(correctedRowsAhead);

        shutdown();
        restart();
        assertRestoredFromTimeline("lv");
        assertLiveViewsReportsNoRecovery(instance("lv"));
        assertNoRefreshFaults("lv");
        assertViewRows(correctedRowsAhead);
    }

    /**
     * Commits {@link #ROWS_AHEAD} {@code first} to {@code first + 2}, which the base table does not
     * apply yet, and has the view fail mid-drain over them. A view over a base without dedup keys
     * drains the raw WAL, so it runs ahead of the base's own apply: the first commit gets a refresh
     * task of its own and lands in the view's un-flushed lead, the next two coalesce behind it, and
     * the fault fails that pass's read of the third commit after the second has been fed. The
     * recovery that follows owes the view its accumulators while the base has applied none of the
     * three.
     * <p>
     * The clock stays on the view's last flush, so the lead is not flushed; the caller drives
     * everything after the fault.
     */
    private void failMidDrainAheadOfTheBaseApply(LiveViewRefreshJob job, LiveViewMidDrainFault fault, int first) throws Exception {
        setCurrentMicros(instance("lv").getLastFlushTimeUs());
        for (int i = first; i < first + 3; i++) {
            execute("INSERT INTO tx VALUES " + ROWS_AHEAD[i]);
        }
        fault.arm(2);
        drainJob(job);
        Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
    }

    /**
     * Seeds the six rows, has the base lose its oldest day, and commits {@code values} in one
     * commit: a late day-three row, which the view repairs by resuming from the day's first root
     * and splicing the roots its replay re-versions, and any in-order rows that ride along.
     * {@code fault} refuses the clear that resolves the repair's marker, so the marker stays on
     * disk under the generation the repair started from while the repair publishes
     * {@code generationsPublished} generations above it: the splice, then the head seal's root
     * when the frontier ran past the splice's newest root. Then the process stops, the fault
     * goes, and the view restarts.
     *
     * @return what the restart's whole-view rebuild guard found, if a rebuild ran
     */
    private LiveViewRebuildRestatementGuard failMarkerClearAfterASpliceAndRestart(
            LiveViewMarkerClearFault fault,
            String values,
            int generationsPublished,
            String correctedRows
    ) throws Exception {
        seedSixRows("");
        dropPartitionAndRefresh("2026-01-01");
        final LiveViewInstance instance = instance("lv");
        final long generationBefore = newestGeneration(instance);
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + values);
        drainWalQueue();
        fault.arm();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
        }
        fault.disarm();

        capture.drain();
        capture.assertLogged("resumeFromAnchor=true");
        capture.assertLogged("live view checkpoint timeline repair published [view=lv");
        Assert.assertEquals("the repair must clear its marker once", 1, fault.getRefusedClears());
        Assert.assertTrue("the repair must splice", instance.getCheckpointRepairRootsVersioned() > 0);
        Assert.assertEquals(generationBefore + generationsPublished, newestGeneration(instance));
        try (Path dir = checkpointsDir(instance)) {
            Assert.assertTrue(
                    "the refused clear must leave the marker",
                    LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
            );
            Assert.assertEquals(generationBefore, LiveViewCheckpointRepairMarker.readBaseGeneration(engine.getConfiguration(), dir));
        }
        assertLiveViewsReportsNoRecovery(instance);
        assertNoRefreshFaults("lv");
        assertViewRows(correctedRows);

        shutdown();
        return restart();
    }

    /**
     * Commits {@link #ROWS_AHEAD}'s first row, which the base table does not apply, and has the view
     * drain it from raw WAL and flush it, with the clock past {@code FLUSH EVERY}. The view's table
     * then holds output of a commit the base has not applied, which is what puts the view's own
     * coordinate past the base's applied head.
     */
    private void flushAheadOfTheBaseApply(LiveViewRefreshJob job) throws Exception {
        final LiveViewInstance instance = instance("lv");
        final long baseApplied = instance.getLastProcessedSeqTxn();
        setCurrentMicros(instance.getLastFlushTimeUs() + CLOCK_ADVANCE_MICROS);
        execute("INSERT INTO tx VALUES " + ROWS_AHEAD[0]);
        drainJob(job);
        Assert.assertEquals(
                "the view must have flushed a commit the base has not applied",
                baseApplied + 1,
                instance.getLastProcessedSeqTxn()
        );
        Assert.assertEquals(baseApplied, engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("tx")).getWriterTxn());
    }

    /**
     * Re-publishes the base's head commit and drives the refresh, which is what a later commit
     * notification looks like to the view: it drains from its lead up to the lost segment and fails
     * there. The fallback scan would not retry the drain, because it drives a view only as far as
     * the base has applied, and here the base's apply is at or behind the lead. The notification
     * lands at the retry deadline the previous failed drain armed, which is the first moment a
     * worker would drive the view again.
     */
    private void failDrainOnTheLostSegment(LiveViewRefreshJob job, long baseHead) {
        final long retryUs = nextRefreshRetryMicros();
        if (retryUs != Numbers.LONG_NULL) {
            setCurrentMicros(retryUs);
        }
        engine.getLiveViewStateStore().notifyBaseTableCommit(engine.verifyTableName("tx"), baseHead);
        drainJob(job);
    }

    /**
     * Seeds the unlocalized view, drops the base's middle day, and commits a row late against the
     * last day's newest one, whose repair rebuilds the view from its boundary, with {@code fault}
     * failing the open of a column file of the view's table that the repair's check for rows the
     * base lost makes: with an error a retry gets past, or, when {@code isError}, with an error that
     * is not a read fault. Returns the view's last processed seqTxn ahead of the late row.
     */
    private long failLostRowCheckOverALostMiddleDay(LostRowCheckOpenFault fault, boolean isError) throws Exception {
        seedUnlocalizedView();
        dropPartitionAndRefresh("2026-01-02", UNLOCALIZED_ROWS);
        final LiveViewInstance instance = instance("lv");
        final long processedBefore = instance.getLastProcessedSeqTxn();
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
        drainWalQueue();
        // No pooled reader of the view's table holds a partition open, so the check opens the
        // column files of the partitions it walks.
        engine.releaseAllReaders();
        fault.arm(instance.getLiveViewToken(), isError);
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
        }
        Assert.assertTrue("the lost-row check must have met the open fault", fault.hasFired());
        Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
        capture.drain();
        capture.assertLogged("live view O3 head-miss replay completed [view=lv");
        capture.assertLogged("localized=false");
        return processedBefore;
    }

    private void failLocalizedNoPrefixReplacementCommitOverALostMiddleDay(
            ReplacementCommitFault fault
    ) throws Exception {
        seedSixRows("");
        dropPartitionAndRefresh("2026-01-02");
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        final LiveViewInstance instance = instance("lv");
        final TableToken lvToken = instance.getLiveViewToken();
        final long processedBefore = instance.getLastProcessedSeqTxn();
        final long generationBefore = newestGeneration(instance);
        final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(lvToken);
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-01T08:55:00.000000Z', 'acct-1', 64.0)");
        drainWalQueue();
        final String expectedRowsAfterRepair = """
                created_at\taccount_id\tcumulative_sum\tcumulative_count
                2026-01-01T08:55:00.000000Z\tacct-1\t64.0\t1
                2026-01-01T09:00:00.000000Z\tacct-1\t65.0\t2
                2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
                2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
                """;
        final boolean[] isMarkerOnDiskAtFault = {false};
        final long[] generationAtFault = {Numbers.LONG_NULL};
        final long[] lvSeqTxnAtFault = {Numbers.LONG_NULL};
        try (
                Path crashImage = new Path().of(engine.getConfiguration().getDbRoot()).concat(CRASH_IMAGE_DIR_NAME).slash();
                Path checkpoints = checkpointsDir(instance).slash()
        ) {
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            fault.arm(() -> {
                isMarkerOnDiskAtFault[0] = LiveViewCheckpointRepairMarker.exists(ff, checkpoints);
                generationAtFault[0] = newestGeneration(instance);
                lvSeqTxnAtFault[0] = engine.getTableSequencerAPI().lastTxn(lvToken);
                TestUtils.copyDirectory(checkpoints, crashImage, engine.getConfiguration().getMkDirMode());
            });
            CairoEngine.setRoleSwitchMintObserver(fault::onMint);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES && !fault.hasFired(); pass++) {
                    setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                    drainWalQueue();
                    job.processNotificationsForTest();
                }
            } finally {
                CairoEngine.setRoleSwitchMintObserver(null);
            }
            Assert.assertTrue("the localized no-prefix repair must reach its marker-guarded commit", fault.hasFired());
            Assert.assertTrue("the marker must be durable ahead of the commit", isMarkerOnDiskAtFault[0]);
            Assert.assertEquals("nothing may publish or retire ahead of the commit", generationBefore, generationAtFault[0]);
            Assert.assertEquals("the fault must land ahead of the commit", lvSeqTxnBefore, lvSeqTxnAtFault[0]);
            capture.drain();
            Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
            Assert.assertEquals(lvSeqTxnBefore, engine.getTableSequencerAPI().lastTxn(lvToken));
            assertViewRows(ALL_ROWS);
            shutdown();
            Assert.assertTrue(ff.rmdir(checkpoints));
            TestUtils.copyDirectory(crashImage, checkpoints, engine.getConfiguration().getMkDirMode());
            Assert.assertTrue(ff.rmdir(crashImage));
        }

        restart();
        final LiveViewInstance restored = instance("lv");
        Assert.assertEquals(LiveViewCheckpointRecoveryPhase.ROUTE_TIMELINE_RESTORE, restored.getCheckpointRestoreRoute());
        Assert.assertEquals(0L, restored.getCheckpointRebuildAttempts());
        Assert.assertEquals(1L, restored.getCheckpointTimelineResets());
        Assert.assertEquals(generationBefore, restored.getCheckpointRestoreGeneration());
        Assert.assertNotEquals(Numbers.LONG_NULL, restored.getCheckpointRestoreCheckpointId());
        Assert.assertFalse("the view must keep refreshing", restored.isCheckpointRecoveryBlocked());
        Assert.assertEquals("the correction must be consumed", processedBefore + 1, restored.getLastProcessedSeqTxn());
        assertViewRows(expectedRowsAfterRepair);
        assertNoRefreshFaults("lv");
        try (Path dir = checkpointsDir(restored)) {
            Assert.assertFalse(
                    "no repair marker may remain after recovery",
                    LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
            );
        }
    }

    private void failUnlocalizedReplacementCommitOverALostMiddleDay(
            ReplacementCommitFault fault,
            boolean isCrash
    ) throws Exception {
        seedUnlocalizedView();
        dropPartitionAndRefresh("2026-01-02", UNLOCALIZED_ROWS);
        final LiveViewInstance instance = instance("lv");
        final TableToken lvToken = instance.getLiveViewToken();
        final long processedBefore = instance.getLastProcessedSeqTxn();
        final long generationBefore = newestGeneration(instance);
        final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(lvToken);
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
        drainWalQueue();
        final boolean[] isMarkerOnDiskAtFault = {false};
        final long[] generationAtFault = {Numbers.LONG_NULL};
        final long[] lvSeqTxnAtFault = {Numbers.LONG_NULL};
        try (
                Path crashImage = new Path().of(engine.getConfiguration().getDbRoot()).concat(CRASH_IMAGE_DIR_NAME).slash();
                Path checkpoints = checkpointsDir(instance).slash()
        ) {
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            fault.arm(() -> {
                isMarkerOnDiskAtFault[0] = LiveViewCheckpointRepairMarker.exists(ff, checkpoints);
                generationAtFault[0] = newestGeneration(instance);
                lvSeqTxnAtFault[0] = engine.getTableSequencerAPI().lastTxn(lvToken);
                if (isCrash) {
                    TestUtils.copyDirectory(checkpoints, crashImage, engine.getConfiguration().getMkDirMode());
                }
            });
            CairoEngine.setRoleSwitchMintObserver(fault::onMint);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                if (isCrash) {
                    for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES && !fault.hasFired(); pass++) {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        job.processNotificationsForTest();
                    }
                } else {
                    driveRefreshToQuiescence(job);
                }
            } finally {
                CairoEngine.setRoleSwitchMintObserver(null);
            }
            Assert.assertTrue("the unlocalized repair must reach its marker-guarded commit", fault.hasFired());
            Assert.assertTrue("the marker must be durable ahead of the commit", isMarkerOnDiskAtFault[0]);
            Assert.assertEquals("nothing may publish or retire ahead of the commit", generationBefore, generationAtFault[0]);
            Assert.assertEquals("the fault must land ahead of the commit", lvSeqTxnBefore, lvSeqTxnAtFault[0]);
            capture.drain();
            if (isCrash) {
                Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(lvSeqTxnBefore, engine.getTableSequencerAPI().lastTxn(lvToken));
                assertViewRows(UNLOCALIZED_ROWS);
                shutdown();
                Assert.assertTrue(ff.rmdir(checkpoints));
                TestUtils.copyDirectory(crashImage, checkpoints, engine.getConfiguration().getMkDirMode());
                Assert.assertTrue(ff.rmdir(crashImage));
            } else {
                Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
                capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=" + MID_DRAIN_CAUSE);
                capture.assertNotLogged("live view rebuild from the applied base refused");
                capture.assertLogged("live view O3 head-miss replay completed [view=lv");
                capture.assertLogged("localized=false");
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("the commit fault is the one fault", 1, instance.getRefreshFaultCount());
                Assert.assertEquals("the retry must consume the correction", processedBefore + 1, instance.getLastProcessedSeqTxn());
                Assert.assertFalse("the completed repair owes no marker", LiveViewCheckpointRepairMarker.exists(ff, checkpoints));
                assertUnlocalizedViewMatchesItsSelectOverTheBase();
                assertLostRowsRebuilds(1);
                shutdown();
            }
        }

        restart();
        final LiveViewInstance restored = instance("lv");
        if (isCrash) {
            // Restart restored from the pre-crash timeline (clearing the stale marker), then the
            // pending unlocalized repair ran and legitimately retired that timeline once.
            Assert.assertEquals(LiveViewCheckpointRecoveryPhase.ROUTE_TIMELINE_RESTORE, restored.getCheckpointRestoreRoute());
            Assert.assertEquals(0L, restored.getCheckpointRebuildAttempts());
            Assert.assertEquals(1L, restored.getCheckpointTimelineResets());
            Assert.assertEquals(generationBefore, restored.getCheckpointRestoreGeneration());
            Assert.assertNotEquals(Numbers.LONG_NULL, restored.getCheckpointRestoreCheckpointId());
        } else {
            assertRestoredFromTimeline("lv");
        }
        Assert.assertFalse("the view must keep refreshing", restored.isCheckpointRecoveryBlocked());
        Assert.assertEquals("the correction must be consumed", processedBefore + 1, restored.getLastProcessedSeqTxn());
        assertUnlocalizedViewMatchesItsSelectOverTheBase();
        if (isCrash) {
            assertLostRowsRebuilds(1);
        }
        assertNoRefreshFaults("lv");
        try (Path dir = checkpointsDir(restored)) {
            Assert.assertFalse(
                    "no repair marker may remain after recovery",
                    LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
            );
        }

        if (isCrash) {
            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            assertNoRefreshFaults("lv");
        }
    }

    private void crashBetweenUnlocalizedReplacementCommitAndRetire(
            RetireAfterCommitWitness witness,
            boolean isTxnLogTailLost
    ) throws Exception {
        seedUnlocalizedView();
        final LiveViewInstance instance = instance("lv");
        final TableToken lvToken = instance.getLiveViewToken();
        final long processedBefore = instance.getLastProcessedSeqTxn();
        final long generationBefore = newestGeneration(instance);
        final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(lvToken);
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
        drainWalQueue();
        final boolean[] isMarkerOnDiskAtCrash = {false};
        final long[] generationAtCrash = {Numbers.LONG_NULL};
        final long[] lvSeqTxnAtCrash = {Numbers.LONG_NULL};
        try (
                Path crashImage = new Path().of(engine.getConfiguration().getDbRoot()).concat(CRASH_IMAGE_DIR_NAME).slash();
                Path checkpoints = checkpointsDir(instance).slash()
        ) {
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            witness.arm(() -> {
                isMarkerOnDiskAtCrash[0] = LiveViewCheckpointRepairMarker.exists(ff, checkpoints);
                generationAtCrash[0] = newestGeneration(instance);
                lvSeqTxnAtCrash[0] = engine.getTableSequencerAPI().lastTxn(lvToken);
                TestUtils.copyDirectory(checkpoints, crashImage, engine.getConfiguration().getMkDirMode());
            });
            CairoEngine.setRoleSwitchMintObserver(witness::onMint);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            } finally {
                CairoEngine.setRoleSwitchMintObserver(null);
            }
            Assert.assertTrue("the post-commit retire must have run", witness.hasFired());
            capture.drain();
            capture.assertLogged("live view O3 head-miss replay completed [view=lv");
            capture.assertLogged("localized=false");
            assertUnlocalizedViewMatchesItsSelectOverTheBase();
            assertNoRefreshFaults("lv");

            shutdown();
            Assert.assertTrue(ff.rmdir(checkpoints));
            TestUtils.copyDirectory(crashImage, checkpoints, engine.getConfiguration().getMkDirMode());
            Assert.assertTrue(ff.rmdir(crashImage));
        }
        if (isTxnLogTailLost) {
            Assert.assertEquals(
                    "the table must hold the replacement the txnlog loses",
                    lvSeqTxnBefore + 1,
                    loseLiveViewTxnLogTail(lvToken, lvSeqTxnBefore)
            );
        }
        Assert.assertTrue("the crash must land after the marker is durable", isMarkerOnDiskAtCrash[0]);
        Assert.assertEquals("the timeline must still stand at the marker's generation", generationBefore, generationAtCrash[0]);
        Assert.assertEquals("the replacement must have committed ahead of the retire", lvSeqTxnBefore + 1, lvSeqTxnAtCrash[0]);

        restart();
        capture.drain();
        capture.assertLogged("live view restart rebuilding from applied base [view=lv, cause=prefix preservation repair marker present");
        assertRebuiltFromAppliedBase("lv");
        final LiveViewInstance rebuilt = instance("lv");
        Assert.assertFalse(rebuilt.isCheckpointRecoveryBlocked());
        Assert.assertEquals(processedBefore + 1, rebuilt.getLastProcessedSeqTxn());
        assertUnlocalizedViewMatchesItsSelectOverTheBase();
        assertNoRefreshFaults("lv");
        try (Path dir = checkpointsDir(rebuilt)) {
            Assert.assertFalse(
                    "the rebuild retires the timeline and the marker with it",
                    LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
            );
        }
    }

    private void failPureDeleteUnlocalizedReplacementCommitOverALostDay(
            ReplacementCommitFault fault,
            boolean isCrash
    ) throws Exception {
        execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL, amount DOUBLE) "
                + "TIMESTAMP(created_at) PARTITION BY DAY WAL DEDUP UPSERT KEYS(created_at, account_id)");
        execute("""
                CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS
                SELECT created_at, account_id,
                       sum(amount) OVER (PARTITION BY account_id ORDER BY created_at ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS cumulative_sum,
                       count(account_id) OVER (PARTITION BY account_id ORDER BY created_at ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS cumulative_count,
                       lag(amount, 1) IGNORE NULLS OVER (PARTITION BY account_id ORDER BY created_at ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS previous_amount
                FROM tx
                WHERE amount > 0""");
        final String twoDayRows = """
                created_at\taccount_id\tcumulative_sum\tcumulative_count
                2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                2026-01-02T09:00:00.000000Z\tacct-1\t3.0\t2
                """;
        final String frozenDayOneRows = """
                created_at\taccount_id\tcumulative_sum\tcumulative_count
                2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                """;
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveSeedToCompletion(job, "lv");
            execute("""
                    INSERT INTO tx (created_at, account_id, amount) VALUES
                        ('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0),
                        ('2026-01-02T09:00:00.000000Z', 'acct-1', 2.0)""");
            drainWalQueue();
            driveRefreshToQuiescence(job);
        }
        assertViewRows(twoDayRows);
        Assert.assertEquals("one boundary for the one commit", 1, countSealedBoundaries("lv"));
        dropPartitionAndRefresh("2026-01-01", twoDayRows);

        final LiveViewInstance instance = instance("lv");
        final TableToken lvToken = instance.getLiveViewToken();
        final long processedBefore = instance.getLastProcessedSeqTxn();
        final long generationBefore = newestGeneration(instance);
        final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(lvToken);
        // Replace day two's only row with one the filter rejects: the base now holds zero
        // qualifying rows and the DATA trigger at day two authorises a pure-delete REPLACE_RANGE
        // over [2026-01-02T09:00, +inf), leaving frozen day one standing.
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:00:00.000000Z', 'acct-1', -1.0)");
        drainWalQueue();

        final boolean[] isMarkerOnDiskAtFault = {false};
        final long[] generationAtFault = {Numbers.LONG_NULL};
        final long[] lvSeqTxnAtFault = {Numbers.LONG_NULL};
        try (
                Path crashImage = new Path().of(engine.getConfiguration().getDbRoot()).concat(CRASH_IMAGE_DIR_NAME).slash();
                Path checkpoints = checkpointsDir(instance).slash()
        ) {
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            fault.arm(() -> {
                isMarkerOnDiskAtFault[0] = LiveViewCheckpointRepairMarker.exists(ff, checkpoints);
                generationAtFault[0] = newestGeneration(instance);
                lvSeqTxnAtFault[0] = engine.getTableSequencerAPI().lastTxn(lvToken);
                if (isCrash) {
                    TestUtils.copyDirectory(checkpoints, crashImage, engine.getConfiguration().getMkDirMode());
                }
            });
            CairoEngine.setRoleSwitchMintObserver(fault::onMint);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                if (isCrash) {
                    for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES && !fault.hasFired(); pass++) {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        job.processNotificationsForTest();
                    }
                } else {
                    driveRefreshToQuiescence(job);
                }
            } finally {
                CairoEngine.setRoleSwitchMintObserver(null);
            }
            Assert.assertTrue("the pure-delete repair must reach its marker-guarded commit", fault.hasFired());
            Assert.assertTrue("the marker must be durable ahead of the commit", isMarkerOnDiskAtFault[0]);
            Assert.assertEquals("nothing may publish or retire ahead of the commit", generationBefore, generationAtFault[0]);
            Assert.assertEquals("the fault must land ahead of the commit", lvSeqTxnBefore, lvSeqTxnAtFault[0]);
            capture.drain();
            if (isCrash) {
                Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(lvSeqTxnBefore, engine.getTableSequencerAPI().lastTxn(lvToken));
                assertViewRows(twoDayRows);
                shutdown();
                Assert.assertTrue(ff.rmdir(checkpoints));
                TestUtils.copyDirectory(crashImage, checkpoints, engine.getConfiguration().getMkDirMode());
                Assert.assertTrue(ff.rmdir(crashImage));
            } else {
                Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
                capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=" + MID_DRAIN_CAUSE);
                capture.assertNotLogged("live view rebuild from the applied base refused");
                capture.assertLogged("live view O3 head-miss replay cleared emptied range [view=lv");
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("the commit fault is the one fault", 1, instance.getRefreshFaultCount());
                Assert.assertEquals("the retry must consume the correction", processedBefore + 1, instance.getLastProcessedSeqTxn());
                Assert.assertFalse("the completed pure-delete owes no marker", LiveViewCheckpointRepairMarker.exists(ff, checkpoints));
                try (Path timeline = new Path()) {
                    LiveViewCheckpointLayout.timelinePath(timeline, checkpoints);
                    Assert.assertFalse("the pure-delete must retire the timeline after committing", ff.exists(timeline.$()));
                }
                assertViewRows(frozenDayOneRows);
                return;
            }
        }

        restart();
        capture.drain();
        final LiveViewInstance restored = instance("lv");
        // Restart restored from the pre-crash timeline (clearing the stale marker), then the
        // pending pure-delete repair ran and legitimately retired that timeline once.
        Assert.assertEquals(LiveViewCheckpointRecoveryPhase.ROUTE_TIMELINE_RESTORE, restored.getCheckpointRestoreRoute());
        Assert.assertEquals(0L, restored.getCheckpointRebuildAttempts());
        Assert.assertEquals(1L, restored.getCheckpointTimelineResets());
        Assert.assertEquals(generationBefore, restored.getCheckpointRestoreGeneration());
        Assert.assertNotEquals(Numbers.LONG_NULL, restored.getCheckpointRestoreCheckpointId());
        capture.assertLogged("live view O3 head-miss replay cleared emptied range [view=lv");
        Assert.assertFalse("the view must keep refreshing", restored.isCheckpointRecoveryBlocked());
        Assert.assertEquals("the correction must be consumed", processedBefore + 1, restored.getLastProcessedSeqTxn());
        assertViewRows(frozenDayOneRows);
        assertNoRefreshFaults("lv");
        try (Path dir = checkpointsDir(restored); Path timeline = new Path()) {
            LiveViewCheckpointLayout.timelinePath(timeline, dir);
            Assert.assertFalse("the completed pure-delete owes no marker", LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir));
            Assert.assertFalse("the pure-delete must retire the timeline after committing", engine.getConfiguration().getFilesFacade().exists(timeline.$()));
        }
    }

    /**
     * Commits {@code correction}, whose repair replays through the primary runtime, and has
     * {@code fault} fail that replay's read of day three: past the wipe that leaves the runtime
     * dirty, and past every row the replay reads below day three, ahead of the replacement commit.
     * The view recovers in place and repairs the correction on its next turn. Then restarts.
     * <p>
     * Nothing durable moved before the fault: the replacement sat uncommitted in the view's WAL
     * writer, which rolled it back, and the correction stayed unconsumed. So the timeline the view
     * had before the correction still describes the output on disk, and the in-place recovery
     * must restore from it. A recovery that rebuilt from the applied base instead would meet the
     * day the base lost and stop the view.
     */
    private void failRepairReadAndRestoreInPlace(
            LiveViewBasePartitionReadFault fault,
            String correction,
            String correctedRows
    ) throws Exception {
        final LiveViewInstance instance = instance("lv");
        final long processedBefore = instance.getLastProcessedSeqTxn();
        execute(correction);
        drainWalQueue();
        // The base has applied the correction, and no pooled reader holds day three open, so the
        // repair's own scan is the first to read it.
        engine.releaseAllReaders();
        final boolean[] isMarkerOnDiskAtFault = {false};
        try (Path checkpoints = checkpointsDir(instance)) {
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            fault.arm(
                    engine.verifyTableName("tx"),
                    "2026-01-03",
                    () -> isMarkerOnDiskAtFault[0] = LiveViewCheckpointRepairMarker.exists(ff, checkpoints)
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
        }
        Assert.assertTrue("the replay must have met the read fault", fault.hasFired());
        Assert.assertFalse("a replay that has not reached its replacement commit owes no repair marker", isMarkerOnDiskAtFault[0]);
        Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
        capture.drain();
        capture.assertLogged("resumeFromAnchor=false");
        capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=mid-drain refresh failure");
        capture.assertNotLogged("live view rebuild from the applied base refused");
        Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
        Assert.assertEquals("the fault is the one fault", 1, instance.getRefreshFaultCount());
        Assert.assertEquals("the retry must consume the correction", processedBefore + 1, instance.getLastProcessedSeqTxn());
        assertViewRows(correctedRows);

        shutdown();
        restart();
        assertRestoredFromTimeline("lv");
        Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
        assertViewRows(correctedRows);
        assertNoRefreshFaults("lv");
    }

    /**
     * Commits a late day-three row, whose repair resumes from the checkpoint anchored at day
     * three's first row, and fails that replay where it stages its first re-versioned root: past
     * the anchor restore and the scan, ahead of the replacement commit. When {@code isCrash}, the
     * fault first copies the view's checkpoint directory, and the process stops right after the
     * turn the fault ended - that copy goes back before the restart, which is all a crash inside
     * the replay would have left there. Otherwise the view recovers in place and repairs the
     * correction on its next turn. Then restarts, twice.
     * <p>
     * Nothing durable moved before the fault: the replacement sat uncommitted in the view's WAL
     * writer, which rolled it back, no generation named the staged roots, and the correction
     * stayed unconsumed. So the timeline the view had before the correction still describes the
     * output on disk, and the in-place recovery and each restart must restore from it. A recovery
     * that rebuilt from the applied base instead would meet the day the base lost and stop the
     * view, in place and on every restart after it.
     */
    private void failResumeReplayAndRestart(StagedSegmentOpenFault fault, boolean isCrash) throws Exception {
        final LiveViewInstance instance = instance("lv");
        final long processedBefore = instance.getLastProcessedSeqTxn();
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
        drainWalQueue();
        final boolean[] isMarkerOnDiskAtFault = {false};
        try (
                Path crashImage = new Path().of(engine.getConfiguration().getDbRoot()).concat(CRASH_IMAGE_DIR_NAME).slash();
                Path checkpoints = checkpointsDir(instance).slash()
        ) {
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            fault.arm(() -> {
                isMarkerOnDiskAtFault[0] = LiveViewCheckpointRepairMarker.exists(ff, checkpoints);
                if (isCrash) {
                    TestUtils.copyDirectory(checkpoints, crashImage, engine.getConfiguration().getMkDirMode());
                }
            });
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                if (isCrash) {
                    for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES && !fault.hasFired(); pass++) {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        job.processNotificationsForTest();
                    }
                } else {
                    driveRefreshToQuiescence(job);
                }
            }
            Assert.assertTrue("the replay must have reached its first staged root", fault.hasFired());
            capture.drain();
            capture.assertLogged("resumeFromAnchor=true");
            if (isCrash) {
                // The turn the fault ended committed nothing, so the directory copied inside it is
                // the whole durable state a crash at that point leaves.
                Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
                assertViewRows(ALL_ROWS);
            } else {
                Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
                capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=mid-drain refresh failure");
                capture.assertNotLogged("live view rebuild from the applied base refused");
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("the fault is the one fault", 1, instance.getRefreshFaultCount());
                Assert.assertEquals("the retry must consume the correction", processedBefore + 1, instance.getLastProcessedSeqTxn());
                Assert.assertTrue("the retry must resume from the anchor", instance.getO3ResumeReplayRows() > 0);
                Assert.assertFalse("the completed repair owes no marker", LiveViewCheckpointRepairMarker.exists(ff, checkpoints));
                assertViewRows(CORRECTED_DAY_THREE_ROWS);
            }
            shutdown();
            if (isCrash) {
                Assert.assertTrue(ff.rmdir(checkpoints));
                TestUtils.copyDirectory(crashImage, checkpoints, engine.getConfiguration().getMkDirMode());
                Assert.assertTrue(ff.rmdir(crashImage));
            }
        }

        restart();
        assertRestoredFromTimeline("lv");
        final LiveViewInstance restored = instance("lv");
        Assert.assertFalse("the view must keep refreshing", restored.isCheckpointRecoveryBlocked());
        Assert.assertEquals("the correction must be consumed", processedBefore + 1, restored.getLastProcessedSeqTxn());
        assertViewRows(CORRECTED_DAY_THREE_ROWS);
        assertNoRefreshFaults("lv");

        shutdown();
        restart();
        assertRestoredFromTimeline("lv");
        Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
        assertViewRows(CORRECTED_DAY_THREE_ROWS);
        assertNoRefreshFaults("lv");

        // What made both recoveries sound: the replay faulted ahead of its replacement commit, so
        // no repair marker stood over the timeline yet.
        Assert.assertFalse(
                "a replay that has not reached its replacement commit owes no repair marker",
                isMarkerOnDiskAtFault[0]
        );
    }

    /**
     * Commits a late day-three row, whose repair resumes from the checkpoint anchored at day
     * three's first row, and fails its replacement commit after the splice's repair marker is
     * durable and before the view's sequencer takes the commit. When {@code isCrash}, the fault
     * first copies the view's checkpoint directory, and the process stops right after the turn
     * the fault ended - that copy goes back before the restart, which is all a crash between the
     * marker and the commit would have left there. Otherwise the view recovers in place and
     * repairs the correction on its next turn. Then restarts, twice.
     * <p>
     * The marker stands over a timeline nothing has moved under: the replacement never reached
     * the view's WAL, no generation named the staged roots, and the correction stayed unconsumed.
     * The marker records the view's committed seqTxn, and the view's sequencer still ends there,
     * so the in-place recovery and each restart must read the marker as stale and restore from
     * the timeline. A recovery that read it as live would rebuild from the applied base instead,
     * meet the day the base lost and stop the view, in place and on every restart after it.
     */
    private void failReplacementCommitAndRestart(ReplacementCommitFault fault, boolean isCrash) throws Exception {
        failReplacementCommitAndRestart(fault, isCrash, false);
    }

    /**
     * {@link #failReplacementCommitAndRestart(ReplacementCommitFault, boolean)}, with the crash
     * moved ahead of the marker's rename when {@code isCrashAheadOfMarkerRename}: the copy is
     * taken immediately before the rename that publishes the marker, so the restart finds only
     * {@code _repairing.tmp}, holding the complete record, and no final name. The rest of the
     * durable state is the same as at the fault, since the marker's rename is the last thing
     * that moves before the commit the fault stops. The record carries the generation and the
     * seqTxn the published marker would, and nothing has moved past either, so the restart must
     * decide on it exactly as on the published marker.
     */
    private void failReplacementCommitAndRestart(
            ReplacementCommitFault fault,
            boolean isCrash,
            boolean isCrashAheadOfMarkerRename
    ) throws Exception {
        final long processedBefore = failReplacementCommit(fault, isCrash, isCrashAheadOfMarkerRename);
        restart();
        assertRestoredFromTimeline("lv");
        final LiveViewInstance restored = instance("lv");
        Assert.assertFalse("the view must keep refreshing", restored.isCheckpointRecoveryBlocked());
        Assert.assertEquals("the correction must be consumed", processedBefore + 1, restored.getLastProcessedSeqTxn());
        assertViewRows(CORRECTED_DAY_THREE_ROWS);
        assertNoRefreshFaults("lv");
        try (Path dir = checkpointsDir(restored)) {
            Assert.assertFalse(
                    "a stale marker must be gone once the view restored past it",
                    LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
            );
        }

        shutdown();
        restart();
        assertRestoredFromTimeline("lv");
        Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
        assertViewRows(CORRECTED_DAY_THREE_ROWS);
        assertNoRefreshFaults("lv");
    }

    /**
     * The part of {@link #failReplacementCommitAndRestart(ReplacementCommitFault, boolean, boolean)}
     * ahead of the restart: the late day-three row, the replacement commit fault inside the
     * marker's window, and, after a crash, the crash image back in place of the view's checkpoint
     * directory. Leaves the process stopped.
     *
     * @return the seqTxn the view had processed ahead of the late row
     */
    private long failReplacementCommit(
            ReplacementCommitFault fault,
            boolean isCrash,
            boolean isCrashAheadOfMarkerRename
    ) throws Exception {
        final LiveViewInstance instance = instance("lv");
        final TableToken lvToken = instance.getLiveViewToken();
        final long processedBefore = instance.getLastProcessedSeqTxn();
        final long generationBefore = newestGeneration(instance);
        final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(lvToken);
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
        drainWalQueue();
        final boolean[] isMarkerOnDiskAtFault = {false};
        final long[] generationAtFault = {Numbers.LONG_NULL};
        final long[] lvSeqTxnAtFault = {Numbers.LONG_NULL};
        try (
                Path crashImage = new Path().of(engine.getConfiguration().getDbRoot()).concat(CRASH_IMAGE_DIR_NAME).slash();
                Path checkpoints = checkpointsDir(instance).slash()
        ) {
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            fault.arm(
                    () -> {
                        isMarkerOnDiskAtFault[0] = LiveViewCheckpointRepairMarker.exists(ff, checkpoints);
                        generationAtFault[0] = newestGeneration(instance);
                        lvSeqTxnAtFault[0] = engine.getTableSequencerAPI().lastTxn(lvToken);
                        if (isCrash && !isCrashAheadOfMarkerRename) {
                            TestUtils.copyDirectory(checkpoints, crashImage, engine.getConfiguration().getMkDirMode());
                        }
                    },
                    isCrash && isCrashAheadOfMarkerRename
                            ? () -> TestUtils.copyDirectory(checkpoints, crashImage, engine.getConfiguration().getMkDirMode())
                            : null
            );
            CairoEngine.setRoleSwitchMintObserver(fault::onMint);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                if (isCrash) {
                    for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES && !fault.hasFired(); pass++) {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        job.processNotificationsForTest();
                    }
                } else {
                    driveRefreshToQuiescence(job);
                }
            } finally {
                CairoEngine.setRoleSwitchMintObserver(null);
            }
            Assert.assertTrue("the repair must have reached its replacement commit", fault.hasFired());
            capture.drain();
            capture.assertLogged("resumeFromAnchor=true");
            if (isCrash) {
                // The turn the fault ended committed nothing, so the directory copied inside it is
                // the whole durable state a crash at that point leaves.
                Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(lvSeqTxnBefore, engine.getTableSequencerAPI().lastTxn(lvToken));
                assertViewRows(ALL_ROWS);
            } else {
                Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
                capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=mid-drain refresh failure");
                capture.assertNotLogged("live view rebuild from the applied base refused");
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("the fault is the one fault", 1, instance.getRefreshFaultCount());
                Assert.assertEquals("the retry must consume the correction", processedBefore + 1, instance.getLastProcessedSeqTxn());
                Assert.assertTrue("the retry must resume from the anchor", instance.getO3ResumeReplayRows() > 0);
                Assert.assertFalse("the completed repair owes no marker", LiveViewCheckpointRepairMarker.exists(ff, checkpoints));
                assertViewRows(CORRECTED_DAY_THREE_ROWS);
            }
            shutdown();
            if (isCrash) {
                Assert.assertTrue(ff.rmdir(checkpoints));
                TestUtils.copyDirectory(crashImage, checkpoints, engine.getConfiguration().getMkDirMode());
                Assert.assertTrue(ff.rmdir(crashImage));
            }
            if (isCrashAheadOfMarkerRename) {
                try (Path marker = new Path()) {
                    LiveViewCheckpointLayout.repairingMarkerPath(marker, checkpoints);
                    Assert.assertFalse("the crash must leave no published marker", ff.exists(marker.$()));
                    marker.put(LiveViewCheckpointLayout.TMP_SUFFIX);
                    Assert.assertTrue("the crash must leave the staged marker", ff.exists(marker.$()));
                }
            }
        }

        // The window the cases exercise: the marker was durable, and neither the timeline nor the
        // view's sequencer had moved past where the marker found them.
        Assert.assertTrue("the fault must land after the marker is durable", isMarkerOnDiskAtFault[0]);
        Assert.assertEquals("nothing may publish ahead of the commit", generationBefore, generationAtFault[0]);
        Assert.assertEquals("the fault must land ahead of the commit", lvSeqTxnBefore, lvSeqTxnAtFault[0]);
        return processedBefore;
    }

    /**
     * Commits a late row the resume-from-anchor splice repairs, over {@link #seedSixRows}, and
     * crashes between the repair's replacement commit and the splice's publication: the
     * checkpoint directory goes back to the image copied there. The view's table holds the
     * corrected output, and the timeline stands at the generation the marker recorded and
     * describes the output before it. When {@code isTxnLogTailLost}, the crash also loses the
     * view's txnlog record of the replacement (see {@link #loseLiveViewTxnLogTail}). Either way
     * the restart must find the marker live and rebuild from the applied base, which passes the
     * guard over the complete base and reproduces the corrected output.
     */
    private void crashBetweenAResumesReplacementCommitAndItsSplice(SplicePublicationWitness witness, boolean isTxnLogTailLost) throws Exception {
        seedSixRows("");
        final LiveViewInstance instance = instance("lv");
        final TableToken lvToken = instance.getLiveViewToken();
        final long processedBefore = instance.getLastProcessedSeqTxn();
        final long generationBefore = newestGeneration(instance);
        final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(lvToken);
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:05:00.000000Z', 'acct-1', 64.0)");
        drainWalQueue();
        final boolean[] isMarkerOnDiskAtCrash = {false};
        final long[] generationAtCrash = {Numbers.LONG_NULL};
        final long[] lvSeqTxnAtCrash = {Numbers.LONG_NULL};
        try (
                Path crashImage = new Path().of(engine.getConfiguration().getDbRoot()).concat(CRASH_IMAGE_DIR_NAME).slash();
                Path checkpoints = checkpointsDir(instance).slash()
        ) {
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            witness.arm(() -> {
                isMarkerOnDiskAtCrash[0] = LiveViewCheckpointRepairMarker.exists(ff, checkpoints);
                generationAtCrash[0] = newestGeneration(instance);
                lvSeqTxnAtCrash[0] = engine.getTableSequencerAPI().lastTxn(lvToken);
                TestUtils.copyDirectory(checkpoints, crashImage, engine.getConfiguration().getMkDirMode());
            });
            CairoEngine.setRoleSwitchMintObserver(witness::onMint);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            } finally {
                CairoEngine.setRoleSwitchMintObserver(null);
            }
            Assert.assertTrue("the splice must have started its publication", witness.hasFired());
            capture.drain();
            capture.assertLogged("resumeFromAnchor=true");
            Assert.assertTrue("the splice must publish", instance.getCheckpointRepairRootsVersioned() > 0);
            assertViewRows(CORRECTED_DAY_THREE_ROWS);
            assertNoRefreshFaults("lv");

            shutdown();
            Assert.assertTrue(ff.rmdir(checkpoints));
            TestUtils.copyDirectory(crashImage, checkpoints, engine.getConfiguration().getMkDirMode());
            Assert.assertTrue(ff.rmdir(crashImage));
        }
        if (isTxnLogTailLost) {
            Assert.assertEquals(
                    "the table must hold the replacement the txnlog loses",
                    lvSeqTxnBefore + 1,
                    loseLiveViewTxnLogTail(lvToken, lvSeqTxnBefore)
            );
        }
        // The window the case exercises: the marker was durable and the timeline still stood
        // at the generation it recorded, while the view's WAL already held the replacement.
        Assert.assertTrue("the crash must land after the marker is durable", isMarkerOnDiskAtCrash[0]);
        Assert.assertEquals("the splice must not have published yet", generationBefore, generationAtCrash[0]);
        Assert.assertEquals("the replacement must have committed", lvSeqTxnBefore + 1, lvSeqTxnAtCrash[0]);

        restart();
        capture.drain();
        capture.assertLogged("live view restart rebuilding from applied base [view=lv, cause=prefix preservation repair marker present");
        assertRebuiltFromAppliedBase("lv");
        final LiveViewInstance rebuilt = instance("lv");
        Assert.assertFalse(rebuilt.isCheckpointRecoveryBlocked());
        Assert.assertEquals(processedBefore + 1, rebuilt.getLastProcessedSeqTxn());
        assertViewRows(CORRECTED_DAY_THREE_ROWS);
        assertNoRefreshFaults("lv");
        try (Path dir = checkpointsDir(rebuilt)) {
            Assert.assertFalse(
                    "the rebuild retires the timeline and the marker with it",
                    LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
            );
        }
    }

    private long newestGeneration(LiveViewInstance instance) {
        try (
                LiveViewCheckpointMetaStore store = openStore(instance);
                LiveViewCheckpointGenerationPin pin = store.pin()
        ) {
            return pin.getGeneration();
        }
    }

    /**
     * Rewinds the view's sequencer txnlog to end at {@code lastTxn}, keeping what the view's table
     * applied above it. That is what an OS crash leaves when it drops the txnlog's unsynced pages
     * under the NOSYNC or ASYNC commit mode and keeps the table's. Closes every sequencer first,
     * so the next one to open reads the rewound header.
     *
     * @return the seqTxn the view's table has applied, past {@code lastTxn}
     */
    private long loseLiveViewTxnLogTail(TableToken lvToken, long lastTxn) {
        final long appliedSeqTxn;
        try (TableReader lvReader = engine.getReader(lvToken)) {
            appliedSeqTxn = lvReader.getSeqTxn();
        }
        Assert.assertTrue("the table must have applied past the rewound txnlog", appliedSeqTxn > lastTxn);
        engine.releaseAllReaders();
        engine.getTableSequencerAPI().releaseAll();
        try (
                Path path = new Path();
                MemoryCMARW txnLogMem = Vm.getCMARWInstance()
        ) {
            path.of(engine.getConfiguration().getDbRoot())
                    .concat(lvToken)
                    .concat(WalUtils.SEQ_DIR)
                    .concat(WalUtils.TXNLOG_FILE_NAME);
            txnLogMem.smallFile(engine.getConfiguration().getFilesFacade(), path.$(), MemoryTag.MMAP_TX_LOG);
            txnLogMem.putLong(TableTransactionLogFile.MAX_TXN_OFFSET_64, lastTxn);
        }
        Assert.assertEquals(lastTxn, engine.getTableSequencerAPI().lastTxn(lvToken));
        try (TableReader lvReader = engine.getReader(lvToken)) {
            Assert.assertEquals(appliedSeqTxn, lvReader.getSeqTxn());
        }
        engine.releaseAllReaders();
        return appliedSeqTxn;
    }

    /**
     * Seeds the view {@link #createFilteredView()} created, then commits {@code insert} to its
     * base and refreshes the view over it.
     */
    private void refreshIntoFilteredView(String insert) throws Exception {
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveSeedToCompletion(job, "lv");
            execute(insert);
            drainWalQueue();
            driveRefreshToQuiescence(job);
        }
        assertNoRefreshFaults("lv");
    }

    /**
     * Removes the view's {@code _timeline}, leaving the segments under it for the catalogue
     * load's orphan sweep. The restart then finds no timeline and asks for the rebuild.
     */
    private void removeTimeline() {
        final File timeline = new File(checkpointsRootByDirName(), LiveViewCheckpointLayout.TIMELINE_FILE_NAME);
        Assert.assertTrue("the fixture must have published a timeline to remove", timeline.delete());
    }

    private int countBaseWalDirs(String baseTableName) {
        final TableToken baseToken = engine.verifyTableName(baseTableName);
        final File baseDir = new File(engine.getConfiguration().getDbRoot(), baseToken.getDirName());
        final File[] walDirs = baseDir.listFiles(f -> f.isDirectory() && f.getName().startsWith(WalUtils.WAL_NAME_BASE));
        Assert.assertNotNull(walDirs);
        return walDirs.length;
    }

    private File checkpointsRootByDirName() {
        final TableToken viewToken = engine.verifyTableName("lv");
        return new File(
                new File(engine.getConfiguration().getDbRoot(), viewToken.getDirName()),
                LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME
        );
    }

    /**
     * Commits one row to the base through a WAL of its own - the insert takes a second WAL writer
     * while the test holds the first - and then removes that WAL, so this commit alone is lost to
     * everything that would read it: the view's drain and the base's own apply. Every earlier
     * commit stays readable in the first WAL.
     */
    private void commitThroughASecondWalAndLoseIt(String values) throws Exception {
        final TableToken baseToken = engine.verifyTableName("tx");
        try (WalWriter held = engine.getWalWriter(baseToken)) {
            Assert.assertEquals("every earlier commit must sit in the first WAL", 1, held.getWalId());
            execute("INSERT INTO tx VALUES " + values);
        }
        engine.releaseInactive();
        final File secondWal = new File(
                new File(engine.getConfiguration().getDbRoot(), baseToken.getDirName()),
                WalUtils.WAL_NAME_BASE + 2
        );
        Assert.assertTrue("the insert must have taken a second WAL", secondWal.isDirectory());
        try (Path p = new Path()) {
            p.of(secondWal.getAbsolutePath());
            Assert.assertTrue("could not remove " + secondWal, engine.getConfiguration().getFilesFacade().rmdir(p));
        }
    }

    /**
     * Commits a late day-two row, drives the refresh until the repair it opens parks on its turn
     * budget, and stops the process under the parked repair: gracefully, the way the engine's
     * teardown discards it, or - when {@code isCrash} - with the view's checkpoint directory put
     * back exactly as the park left it, which is all a crash would have left there. Then restarts,
     * twice.
     * <p>
     * Nothing durable moved while the repair was parked: its replacement sat uncommitted in the
     * view's WAL writer, no generation named its staged roots, and the correction stayed
     * unconsumed. So the timeline the view had before the correction still describes the output
     * on disk, and each restart must restore from it - the first then repairs the correction
     * again. A restart that rebuilt from the applied base instead would meet the day the base lost
     * and stop the view, on that restart and on every one after it.
     */
    private void parkRepairAndRestart(boolean isCrash) throws Exception {
        parkRepairAndRestart(
                isCrash,
                "INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:05:00.000000Z', 'acct-1', 64.0)",
                CORRECTED_ROWS,
                parked -> {
                }
        );
    }

    /**
     * {@link #parkRepairAndRestart(boolean)} for the late row {@code correction} commits, whose
     * repair leaves the view holding {@code correctedRows}. {@code whileParked} runs against the
     * view once its repair has parked, ahead of the discard, so a case can check which arm the
     * repair took.
     */
    private void parkRepairAndRestart(
            boolean isCrash,
            String correction,
            String correctedRows,
            Consumer<LiveViewInstance> whileParked
    ) throws Exception {
        // One base row per repair turn, so the repair spends several turns and parks between
        // them.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        final LiveViewInstance parked = instance("lv");
        final long generationBefore = newestGeneration(parked);
        final long processedBefore = parked.getLastProcessedSeqTxn();
        execute(correction);
        drainWalQueue();
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        final long generationWhileParked;
        final boolean isMarkerOnDiskWhileParked;
        try (
                Path crashImage = new Path().of(engine.getConfiguration().getDbRoot()).concat(CRASH_IMAGE_DIR_NAME).slash();
                Path checkpoints = checkpointsDir(parked).slash()
        ) {
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveUntilParked(job, "lv");
                generationWhileParked = newestGeneration(parked);
                isMarkerOnDiskWhileParked = LiveViewCheckpointRepairMarker.exists(ff, checkpoints);
                Assert.assertEquals(processedBefore, parked.getLastProcessedSeqTxn());
                assertViewRows(ALL_ROWS);
                whileParked.accept(parked);
                if (isCrash) {
                    TestUtils.copyDirectory(checkpoints, crashImage, engine.getConfiguration().getMkDirMode());
                }
                // CairoEngine.close()'s order: the parked repair goes before the registry does.
                engine.getLiveViewRegistry().discardSuspendedRepairs();
                Assert.assertNull(parked.getSuspendedRepair());
            }
            shutdown();
            if (isCrash) {
                Assert.assertTrue(ff.rmdir(checkpoints));
                TestUtils.copyDirectory(crashImage, checkpoints, engine.getConfiguration().getMkDirMode());
                Assert.assertTrue(ff.rmdir(crashImage));
            }
        }

        restart();
        assertRestoredFromTimeline("lv");
        final LiveViewInstance restored = instance("lv");
        Assert.assertFalse("the view must keep refreshing", restored.isCheckpointRecoveryBlocked());
        Assert.assertEquals("the restart must consume the correction", processedBefore + 1, restored.getLastProcessedSeqTxn());
        assertViewRows(correctedRows);
        assertNoRefreshFaults("lv");

        shutdown();
        restart();
        assertRestoredFromTimeline("lv");
        Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
        assertViewRows(correctedRows);
        assertNoRefreshFaults("lv");

        // What made both recoveries sound: the parked repair had moved nothing durable, so the
        // restart found the timeline it had pinned intact and no repair marker over it.
        Assert.assertEquals("a parked repair must not publish a generation", generationBefore, generationWhileParked);
        Assert.assertFalse("a parked repair owes no repair marker", isMarkerOnDiskWhileParked);
    }

    /**
     * {@link #parkRepairAndRestart(boolean)} for a head miss that declines the checkpoint splice
     * and truncates the timeline at its output floor instead, which is what a repair crossing
     * more sealed boundaries than {@code cairo.live.view.checkpoint.repair.max.chained.boundaries}
     * allows does. A limit of 0 declines every splice, so the fixture's one-boundary repair takes
     * the same branch the default limit of 256 sends a deeper one down.
     */
    private void parkTruncatingRepairAndRestart(boolean isCrash) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        parkRepairAndRestart(isCrash);
        capture.drain();
        capture.assertLogged("live view O3 head miss declined the checkpoint splice, truncating instead [view=lv");
        capture.assertLogged("live view O3 repair yielded on its turn budget [view=lv");
        capture.assertNotLogged("live view rebuild from the applied base refused");
    }

    /**
     * Cancels the view's refresh and drives the turn that meets the commit the caller has just
     * made, so the first circuit-breaker check of that turn throws, the way an engine shutdown
     * trips the same breaker. Nothing consults the breaker ahead of the repair: the commit is out
     * of order, so the forward drain hands it to the repair before reading a row of it, and the
     * check that throws is the repair's own, past what its first turn settles before it replays.
     * The instance keeps the flag, so the caller stops the process next. Each pass drives one
     * turn: a notification pass can also run the lag scan, which would drive a second one.
     */
    private void cancelRefreshTurn(LiveViewInstance instance) {
        instance.cancelRefresh();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES && instance.getRefreshFaultCount() == 0; pass++) {
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                drainWalQueue();
                job.refreshInstanceForTest(instance, engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("tx")));
            }
        }
        Assert.assertEquals("the breaker must have ended the replay exactly once", 1, instance.getRefreshFaultCount());
    }

    /**
     * Commits a late day-two row to the view {@link #seedUnlocalizedView()} created. No sealed
     * boundary sits below it and the window has no finite dependency, so the repair replays the
     * whole surviving base from the view boundary in one turn it cannot yield. The view's refresh
     * is cancelled ahead of that turn, so the replay's own circuit-breaker check throws on its
     * first row - which is where an engine shutdown trips the same breaker - and the process then
     * stops. Then restarts, twice.
     * <p>
     * Nothing durable moved before the breaker tripped: the replacement sat uncommitted in the
     * view's WAL writer, which rolled it back, and the correction stayed unconsumed. So the
     * timeline the view had before the correction still describes the output on disk, and the
     * first restart must restore from it and repair the correction again. A restart that found no
     * timeline would rebuild from the applied base instead, meet the day the base lost and stop
     * the view, on that restart and on every one after it.
     */
    private void cancelUnlocalizedRepairAndRestart() throws Exception {
        final LiveViewInstance cancelled = instance("lv");
        final long generationBefore = newestGeneration(cancelled);
        final long processedBefore = cancelled.getLastProcessedSeqTxn();
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:05:00.000000Z', 'acct-1', 64.0)");
        drainWalQueue();
        cancelRefreshTurn(cancelled);
        capture.drain();
        capture.assertLogged("resumeFromAnchor=false");
        capture.assertLogged("live view refresh cancelled [view=lv");
        capture.assertNotLogged("live view O3 head-miss replay completed");
        Assert.assertEquals("a cancelled replay must not consume the correction", processedBefore, cancelled.getLastProcessedSeqTxn());
        assertViewRows(UNLOCALIZED_ROWS);
        final boolean isTimelineOnDiskAfterCancel = new File(checkpointsRootByDirName(), LiveViewCheckpointLayout.TIMELINE_FILE_NAME).exists();
        final long generationAfterCancel = isTimelineOnDiskAfterCancel ? newestGeneration(cancelled) : Numbers.LONG_NULL;
        shutdown();

        restart();
        final LiveViewInstance restored = instance("lv");
        Assert.assertEquals(
                "live view 'lv' took the wrong restart recovery route",
                "timeline_restore",
                LiveViewCheckpointRecoveryPhase.routeName(restored.getCheckpointRestoreRoute())
        );
        Assert.assertEquals("the restart must restore rather than rebuild", 0, restored.getCheckpointRebuildAttempts());
        Assert.assertFalse("the view must keep refreshing", restored.isCheckpointRecoveryBlocked());
        Assert.assertEquals("the restart must consume the correction", processedBefore + 1, restored.getLastProcessedSeqTxn());
        // The repair the restart re-ran retires the timeline it restored from at its replacement
        // commit, and its head seal opens the history the second restart restores from.
        Assert.assertEquals(1, restored.getCheckpointTimelineResets());
        assertViewRows(UNLOCALIZED_CORRECTED_ROWS);
        assertNoRefreshFaults("lv");
        capture.drain();
        capture.assertLogged("live view O3 head-miss replay completed [view=lv");
        capture.assertLogged("localized=false");
        capture.assertNotLogged("live view rebuild from the applied base refused");

        shutdown();
        restart();
        assertRestoredFromTimeline("lv");
        Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
        assertViewRows(UNLOCALIZED_CORRECTED_ROWS);
        assertNoRefreshFaults("lv");

        // What made both recoveries sound: the cancelled replay had moved nothing durable, so the
        // restart found the timeline it replayed over intact.
        Assert.assertTrue("a cancelled replay must leave its timeline on disk", isTimelineOnDiskAfterCancel);
        Assert.assertEquals("a cancelled replay must not publish a generation", generationBefore, generationAfterCancel);
    }

    /**
     * Creates a base without dedup keys and a view over it filtering {@code i > 0}, partitioned by
     * {@code viewPartitionBy}, and refreshes {@link #FILTERED_LATER_DAYS_ROWS} into the view. The
     * base also holds a row on the first day the view does not: one the filter rejects, or, when
     * {@code isOlderRowBelowStartFrom}, one the base held before the view was created with a START
     * FROM past it. Either way the base's earliest row sits below the view's.
     */
    private void seedLaterDaysView(String viewPartitionBy, boolean isOlderRowBelowStartFrom) throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        if (isOlderRowBelowStartFrom) {
            execute("INSERT INTO base (ts, sym, i) VALUES ('2026-01-01T00:01:00.000000Z', 'a', 50)");
            drainWalQueue();
            createBaseView(viewPartitionBy + " START FROM '2026-01-02T00:00:00.000000Z'", true);
            refreshIntoFilteredView(FILTERED_LATER_DAYS_ROWS_INSERT);
        } else {
            createBaseView(viewPartitionBy + " START FROM BEGINNING", true);
            refreshIntoFilteredView(FILTERED_LATER_DAYS_ROWS_INSERT + ",\n    ('2026-01-01T00:01:00.000000Z', 'a', -5)");
        }
        assertFilteredViewRows(FILTERED_LATER_DAYS_ROWS);
        assertQuery("SELECT min(ts), count() FROM base")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        min\tcount
                        2026-01-01T00:01:00.000000Z\t4
                        """);
    }

    /**
     * Creates the base with {@code tableOptions} and the view over it, filtering {@code i > 0}
     * when {@code isFiltered}, and refreshes {@link #FILTERED_TWO_DAY_ROWS} into the view while
     * {@code fault} fails every open of its {@code _timeline}: the view's table holds their output
     * and no checkpoint describes it.
     */
    private void seedTwoDayView(String tableOptions, boolean isFiltered, TimelineOpenFault fault) throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY " + tableOptions);
        createBaseView(isFiltered);
        refreshIntoFilteredView(FILTERED_TWO_DAY_ROWS_INSERT);
        Assert.assertTrue("the view's timeline open must have failed", fault.getFailures() > 0);
        assertFilteredViewRows(FILTERED_TWO_DAY_ROWS);
    }

    /**
     * The fixture's six rows over three days in one commit, into the view
     * {@link #createUnlocalizedView()} creates. One commit seals one boundary, at the newest row,
     * so a late row anywhere below it finds no boundary to resume from.
     */
    private void seedUnlocalizedView() throws Exception {
        execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL, amount DOUBLE) "
                + "TIMESTAMP(created_at) PARTITION BY DAY WAL");
        createUnlocalizedView();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveSeedToCompletion(job, "lv");
            execute("""
                    INSERT INTO tx (created_at, account_id, amount) VALUES
                        ('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0),
                        ('2026-01-01T09:10:00.000000Z', 'acct-2', 2.0),
                        ('2026-01-02T09:00:00.000000Z', 'acct-1', 4.0),
                        ('2026-01-02T09:10:00.000000Z', 'acct-1', 8.0),
                        ('2026-01-03T09:00:00.000000Z', 'acct-1', 16.0),
                        ('2026-01-03T09:10:00.000000Z', 'acct-2', 32.0)""");
            drainWalQueue();
            driveRefreshToQuiescence(job);
        }
        assertViewRows(UNLOCALIZED_ROWS);
        assertNoRefreshFaults("lv");
        Assert.assertEquals("one boundary for the one commit", 1, countSealedBoundaries("lv"));
    }

    /**
     * Rebuilds the view registry from disk and drives the first refresh turns, which is where a
     * restart runs its recovery. Returns what the last whole-view rebuild's guard found.
     */
    private LiveViewRebuildRestatementGuard restart() {
        engine.buildViewGraphs();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
            // A plain heap object the job keeps no native resource in, so it stays readable
            // after the job closes.
            return job.rebuildRestatementGuardForTest();
        }
    }

    /**
     * Six rows over three days, one commit each, so the timeline holds one boundary per row and
     * every base partition holds rows the view has derived output from.
     */
    private void seedSixRows(String dedupClause) throws Exception {
        seedSixRows(dedupClause, "");
    }

    /**
     * The same, into a view filtered by {@code whereClause}. Every fixture row passes the filters
     * the cases use, so the view holds {@link #ALL_ROWS} either way.
     */
    private void seedSixRows(String dedupClause, String whereClause) throws Exception {
        execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL, amount DOUBLE) "
                + "TIMESTAMP(created_at) PARTITION BY DAY WAL " + dedupClause);
        createView(whereClause);
        final String[] rows = {
                "'2026-01-01T09:00:00.000000Z', 'acct-1', 1.0",
                "'2026-01-01T09:10:00.000000Z', 'acct-2', 2.0",
                "'2026-01-02T09:00:00.000000Z', 'acct-1', 4.0",
                "'2026-01-02T09:10:00.000000Z', 'acct-1', 8.0",
                "'2026-01-03T09:00:00.000000Z', 'acct-1', 16.0",
                "'2026-01-03T09:10:00.000000Z', 'acct-2', 32.0"
        };
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveSeedToCompletion(job, "lv");
            for (String row : rows) {
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES (" + row + ")");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
        }
        assertViewRows(ALL_ROWS);
        assertNoRefreshFaults("lv");
        Assert.assertEquals("one boundary per commit", 6, countSealedBoundaries("lv"));
    }

    /**
     * Releases everything that maps the view's and the base's files, the way a stopped process
     * would, so the next {@link #restart()} starts from disk.
     */
    private void shutdown() {
        engine.getLiveViewRegistry().clear();
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        engine.releaseInactive();
    }

    /**
     * Stamps the durable marker a prefix-preserving repair writes before it truncates, over the
     * generation on disk, so the restart reads it as a repair that crashed rather than one a
     * later seal made stale. The seqTxn it records sits one below the view's newest commit, as
     * a repair whose replacement committed leaves it, so the restart cannot read it as one that
     * moved nothing either.
     */
    private void writeRepairMarker(LiveViewInstance instance) {
        try (Path dir = checkpointsDir(instance)) {
            LiveViewCheckpointRepairMarker.write(
                    engine.getConfiguration(),
                    dir,
                    instance.getLiveViewToken().getTableId(),
                    0,
                    newestGeneration(instance),
                    ts("2026-01-02T00:00:00.000000Z"),
                    engine.getTableSequencerAPI().lastTxn(instance.getLiveViewToken()) - 1
            );
        }
    }

    /**
     * A {@link TimelineOpenFault} that can also fail every read-only open of one table's
     * sequencer metadata change index, {@code _txnlog.meta.i}. Nothing else opens that file
     * read-only once the base has applied its backlog: the change log is what records which
     * structural change a sequencer entry made, so the fault leaves a rebuild unable to tell
     * whether one changed dedup.
     */
    private static final class DedupHistoryOpenFault extends TimelineOpenFault {
        private final AtomicInteger dedupHistoryFailures = new AtomicInteger();
        private volatile String dedupHistoryDirName;

        @Override
        public long openRO(LPSZ name) {
            if (isDedupHistory(name)) {
                dedupHistoryFailures.incrementAndGet();
                return -1;
            }
            return super.openRO(name);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            if (isDedupHistory(name)) {
                dedupHistoryFailures.incrementAndGet();
                return -1;
            }
            return super.openRONoCache(name);
        }

        private boolean isDedupHistory(LPSZ name) {
            final String dirName = dedupHistoryDirName;
            return dirName != null
                    && Utf8s.containsAscii(name, Files.SEPARATOR + dirName + Files.SEPARATOR)
                    && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME_META_INX);
        }

        void armDedupHistory(TableToken tableToken) {
            dedupHistoryDirName = tableToken.getDirName();
        }

        void disarmDedupHistory() {
            dedupHistoryDirName = null;
        }

        int getDedupHistoryFailures() {
            return dedupHistoryFailures.get();
        }
    }

    /**
     * Once armed, fails the first read-only open of a column file of the view's table that an
     * out-of-order repair's check for rows the base lost makes ({@code findDurableRowTheBaseLost}):
     * the open reports {@link #TRANSIENT_ERRNO}, or, when armed with {@code isError}, throws a
     * {@link CairoError}, which no handler of a read fault takes. The cases arm it once every
     * pooled reader is gone, so the check opens the column files of the view partitions it walks.
     */
    private static final class LostRowCheckOpenFault extends TestFilesFacadeImpl {
        private final AtomicBoolean hasFired = new AtomicBoolean();
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private final AtomicBoolean isErrnoPending = new AtomicBoolean();
        private volatile boolean isError;
        private volatile String viewPathPart;

        @Override
        public int errno() {
            return isErrnoPending.compareAndSet(true, false) ? TRANSIENT_ERRNO : super.errno();
        }

        @Override
        public long openRO(LPSZ name) {
            if (isArmed.get()
                    && Utf8s.containsAscii(name, viewPathPart)
                    && Utf8s.endsWithAscii(name, ".d")
                    && isCheckingForLostRows()
                    && isArmed.compareAndSet(true, false)) {
                hasFired.set(true);
                if (isError) {
                    throw new CairoError("simulated open error in the lost-row check");
                }
                isErrnoPending.set(true);
                return -1;
            }
            return super.openRO(name);
        }

        void arm(TableToken viewToken, boolean isError) {
            this.viewPathPart = Files.SEPARATOR + viewToken.getDirName() + Files.SEPARATOR;
            this.isError = isError;
            hasFired.set(false);
            isArmed.set(true);
        }

        boolean hasFired() {
            return hasFired.get();
        }

        private static boolean isCheckingForLostRows() {
            return StackWalker.getInstance().walk(frames -> frames.anyMatch(
                    frame -> LiveViewRefreshJob.class.getName().equals(frame.getClassName())
                            && "findDurableRowTheBaseLost".equals(frame.getMethodName())
            ));
        }
    }

    /**
     * Fails a repair's replacement commit ahead of the view's sequencer. Once armed, the first
     * live-view commit after a repair marker publishes throws, after running the armed action,
     * from the role-switch mint seam every live-view commit passes before it reaches its WAL
     * writer. A splicing repair writes its marker immediately before that commit, so the throw
     * lands inside the marker's window with nothing but the marker moved. Callers install
     * {@link #onMint()} as the engine's mint observer and uninstall it when done.
     */
    private static final class ReplacementCommitFault extends TestFilesFacadeImpl {
        private final AtomicBoolean hasFired = new AtomicBoolean();
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private final AtomicBoolean isMarkerPublished = new AtomicBoolean();
        private final boolean isWindowsRename;
        private final AtomicInteger refusedMarkerRenames = new AtomicInteger();
        private volatile int injectedErrno;
        private volatile Runnable onFault;
        private volatile Runnable onMarkerRename;

        ReplacementCommitFault() {
            this(false);
        }

        /**
         * @param isWindowsRename holds the marker's rename to the Windows contract once armed:
         *                        {@code MoveFileW} refuses an existing destination, so a rewrite
         *                        unlinks the previous record and renames the staged one over the gap
         */
        ReplacementCommitFault(boolean isWindowsRename) {
            this.isWindowsRename = isWindowsRename;
        }

        @Override
        public int errno() {
            final int errno = injectedErrno;
            return errno != 0 ? errno : super.errno();
        }

        @Override
        public int rename(LPSZ from, LPSZ to) {
            final boolean isMarker = isArmed.get()
                    && Utf8s.endsWithAscii(to, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME);
            if (isMarker && isWindowsRename && exists(to)) {
                refusedMarkerRenames.incrementAndGet();
                injectedErrno = CairoException.ERRNO_ALREADY_EXISTS_WIN;
                return Files.FILES_RENAME_ERR_OTHER;
            }
            injectedErrno = 0;
            if (isMarker) {
                final Runnable action = onMarkerRename;
                if (action != null) {
                    onMarkerRename = null;
                    action.run();
                }
            }
            final int result = super.rename(from, to);
            if (result == Files.FILES_RENAME_OK && isMarker) {
                isMarkerPublished.set(true);
            }
            return result;
        }

        void arm(Runnable onFault) {
            arm(onFault, null);
        }

        /**
         * Also runs {@code onMarkerRename} once, immediately before the rename that publishes the
         * repair marker: the staged record is complete and closed, and nothing has renamed it yet.
         */
        void arm(Runnable onFault, Runnable onMarkerRename) {
            this.onFault = onFault;
            this.onMarkerRename = onMarkerRename;
            hasFired.set(false);
            isMarkerPublished.set(false);
            refusedMarkerRenames.set(0);
            isArmed.set(true);
        }

        int getRefusedMarkerRenames() {
            return refusedMarkerRenames.get();
        }

        boolean hasFired() {
            return hasFired.get();
        }

        void onMint() {
            if (isMarkerPublished.get() && isArmed.compareAndSet(true, false)) {
                onFault.run();
                hasFired.set(true);
                throw CairoException.critical(0).put("simulated replacement commit failure");
            }
        }
    }

    /**
     * Once armed, fails the first read-only open the refresh job makes while it compiles a
     * view's SELECT ({@code getWindowFactory}), and has it report {@link #TRANSIENT_ERRNO}. The
     * cases arm it on a restart, after every pooled reader is gone, where the compile is the
     * restart recovery's first step: it opens the base table to plan against it.
     */
    private static final class RestartCompileFault extends TestFilesFacadeImpl {
        private final AtomicBoolean hasFired = new AtomicBoolean();
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private final AtomicBoolean isErrnoPending = new AtomicBoolean();

        @Override
        public int errno() {
            return isErrnoPending.compareAndSet(true, false) ? TRANSIENT_ERRNO : super.errno();
        }

        @Override
        public long openRO(LPSZ name) {
            if (isArmed.get() && isCompiling() && isArmed.compareAndSet(true, false)) {
                hasFired.set(true);
                isErrnoPending.set(true);
                return -1;
            }
            return super.openRO(name);
        }

        void arm() {
            hasFired.set(false);
            isArmed.set(true);
        }

        boolean hasFired() {
            return hasFired.get();
        }

        private static boolean isCompiling() {
            return StackWalker.getInstance().walk(frames -> frames.anyMatch(
                    frame -> LiveViewRefreshJob.class.getName().equals(frame.getClassName())
                            && "getWindowFactory".equals(frame.getMethodName())
            ));
        }
    }

    /**
     * Runs the armed action once, ahead of the first rename inside the view's checkpoint directory
     * that follows a repair's replacement commit - the first live-view commit after a repair
     * marker publishes. Nothing renames a checkpoint file between that commit and the splice's
     * publication, so the action sees the replacement committed and applied, the marker still
     * on disk, and the timeline at the generation the marker recorded. Fails nothing. Callers
     * install {@link #onMint()} as the engine's mint observer and uninstall it when done.
     */
    private static final class SplicePublicationWitness extends TestFilesFacadeImpl {
        private static final String CHECKPOINTS_PATH_PART = Files.SEPARATOR
                + LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME
                + Files.SEPARATOR;
        private final AtomicBoolean hasFired = new AtomicBoolean();
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private final AtomicBoolean isCommitMinted = new AtomicBoolean();
        private final AtomicBoolean isMarkerPublished = new AtomicBoolean();
        private volatile Runnable onPublication;

        @Override
        public int rename(LPSZ from, LPSZ to) {
            if (isCommitMinted.get()
                    && Utf8s.containsAscii(to, CHECKPOINTS_PATH_PART)
                    && isArmed.compareAndSet(true, false)) {
                onPublication.run();
                hasFired.set(true);
            }
            final int result = super.rename(from, to);
            if (result == Files.FILES_RENAME_OK
                    && isArmed.get()
                    && Utf8s.endsWithAscii(to, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME)) {
                isMarkerPublished.set(true);
            }
            return result;
        }

        void arm(Runnable onPublication) {
            this.onPublication = onPublication;
            hasFired.set(false);
            isCommitMinted.set(false);
            isMarkerPublished.set(false);
            isArmed.set(true);
        }

        boolean hasFired() {
            return hasFired.get();
        }

        void onMint() {
            if (isMarkerPublished.get()) {
                isCommitMinted.set(true);
            }
        }
    }

    /**
     * Runs the armed action once, immediately before the first removal of {@code _timeline} that
     * follows a marker-guarded replacement commit. The action observes the committed replacement,
     * the live repair marker still on disk, and the timeline still standing at the generation the
     * marker recorded. Fails nothing.
     */
    private static final class RetireAfterCommitWitness extends TestFilesFacadeImpl {
        private final AtomicBoolean hasFired = new AtomicBoolean();
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private final AtomicBoolean isCommitMinted = new AtomicBoolean();
        private final AtomicBoolean isMarkerPublished = new AtomicBoolean();
        private volatile Runnable onRetire;

        @Override
        public boolean removeQuiet(LPSZ name) {
            if (isCommitMinted.get()
                    && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TIMELINE_FILE_NAME)
                    && isArmed.compareAndSet(true, false)) {
                onRetire.run();
                hasFired.set(true);
            }
            return super.removeQuiet(name);
        }

        @Override
        public int rename(LPSZ from, LPSZ to) {
            final int result = super.rename(from, to);
            if (result == Files.FILES_RENAME_OK
                    && isArmed.get()
                    && Utf8s.endsWithAscii(to, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME)) {
                isMarkerPublished.set(true);
            }
            return result;
        }

        void arm(Runnable onRetire) {
            this.onRetire = onRetire;
            hasFired.set(false);
            isCommitMinted.set(false);
            isMarkerPublished.set(false);
            isArmed.set(true);
        }

        boolean hasFired() {
            return hasFired.get();
        }

        void onMint() {
            if (isMarkerPublished.get()) {
                isCommitMinted.set(true);
            }
        }
    }

    /**
     * Fails the next open of a checkpoint data segment the view stages, after running the armed
     * action. A repair's replay opens its temporary segment when it freezes the first root it
     * re-versions: after the capture and the descriptor, and ahead of the replacement commit. No
     * cadence seal runs between arming and that open in the cases above.
     */
    private static final class StagedSegmentOpenFault extends TestFilesFacadeImpl {
        private final AtomicBoolean hasFired = new AtomicBoolean();
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private volatile Runnable onFault;

        @Override
        public long openRW(LPSZ name, int opts) {
            if (isStagedSegment(name) && isArmed.compareAndSet(true, false)) {
                onFault.run();
                hasFired.set(true);
                return -1;
            }
            return super.openRW(name, opts);
        }

        void arm(Runnable onFault) {
            this.onFault = onFault;
            hasFired.set(false);
            isArmed.set(true);
        }

        boolean hasFired() {
            return hasFired.get();
        }
    }

    /**
     * Fails every open of a live view's {@code _timeline} until disarmed. A seal that cannot open
     * the timeline leaves the output it follows durable and undescribed: the next restart finds no
     * timeline and rebuilds the view from its base.
     */
    private static class TimelineOpenFault extends TestFilesFacadeImpl {
        private final AtomicInteger failures = new AtomicInteger();
        private final AtomicBoolean isArmed = new AtomicBoolean(true);

        @Override
        public long openRW(LPSZ name, int opts) {
            if (isArmed.get() && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TIMELINE_FILE_NAME)) {
                failures.incrementAndGet();
                return -1;
            }
            return super.openRW(name, opts);
        }

        void disarm() {
            isArmed.set(false);
        }

        int getFailures() {
            return failures.get();
        }
    }
}
