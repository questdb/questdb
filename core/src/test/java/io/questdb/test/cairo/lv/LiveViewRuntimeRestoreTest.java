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
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.lv.LiveViewCheckpointGenerationPin;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointMetaStore;
import io.questdb.cairo.lv.LiveViewCheckpointRecoveryPhase;
import io.questdb.cairo.lv.LiveViewCheckpointRepairMarker;
import io.questdb.cairo.lv.LiveViewCheckpointRepairSession;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineStoreWriter;
import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.cairo.lv.LiveViewInMemoryBuffer;
import io.questdb.cairo.lv.LiveViewInMemoryTier;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRebuildRestatementGuard;
import io.questdb.cairo.lv.LiveViewRefreshHooks;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.lv.LiveViewSymbolCache;
import io.questdb.cairo.lv.LiveViewSymbolTable;
import io.questdb.cairo.pool.AbstractMultiTenantPool;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.lv.LiveViewRecordCursor;
import io.questdb.griffin.engine.lv.LiveViewRecordCursorFactory;
import io.questdb.log.LogLevel;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

import static io.questdb.cairo.lv.LiveViewRefreshStats.*;

/**
 * The restore from the checkpoint timeline that a refreshing view runs in place of a whole-view
 * rebuild, when a base schema change or a mid-drain failure has cost it its accumulators.
 * <p>
 * Both recoveries leave the view's durable output correct and only its runtime wrong: a drift
 * freed the compiled factory, and a mid-drain failure fed rows the turn never committed. They used
 * to answer that by recomputing every retained row from the applied base and replacing the whole
 * output - a restatement the rebuild restatement guard refuses once the base has lost rows the
 * view retains, which stopped the view until a restart. The restore is the restart's own recovery
 * run in place: recompile, restore the newest compatible root, replay the base WAL above it up to
 * the applied watermark. It rewrites no output, so it has nothing to restate.
 * <p>
 * The view here keeps the checkpoint cadence at its default, which seals the first boundary when
 * the first row lands and nothing after it for the length of any case. So the newest root sits
 * well below the durable frontier, and every restore has base WAL to replay above it: a restore
 * that brought back the root alone would leave acct-1's day-two accumulation short, which the
 * expected rows would catch.
 * <p>
 * Every case ends on explicit rows and on a counter that tells the restore from the rebuild.
 * The rows alone could not: over a base that still holds every row, the rebuild reproduces them
 * exactly, so a restore that silently fell back would pass a row comparison.
 * <p>
 * Two of the cases - the ones that end in a parked repair - cover what a restore owes the turn it
 * runs in rather than what it brings back. A replay that meets an unresolved out-of-order commit
 * hands off to the out-of-order repair, and a localized repair there can park on the refresh
 * turn's budget - at which point it owns the runtime, and the turn has to end on it rather than
 * drain through accumulators the parked replay is standing half-way through. The refresh turn
 * checks for that twice, once after the restart restore and once after the running one, and the
 * two cases take one door each.
 * <p>
 * Two more cover the opposite question: what keeps a commit an <em>earlier</em> out-of-order
 * repair already resolved out of that replay gap. A repair advances the applied point over the
 * commit it rewrites, so a restorable generation left below that point would put the commit back
 * in the gap - and a restart would re-feed it from raw WAL and meet it out of order all over
 * again. A repair that truncates its timeline leaves exactly that generation behind until its
 * post-replay seal moves the coordinate, so the two cases take that repair with the seal failed
 * and with the seal left alone: the failed one must retire the prefix rather than leave it
 * addressable, and the sealed one must carry the repair's own coordinate.
 * <p>
 * The tie cases put an in-order commit on the newest root's own timestamp, after that root was
 * sealed. No seal can record it - a root only extends the timeline upwards - so every restore
 * has to replay it from the base WAL above the root, and a restore that skipped it would fail its
 * own row count and fall back to the rebuild, which the guard refuses over a base that lost rows,
 * unless the base has dedup keys: then the guard stands down and the rebuild drops those rows.
 * The newest root comes from the first flush in some of them and from the seed sweep in others,
 * and the last of them covers what the restore leaves for a resume anchored on that root. The
 * splice-tie cases then land a late row below the tie: the repair it triggers publishes above the
 * tie's commit, so it has to leave a newest root that holds the tie, whichever route it takes.
 * Four of them take that late row over a bounded ROWS or RANGE frame, which carries no anchor.
 * Two more carry a row above the tie in the late row's commit and restart while the repair is
 * parked: whatever that repair has published by then has to leave the tie restorable.
 */
public class LiveViewRuntimeRestoreTest extends AbstractLiveViewCheckpointCompatTest {
    // Brings the third and fourth account to a column sized for SMALL_ACCOUNT_SYMBOL_CAPACITY, past
    // the 0.8 auto-scale threshold, and collapses two of its rows on the dedup keys: the collapse
    // routes the drain through the applied base, whose reader the capacity growth moved on.
    private static final String CAPACITY_GROWING_COMMIT = "INSERT INTO tx (created_at, account_id, amount) VALUES "
            + "('2026-01-03T10:00:00.000000Z', 'acct-3', 30.0), "
            + "('2026-01-03T10:00:00.000000Z', 'acct-3', 64.0), "
            + "('2026-01-03T10:05:00.000000Z', 'acct-4', 1.0)";
    private static final String CAPACITY_GROWING_COMMIT_OUTPUT = """
            2026-01-03T10:00:00.000000Z\tacct-3\t64.0\t1
            2026-01-03T10:05:00.000000Z\tacct-4\t1.0\t1
            """;
    private static final String[] FOUR_ROWS = {
            "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
            "('2026-01-01T09:10:00.000000Z', 'acct-2', 2.0)",
            "('2026-01-02T09:00:00.000000Z', 'acct-1', 4.0)",
            "('2026-01-02T09:10:00.000000Z', 'acct-1', 8.0)"
    };
    private static final String SEVEN_ROWS_OUTPUT = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
            2026-01-02T09:20:00.000000Z\tacct-2\t16.0\t1
            2026-01-02T09:30:00.000000Z\tacct-1\t44.0\t3
            2026-01-02T09:40:00.000000Z\tacct-2\t80.0\t2
            """;
    // Day four's first row, the one the restart case leaves in the base unconsumed so the drain
    // the parked repair's check suppresses has work waiting behind it.
    private static final String DAY_FOUR_FIRST_ROW_OUTPUT =
            "2026-01-04T09:00:00.000000Z\tacct-1\t1.0\t1\n";
    private static final String DAY_FOUR_OUTPUT = DAY_FOUR_FIRST_ROW_OUTPUT
            + "2026-01-04T09:10:00.000000Z\tacct-1\t3.0\t2\n"
            + "2026-01-04T09:20:00.000000Z\tacct-1\t7.0\t3\n";
    // Day four's first row, then one row per account on the next timestamp, each in a commit of
    // its own (commitDayFourBehindATie). Neither of the two collapses on the dedup keys, so the
    // range they commit is provably clean and a drain of it reads the raw WAL.
    private static final String DAY_FOUR_TIE_OUTPUT = DAY_FOUR_FIRST_ROW_OUTPUT
            + "2026-01-04T09:10:00.000000Z\tacct-1\t3.0\t2\n"
            + "2026-01-04T09:10:00.000000Z\tacct-2\t4.0\t1\n";
    // One commit per entry, and the last of them is the whole point: its rows are not in
    // timestamp order, every one of them sits above the frontier the commit before it left, and
    // two of them collide on the base's dedup keys.
    //
    // The collision is what routes the drain through the applied base rather than the raw WAL,
    // and the applied base's reader yields rows in timestamp order - so the view consumes the
    // commit with no out-of-order repair, and the default cadence seals no root over it. The raw
    // WAL under it still holds those rows in the order they arrived, which is what a later
    // restore's replay of the gap reads.
    private static final String[] O3_IN_THE_REPLAY_GAP = {
            "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
            "('2026-01-02T09:00:00.000000Z', 'acct-1', 4.0)",
            "('2026-01-03T09:00:00.000000Z', 'acct-1', 8.0), ('2026-01-03T09:10:00.000000Z', 'acct-1', 16.0), "
                    + "('2026-01-03T09:20:00.000000Z', 'acct-1', 32.0)",
            "('2026-01-03T09:50:00.000000Z', 'acct-1', 64.0), ('2026-01-03T09:50:00.000000Z', 'acct-1', 65.0), "
                    + "('2026-01-03T09:40:00.000000Z', 'acct-1', 128.0)"
    };
    private static final String O3_GAP_OUTPUT = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-03T09:00:00.000000Z\tacct-1\t8.0\t1
            2026-01-03T09:10:00.000000Z\tacct-1\t24.0\t2
            2026-01-03T09:20:00.000000Z\tacct-1\t56.0\t3
            2026-01-03T09:40:00.000000Z\tacct-1\t184.0\t4
            2026-01-03T09:50:00.000000Z\tacct-1\t249.0\t5
            """;
    // An in-order row in the anchor segment of O3_IN_THE_REPLAY_GAP's last commit, and the
    // view's rows once it has materialized that row on top of the gap.
    private static final String IN_ORDER_ROW_ABOVE_THE_O3_GAP = "('2026-01-03T10:00:00.000000Z', 'acct-1', 1.0)";
    private static final String O3_GAP_THEN_IN_ORDER_ROW_OUTPUT = O3_GAP_OUTPUT
            + "2026-01-03T10:00:00.000000Z\tacct-1\t250.0\t6\n";
    private static final String[] SIX_ROWS = {
            "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
            "('2026-01-01T09:10:00.000000Z', 'acct-2', 2.0)",
            "('2026-01-02T09:00:00.000000Z', 'acct-1', 4.0)",
            "('2026-01-02T09:10:00.000000Z', 'acct-1', 8.0)",
            "('2026-01-03T09:00:00.000000Z', 'acct-1', 16.0)",
            "('2026-01-03T09:10:00.000000Z', 'acct-2', 32.0)"
    };
    // One commit per entry. The first seals the only root the default cadence writes, and the second
    // lands on that root's own timestamp after the seal.
    private static final String[] TIED_ROWS = {
            "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
            "('2026-01-01T09:00:00.000000Z', 'acct-2', 2.0)",
            "('2026-01-02T09:00:00.000000Z', 'acct-1', 4.0)",
            "('2026-01-02T09:10:00.000000Z', 'acct-1', 8.0)"
    };
    private static final String TIED_ROWS_OUTPUT = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:00:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
            """;
    // The base the seed-root cases create their view over, in one commit. The seed sweep seals its
    // root on the last row.
    private static final String SEEDED_ROWS = "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0), "
            + "('2026-01-01T09:10:00.000000Z', 'acct-2', 2.0), "
            + "('2026-01-02T09:00:00.000000Z', 'acct-1', 4.0), "
            + "('2026-01-02T09:10:00.000000Z', 'acct-1', 8.0)";
    // A commit on the seed root's own timestamp, and what the view holds with it.
    private static final String SEED_ROOT_TIE = "('2026-01-02T09:10:00.000000Z', 'acct-1', 16.0)";
    private static final String SEED_ROOT_TIE_OUTPUT = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
            2026-01-02T09:10:00.000000Z\tacct-1\t28.0\t3
            """;
    // The base the splice-tie cases create their view over, in one commit: a row on each of three
    // days. The seed sweep seals its root on the third day's row.
    private static final String SPLICE_SEEDED_ROWS = "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0), "
            + "('2026-01-02T09:00:00.000000Z', 'acct-1', 2.0), "
            + "('2026-01-03T09:00:00.000000Z', 'acct-1', 4.0)";
    // A commit on that seed root's own timestamp, and what the view holds with it.
    private static final String SPLICE_ROOT_TIE = "('2026-01-03T09:00:00.000000Z', 'acct-2', 8.0)";
    private static final String SPLICE_ROOT_TIE_OUTPUT = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t2.0\t1
            2026-01-03T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-03T09:00:00.000000Z\tacct-2\t8.0\t1
            """;
    // A late row in the second day, a closed segment below the frontier, and what the view holds
    // with it.
    private static final String SPLICE_LATE_ROW = "('2026-01-02T10:00:00.000000Z', 'acct-1', 16.0)";
    private static final String SPLICE_LATE_ROW_OUTPUT = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t2.0\t1
            2026-01-02T10:00:00.000000Z\tacct-1\t18.0\t2
            2026-01-03T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-03T09:00:00.000000Z\tacct-2\t8.0\t1
            """;
    // The splice-tie cases over a bounded frame, which carries no anchor. An hour-wide RANGE frame
    // carries the late row into no other row, so a repair of it quoted the runtime frontier would
    // converge below the tie.
    private static final String SPLICE_RANGE_FRAME = "RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW";
    private static final String SPLICE_RANGE_ROWS_BELOW_THE_LATE_ROW = """
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0
            2026-01-02T09:00:00.000000Z\tacct-1\t2.0
            """;
    private static final String SPLICE_RANGE_ROWS_FROM_THE_LATE_ROW = """
            2026-01-02T10:00:00.000000Z\tacct-1\t18.0
            2026-01-03T09:00:00.000000Z\tacct-1\t4.0
            2026-01-03T09:00:00.000000Z\tacct-2\t8.0
            """;
    // A ROWS frame reaching one row back carries the late row into acct-1's next row, so two more
    // acct-1 rows on the second day would let a repair of it quoted the runtime frontier converge
    // on that day, below the tie.
    private static final String SPLICE_ROWS_FRAME = "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW";
    private static final String SPLICE_ROWS_SEEDED_ROWS = "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0), "
            + "('2026-01-02T09:00:00.000000Z', 'acct-1', 2.0), "
            + "('2026-01-02T11:00:00.000000Z', 'acct-1', 32.0), "
            + "('2026-01-02T12:00:00.000000Z', 'acct-1', 64.0), "
            + "('2026-01-03T09:00:00.000000Z', 'acct-1', 4.0)";
    private static final String SPLICE_ROWS_ROWS_BELOW_THE_LATE_ROW = """
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0
            2026-01-02T09:00:00.000000Z\tacct-1\t3.0
            """;
    private static final String SPLICE_ROWS_ROWS_FROM_THE_LATE_ROW = """
            2026-01-02T10:00:00.000000Z\tacct-1\t18.0
            2026-01-02T11:00:00.000000Z\tacct-1\t48.0
            2026-01-02T12:00:00.000000Z\tacct-1\t96.0
            2026-01-03T09:00:00.000000Z\tacct-1\t68.0
            2026-01-03T09:00:00.000000Z\tacct-2\t8.0
            """;
    // ANCHOR DAILY resets each account's accumulators at midnight.
    private static final String SIX_ROWS_OUTPUT = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
            2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
            2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
            """;
    // One row below the frontier the six above leave, and above the only root the default
    // cadence sealed - so the repair it triggers has a prefix under it the truncate can keep,
    // and rows over it to re-emit.
    private static final String CORRECTION_COMMIT =
            "INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T09:05:00.000000Z', 'acct-1', 64.0)";
    private static final String CORRECTED_OUTPUT = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:05:00.000000Z\tacct-1\t68.0\t2
            2026-01-02T09:10:00.000000Z\tacct-1\t76.0\t3
            2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
            2026-01-03T09:10:00.000000Z\tacct-2\t32.0\t1
            """;
    // One commit per entry, over a deduplicating base. The fourth carries a duplicate the dedup
    // keys collapse into its last row: the view's drain of the applied base sees one row, and a
    // restore's replay of the raw WAL above the first root feeds both, so the restore's own check
    // refuses it and the recovery falls back to the rebuild.
    private static final String[] COLLAPSED_DUPLICATE_ROWS = {
            "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
            "('2026-01-01T09:10:00.000000Z', 'acct-2', 2.0)",
            "('2026-01-02T09:00:00.000000Z', 'acct-1', 4.0)",
            "('2026-01-02T09:10:00.000000Z', 'acct-1', 7.0), ('2026-01-02T09:10:00.000000Z', 'acct-1', 8.0)",
            "('2026-01-03T09:00:00.000000Z', 'acct-1', 16.0)"
    };
    private static final String COLLAPSED_DUPLICATE_OUTPUT = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
            2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
            2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
            """;
    // What a rebuild from the applied base derives from COLLAPSED_DUPLICATE_ROWS once the base has
    // lost day one: the view's rows of that day go with it.
    private static final String COLLAPSED_DUPLICATE_RESTATED_OUTPUT = """
            created_at\taccount_id\tcumulative_sum\tcumulative_count
            2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
            2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
            2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
            """;
    // The errno the fault's failed WAL read reports: EIO, a read error that may clear on a retry.
    // Not a lost file, which an exhausted budget would re-derive the view from, and not a breach
    // of the view's memory limit, which invalidates at once.
    private static final int ERRNO_EIO = LiveViewMidDrainFault.ERRNO_EIO;
    // How a log line reports the WAL read the fault fails.
    private static final String EIO_READ_ERROR_RE = "error=io\\.questdb\\.cairo\\.CairoException: \\["
            + ERRNO_EIO
            + "] could not open read-only \\[file=[^\\]]*created_at\\.d";
    // The errno a failed open of the timeline reports: EMFILE, a fault a retry may get past.
    private static final int ERRNO_EMFILE = 24;
    private static final String RESTORED = "live view restored its runtime from the checkpoint timeline";
    private static final String RUNTIME_SET_ASIDE_REASON = ", reason=an out-of-order repair in its replay set the runtime aside]";
    // Logged by a running recovery whose restore met the full reader pool of the view's table.
    private static final String RESTORE_REFUSED_BY_A_FULL_VIEW_READER_POOL = "live view could not restore its runtime from the checkpoint timeline, "
            + "retrying [view=lv, cause=mid-drain refresh failure, error=io.questdb.cairo.EntryUnavailableException: [-1] table busy [reason="
            + AbstractMultiTenantPool.POOL_SIZE + "]";
    // Logged by a running recovery whose rebuild met the full reader pool of the view's table.
    private static final String REBUILD_REFUSED_BY_A_FULL_VIEW_READER_POOL = "live view window-state recompute failed "
            + "[view=lv, cause=mid-drain refresh failure, error=io.questdb.cairo.EntryUnavailableException: [-1] table busy [reason="
            + AbstractMultiTenantPool.POOL_SIZE + "]";
    // Logged by a whole-view rebuild that runs without the restatement guard.
    private static final String GUARD_STAND_DOWN = "live view rebuild from the applied base runs without the restatement guard";
    // Logged by the rebuild a deduplicating base's restore falls back to when its replay of the raw
    // WAL does not reproduce the view's durable output.
    private static final String DEDUP_RESTORE_MISMATCH_STAND_DOWN = GUARD_STAND_DOWN + " [view=lv, reason=dedup restore mismatch]";
    // Logged by a lead flush whose first write of the view's state file, the one that persists
    // the consumed watermark, fails. The flush then writes the rest of its state instead, and
    // leaves by exception when that write fails too.
    private static final String STATE_FILE_WRITE_FAILED = "could not advance live view consumed seqTxn after flush [view=lv, ";
    // Logged once per tier rebuild or empty-lead drain that takes back symbol ids a discarded
    // turn interned and no flush committed. Plain text, so it reads the same as a regex.
    private static final String SYMBOL_IDS_REWOUND = "live view rewound symbol ids no flush committed";
    // Logged by a flush that finds its lead's symbol ids out of step with the ids the view's
    // table committed, and serves the flushed rows from disk. Plain text, as above.
    private static final String SYMBOL_IDS_OUT_OF_STEP = "live view symbol ids are out of step with the committed symbols, serving flushed rows from disk";
    // Logged by a disk-subset publish that finds the same, and rebuilds the slot from disk.
    private static final String SYMBOL_IDS_OUT_OF_STEP_REBUILT = "live view symbol ids are out of step with the committed symbols, rebuilding the in-mem tier from disk";
    // Logged by a disk-subset publish whose apply left a block of the view's own WAL unapplied,
    // on the turn that takes the tier out of the read path. Plain text, as above.
    private static final String VIEW_BLOCK_PENDING = "live view apply left its own WAL pending, serving the view from disk";
    // Logged by a disk-subset publish that finds the published slot short of rows the table
    // holds under the turn's own, and rebuilds the slot from disk. Plain text, as above.
    private static final String TIER_TRAILS_REBUILT = "live view in-mem tier trails the view's table, rebuilding it from disk";
    // How many times the stuck-rebuild case re-drives the fault; far more than the budget below
    // allows, so only a turn that goes uncharged can keep the view running through all of them.
    private static final int STUCK_REBUILD_MAX_DRIVES = 16;
    // The flush-retry count the stuck cases set. It is below the charged turns the duration budget
    // below allows, so a view those turns invalidate shows the count played no part: a fault the
    // recovery answered without moving the view is charged to the duration budget alone.
    private static final int STUCK_REBUILD_RETRY_MAX = 3;
    // The flush-retry duration a fault the view cannot get past spends before the view invalidates.
    private static final long STUCK_REBUILD_RETRY_MAX_DURATION_MICROS = 4 * CLOCK_ADVANCE_MICROS;
    // The charged turns that duration allows, each at the retry deadline the one before it armed:
    // the first starts the clock, and the first one at or past a whole duration later exhausts it.
    private static final int STUCK_REBUILD_CHARGED_TURNS = refreshRetryTurnsUntilDurationExhausts(STUCK_REBUILD_RETRY_MAX_DURATION_MICROS);
    // How many turns in a row the transient mid-drain fault fails: twice the default count budget,
    // each at the retry deadline the one before it armed, and inside the default duration budget.
    private static final int TRANSIENT_FAULT_TURNS = 10;
    private static final int SMALL_ACCOUNT_SYMBOL_CAPACITY = 4;
    // A bounded ROWS frame partitioned by a single SYMBOL column: over an indexed account column,
    // an out-of-order repair seeks each account's dependency floor through the base index.
    private static final String BOUNDED_ROWS_WINDOW =
            "sum(amount) OVER (PARTITION BY account_id ORDER BY created_at ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)";
    // Sized for the eight accounts the indexed-account seed brings, so the six more the index
    // drop case adds take it past the 0.8 auto-scale threshold.
    private static final int INDEXED_ACCOUNT_SYMBOL_CAPACITY = 16;
    private static final String VIEW_ROWS_QUERY = "SELECT created_at, account_id, cumulative_sum, cumulative_count FROM lv";
    private static final LiveViewEventRecorder events = new LiveViewEventRecorder();

    @After
    public void resetClock() {
        events.stop();
        setCurrentMicros(-1);
    }

    @Before
    public void setUpClock() {
        setCurrentMicros(0);
        events.start();
    }

    @Test
    public void testABaseSchemaChangeRestoresTheRuntimeFromTheTimeline() throws Exception {
        assertMemoryLeak(() -> {
            // A deduplicating base, because its drain reads the applied base through the
            // compiled factory, and that is where a base metadata change surfaces as drift.
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(SIX_ROWS);
            Assert.assertEquals("the default cadence seals the first boundary only", 1, countSealedBoundaries("lv"));

            // A schema change the view survives, then a commit the base collapses into one row:
            // the collapse routes the drain through the applied base, whose reader the view's
            // compiled plan now predates.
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

            // The restore replayed the five rows above the first root, and nothing rebuilt.
            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=base table metadata change, .*replayedRows=5]");
            events.assertNotLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED);
            events.assertNotLogged(LiveViewEvent.RUNTIME_RESTORE_RETRYING, LiveViewEvent.RUNTIME_RESTORE_FAILED_REBUILDING);
            Assert.assertEquals(
                    "no whole-view rebuild may have run",
                    LiveViewRebuildRestatementGuard.ABSTAIN_NOT_EVALUATED,
                    guard.getAbstention()
            );
            final LiveViewInstance instance = instance("lv");
            assertRestoredInProcess(instance, 1);
            Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());

            // The commit that met the drift is materialized by the recompiled runtime, on top of
            // the day-three accumulation the restore put back.
            assertViewRows(SIX_ROWS_OUTPUT + "2026-01-03T10:00:00.000000Z\tacct-1\t80.0\t2\n");

            // The ladder the restore stood on is the one a restart reads, and it agrees.
            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertNoRefreshFaults("lv");
            assertViewRows(SIX_ROWS_OUTPUT + "2026-01-03T10:00:00.000000Z\tacct-1\t80.0\t2\n");
        });
    }

    @Test
    public void testABaseSymbolCapacityGrowthKeepsTheRuntime() throws Exception {
        assertMemoryLeak(() -> {
            // The drain above, through the applied base, over an account column sized for four
            // keys. The commit below brings the third and fourth account, which crosses the
            // auto-scale threshold, so its apply doubles the column's capacity and moves the base
            // metadata version with nothing else in the schema changed. The compiled plan depends
            // on none of it: the capacity rebuild keeps every symbol key, and the base reader
            // reopens its symbol map in place.
            createBaseWithAccountCapacity(SMALL_ACCOUNT_SYMBOL_CAPACITY);
            createView();
            insertAndRefresh(SIX_ROWS);
            Assert.assertEquals(SMALL_ACCOUNT_SYMBOL_CAPACITY, baseAccountSymbolCapacity());

            execute(CAPACITY_GROWING_COMMIT);
            drainWalQueue();
            Assert.assertEquals(
                    "the commit must have grown the base symbol capacity",
                    2 * SMALL_ACCOUNT_SYMBOL_CAPACITY,
                    baseAccountSymbolCapacity()
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }

            // No drift, so no fault, no recompile and no restore: the runtime that counted
            // day three keeps counting.
            assertNoRefreshFaults("lv");
            final LiveViewInstance instance = instance("lv");
            Assert.assertEquals("a capacity growth must not restore the runtime", 0, instance.getCheckpointRuntimeRestores());
            events.assertNotLogged("base table metadata change");
            assertViewRows(SIX_ROWS_OUTPUT + CAPACITY_GROWING_COMMIT_OUTPUT);
        });
    }

    @Test
    public void testABaseSymbolCapacityGrowthBesideASchemaChangeStillRestores() throws Exception {
        assertMemoryLeak(() -> {
            // The capacity growth above, in the same backlog as a schema change the view
            // survives. The growth must not hide the schema change: the plan is stale, so the
            // drift recovers it exactly as it does without the growth.
            createBaseWithAccountCapacity(SMALL_ACCOUNT_SYMBOL_CAPACITY);
            createView();
            insertAndRefresh(SIX_ROWS);

            execute("ALTER TABLE tx ADD COLUMN note INT");
            execute(CAPACITY_GROWING_COMMIT);
            drainWalQueue();
            Assert.assertEquals(
                    "the commit must have grown the base symbol capacity",
                    2 * SMALL_ACCOUNT_SYMBOL_CAPACITY,
                    baseAccountSymbolCapacity()
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }

            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=base table metadata change, .*replayedRows=5]");
            final LiveViewInstance instance = instance("lv");
            assertRestoredInProcess(instance, 1);
            Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
            assertViewRows(SIX_ROWS_OUTPUT + CAPACITY_GROWING_COMMIT_OUTPUT);
        });
    }

    @Test
    public void testABaseSymbolCapacityGrowthBesideAStructuralNoOpStillRestores() throws Exception {
        assertMemoryLeak(() -> {
            // The capacity growth beside a structural statement that leaves the metadata as it
            // was: the dedup keys the base already has, enabled again. Nothing but the capacity
            // differs in the metadata, yet the statement moved the column structure version,
            // which a capacity change never does, so the change is not capacity alone.
            createBaseWithAccountCapacity(SMALL_ACCOUNT_SYMBOL_CAPACITY);
            createView();
            insertAndRefresh(SIX_ROWS);

            final int columnStructureVersion;
            try (TableReader reader = getReader("tx")) {
                columnStructureVersion = reader.getTxFile().getColumnStructureVersion();
            }
            execute("ALTER TABLE tx DEDUP ENABLE UPSERT KEYS(created_at, account_id)");
            execute(CAPACITY_GROWING_COMMIT);
            drainWalQueue();
            try (TableReader reader = getReader("tx")) {
                Assert.assertNotEquals(
                        "the statement must have moved the column structure version",
                        columnStructureVersion,
                        reader.getTxFile().getColumnStructureVersion()
                );
            }
            Assert.assertEquals(
                    "the commit must have grown the base symbol capacity",
                    2 * SMALL_ACCOUNT_SYMBOL_CAPACITY,
                    baseAccountSymbolCapacity()
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }

            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=base table metadata change, .*replayedRows=5]");
            final LiveViewInstance instance = instance("lv");
            assertRestoredInProcess(instance, 1);
            Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
            assertViewRows(SIX_ROWS_OUTPUT + CAPACITY_GROWING_COMMIT_OUTPUT);
        });
    }

    @Test
    public void testABaseSymbolCapacityGrowthBesideASymbolCacheChangeStillRestores() throws Exception {
        assertMemoryLeak(() -> {
            // The capacity growth beside a change to the attribute that sits next to the capacity
            // on the same column. NOCACHE, like the growth, moves the metadata version and leaves
            // the column structure version alone, and the growth supplies the capacity change
            // the exemption asks for. So only the cache flag in the plan's metadata snapshot
            // tells this backlog from a capacity change alone, and it must keep it drift.
            createBaseWithAccountCapacity(SMALL_ACCOUNT_SYMBOL_CAPACITY);
            createView();
            insertAndRefresh(SIX_ROWS);

            final int columnStructureVersion = baseColumnStructureVersion();
            execute("ALTER TABLE tx ALTER COLUMN account_id NOCACHE");
            execute(CAPACITY_GROWING_COMMIT);
            drainWalQueue();
            Assert.assertEquals(
                    "NOCACHE must not have moved the column structure version",
                    columnStructureVersion,
                    baseColumnStructureVersion()
            );
            Assert.assertEquals(
                    "the commit must have grown the base symbol capacity",
                    2 * SMALL_ACCOUNT_SYMBOL_CAPACITY,
                    baseAccountSymbolCapacity()
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }

            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=base table metadata change, .*replayedRows=5]");
            final LiveViewInstance instance = instance("lv");
            assertRestoredInProcess(instance, 1);
            Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
            assertViewRows(SIX_ROWS_OUTPUT + CAPACITY_GROWING_COMMIT_OUTPUT);
        });
    }

    @Test
    public void testABaseSymbolCapacityGrowthBesideAnIndexDropStillRestores() throws Exception {
        assertMemoryLeak(() -> {
            // A bounded ROWS view partitioned by an indexed account column. An out-of-order
            // repair finds each account's dependency floor through the base index, opening the
            // base at the metadata version the view's plan compiled against. The index drop
            // below moves that version and leaves the column structure version alone, as a
            // capacity change does, and the commit after it grows the column's capacity. The
            // in-order drain reads the raw WAL, so neither reaches the plan until a late row
            // sends the repair to its indexed seek. A reader served there has no index on the
            // column and fails the seek on every retry until the view invalidates. The index
            // type in the plan's metadata snapshot keeps the backlog drift, so the view
            // recompiles over the unindexed column and restores its runtime instead.
            execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL CAPACITY " + INDEXED_ACCOUNT_SYMBOL_CAPACITY
                    + " INDEX, amount DOUBLE) TIMESTAMP(created_at) PARTITION BY DAY WAL");
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + indexedAccountSeed());
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS "
                    + "SELECT created_at, account_id, amount, " + BOUNDED_ROWS_WINDOW + " AS s FROM tx");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                final LiveViewInstance instance = instance("lv");
                Assert.assertTrue(
                        "the plan must seek the dependency floor through the account index",
                        instance.getCompiledPlan().getPageFrameFactory().isIndexedBackwardTimestampRangeSupported(1)
                );

                final int columnStructureVersion = baseColumnStructureVersion();
                execute("ALTER TABLE tx ALTER COLUMN account_id DROP INDEX");
                // Six new accounts, 14 in all, past 0.8 of the capacity, above the frontier.
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                        + "('2026-01-02T00:07:09.000000Z', 'acct-9', 1.0), "
                        + "('2026-01-02T00:07:10.000000Z', 'acct-10', 1.0), "
                        + "('2026-01-02T00:07:11.000000Z', 'acct-11', 1.0), "
                        + "('2026-01-02T00:07:12.000000Z', 'acct-12', 1.0), "
                        + "('2026-01-02T00:07:13.000000Z', 'acct-13', 1.0), "
                        + "('2026-01-02T00:07:14.000000Z', 'acct-14', 1.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                Assert.assertEquals(
                        "DROP INDEX must not have moved the column structure version",
                        columnStructureVersion,
                        baseColumnStructureVersion()
                );
                Assert.assertEquals(
                        "the commit must have grown the base symbol capacity",
                        2 * INDEXED_ACCOUNT_SYMBOL_CAPACITY,
                        baseAccountSymbolCapacity()
                );
                assertNoRefreshFaults("lv");
                Assert.assertEquals("the in-order drain must not have met the drift", 0, instance.getCheckpointRuntimeRestores());
                Assert.assertTrue(
                        "the plan compiled over the index must still be in place",
                        instance.getCompiledPlan().getPageFrameFactory().isIndexedBackwardTimestampRangeSupported(1)
                );

                // acct-1 between its 21st and 22nd rows, with 19 rows of its own above it.
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-02T00:03:25.000000Z', 'acct-1', 1000.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                Assert.assertFalse("the view must stay valid", instance.isInvalid());
                events.assertNotLogged("Not indexed");
                events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=base table metadata change, ");
                Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
                Assert.assertEquals("the drift must have restored the runtime", 1, instance.getCheckpointRuntimeRestores());
                Assert.assertFalse(
                        "the recompiled plan must no longer seek through the dropped index",
                        instance.getCompiledPlan().getPageFrameFactory().isIndexedBackwardTimestampRangeSupported(1)
                );
                assertBoundedRowsViewMatchesRecompute();

                // The recovered view keeps materializing.
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                        + "('2026-01-02T00:08:00.000000Z', 'acct-1', 7.0), "
                        + "('2026-01-02T00:08:00.000000Z', 'acct-9', 8.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals("no fault after the recovery", 1, instance.getRefreshFaultCount());
                assertBoundedRowsViewMatchesRecompute();
            }
        });
    }

    @Test
    public void testABaseMetadataRewriteWithNoChangeStillRestores() throws Exception {
        assertMemoryLeak(() -> {
            // A parameter set to the value it already has rewrites the base metadata and moves
            // its version with nothing in it changed. The capacity exemption asks for a capacity
            // that actually moved, so a version that moved with no visible change stays drift.
            createBaseWithAccountCapacity(SMALL_ACCOUNT_SYMBOL_CAPACITY);
            createView();
            insertAndRefresh(SIX_ROWS);

            final int maxUncommittedRows;
            final long metadataVersion;
            try (TableReader reader = getReader("tx")) {
                maxUncommittedRows = reader.getMetadata().getMaxUncommittedRows();
                metadataVersion = reader.getMetadataVersion();
            }
            execute("ALTER TABLE tx SET PARAM maxUncommittedRows = " + maxUncommittedRows);
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 30.0), "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            try (TableReader reader = getReader("tx")) {
                Assert.assertEquals("the parameter must be unchanged", maxUncommittedRows, reader.getMetadata().getMaxUncommittedRows());
                Assert.assertTrue("the rewrite must have moved the metadata version", reader.getMetadataVersion() > metadataVersion);
            }
            Assert.assertEquals(SMALL_ACCOUNT_SYMBOL_CAPACITY, baseAccountSymbolCapacity());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }

            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=base table metadata change, .*replayedRows=5]");
            final LiveViewInstance instance = instance("lv");
            assertRestoredInProcess(instance, 1);
            Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
            assertViewRows(SIX_ROWS_OUTPUT + "2026-01-03T10:00:00.000000Z\tacct-1\t80.0\t2\n");
        });
    }

    @Test
    public void testADriftWhoseRecoveryFailsLeavesTheDebtForTheNextTurn() throws Exception {
        final String[] baseDir = new String[1];
        final AtomicBoolean failTimelineOpen = new AtomicBoolean();
        final AtomicBoolean failBaseColumnOpen = new AtomicBoolean();
        final AtomicBoolean isErrnoPending = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                // Both faults report a missing file: one no retry gets past, so the failed restore
                // falls back to the rebuild at once.
                return isErrnoPending.compareAndSet(true, false) ? CairoException.ERRNO_FILE_DOES_NOT_EXIST : super.errno();
            }

            @Override
            public long openRO(LPSZ name) {
                // The rebuild's first read of a base partition column - its probe, which runs
                // before it wipes the runtime.
                if (failBaseColumnOpen.get()
                        && baseDir[0] != null
                        && Utf8s.containsAscii(name, baseDir[0])
                        && !Utf8s.containsAscii(name, "wal")
                        && Utf8s.endsWithAscii(name, ".d")) {
                    failBaseColumnOpen.set(false);
                    isErrnoPending.set(true);
                    return -1;
                }
                return super.openRO(name);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                // The restore's first open of the timeline, which maps its superblock.
                if (failTimelineOpen.get() && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TIMELINE_FILE_NAME)) {
                    failTimelineOpen.set(false);
                    isErrnoPending.set(true);
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            baseDir[0] = engine.verifyTableName("tx").getDirName();
            insertAndRefresh(SIX_ROWS);

            execute("ALTER TABLE tx ADD COLUMN note INT");
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 30.0), "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            // Both recoveries of the drift turn fail. The drift freed the factory before either
            // ran, and the rebuild's probe fails before its wipe, so neither recovery marks the
            // runtime it leaves behind: the drift itself has to. A later turn that drained
            // through that runtime would count acct-1's day three from nothing - 64.0 over one
            // row instead of 80.0 over two.
            failTimelineOpen.set(true);
            failBaseColumnOpen.set(true);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            Assert.assertFalse("the restore's timeline read must have been failed", failTimelineOpen.get());
            Assert.assertFalse("the rebuild's probe must have been failed", failBaseColumnOpen.get());
            assertViewRows(SIX_ROWS_OUTPUT + "2026-01-03T10:00:00.000000Z\tacct-1\t80.0\t2\n");

            events.assertLogged("live view could not restore its runtime from the checkpoint timeline");
            events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTE_FAILED);
            // The next turn's gate took the debt and restored, now that nothing fails.
            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=");
            final LiveViewInstance instance = instance("lv");
            assertRestoredInProcess(instance, 1);
            Assert.assertFalse(instance.isInvalid());
        });
    }

    @Test
    public void testAGateRestoreWhoseParkedRepairEndsTheTurn() throws Exception {
        // The same disposition reached from the running door. The gate every turn opens at once
        // the view owes its accumulators a recovery runs the same restore, over the same replay
        // gap, and parks the same repair - so it ends its turn the same way.
        //
        // Both recoveries of the failing turn have to fail for the debt to reach a turn of its
        // own: a restore that succeeded would settle it, and so would the rebuild behind it. The
        // failures are one-shot, so the gate turn that follows them runs against an intact tree.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(O3_IN_THE_REPLAY_GAP);
            assertViewRows(O3_GAP_OUTPUT);
            final LiveViewInstance instance = instance("lv");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Commits the collapse above left provably clean, so the view drains them through
                // the raw WAL and the fault can strike between two of them. The first goes in on
                // its own turn; the next two coalesce behind it and drain in one pass, which is
                // what puts the failure after a row this turn has already fed.
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:00:00.000000Z', 'acct-1', 1.0)");
                drainWalQueue();
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:10:00.000000Z', 'acct-1', 2.0)");
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:20:00.000000Z', 'acct-1', 4.0)");
                drainWalQueue();
                runOnePass(job);
                assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_FIRST_ROW_OUTPUT);

                fault.arm(1);
                fault.armTimelineOpen();
                fault.armAppliedScan();
                runOnePass(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertFalse("the recovery's restore must have been failed", fault.isTimelineOpenArmed());
                Assert.assertTrue("the recovery's rebuild must have been failed", fault.hasAppliedScanFired());
                Assert.assertTrue(
                        "the failed recovery must leave the window-state debt for the next turn",
                        instance.isWindowStateDirty()
                );
                Assert.assertNull("nothing may park while both recoveries fail", instance.getSuspendedRepair());
                Assert.assertEquals(
                        "the failed restore must have brought nothing back",
                        0,
                        instance.getCheckpointRuntimeRestores()
                );
                final long watermarkBeforeTheGate = instance.getLastProcessedSeqTxn();

                // The gate turn. Its restore runs now that nothing fails, meets the same
                // out-of-order commit in the replay gap, and parks the repair it hands off to.
                runOnePass(job);
                Assert.assertNotNull(
                        "the gate's restore must leave the repair it handed off to parked on the view",
                        instance.getSuspendedRepair()
                );
                events.assertLoggedRE(LiveViewEvent.O3_REPLAY, "\\[view=lv, lateRowTs=");
                events.assertLoggedRE(LiveViewEvent.O3_REPAIR_YIELDED, "\\[view=lv, turns=1,");
                Assert.assertEquals(
                        "the repair must have come out of the gate's own in-process restore",
                        1,
                        instance.getCheckpointRuntimeRestores()
                );
                Assert.assertEquals(
                        "the parked repair owns the runtime, so the gate must not have let the drain run",
                        watermarkBeforeTheGate,
                        instance.getLastProcessedSeqTxn()
                );
                Assert.assertTrue(
                        "the debt belongs to the repair until it finishes",
                        instance.isWindowStateDirty()
                );
                assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_FIRST_ROW_OUTPUT);

                driveRefreshToQuiescence(job);
            }

            // The repair finishes across the turns after it and the view converges on every row,
            // the three commits the fault interrupted included.
            Assert.assertNull(instance.getSuspendedRepair());
            Assert.assertFalse(instance.isWindowStateDirty());
            Assert.assertFalse(instance.isInvalid());
            Assert.assertEquals("the injected mid-drain failure is the one fault", 1, instance.getRefreshFaultCount());
            assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_OUTPUT);
        });
    }

    @Test
    public void testAMidDrainRestoreWhoseParkedRepairMeetsAnExhaustedBudgetIsDiscarded() throws Exception {
        // The running door once more, reached from the failing turn itself: its recovery's
        // restore runs, meets the same out-of-order commit in the replay gap and parks the repair
        // it hands off to. The recovery does not settle the fault, so the turn charges the
        // flush-retry budget for it - the duration budget, since the restore left the view in
        // front of the commits the fault stopped. An earlier fault, before the turn fed a row,
        // started the streak, and the failing turn runs at that fault's retry deadline, past a
        // duration budget of 1us, so the budget runs out on this very turn. The fault reads as a
        // lost base WAL segment, so the exhausted budget re-derives the view from the applied
        // base. That re-derive rebuilds the runtime the parked repair stands in and rewrites the
        // output its replacement stands over, so the repair must be gone before it runs, and
        // nothing may resume it afterwards.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS, 1);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            fault.reportReadErrno(CairoException.ERRNO_FILE_DOES_NOT_EXIST);
            insertAndRefresh(O3_IN_THE_REPLAY_GAP);
            assertViewRows(O3_GAP_OUTPUT);
            final LiveViewInstance instance = instance("lv");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // As in the gate case: the first commit drains on its own turn, and the next two
                // coalesce behind it so the fault strikes after this turn has fed a row.
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:00:00.000000Z', 'acct-1', 1.0)");
                drainWalQueue();
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:10:00.000000Z', 'acct-1', 2.0)");
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:20:00.000000Z', 'acct-1', 4.0)");
                drainWalQueue();
                runOnePass(job);
                assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_FIRST_ROW_OUTPUT);

                // The fault that starts the streak fails the pass's first read, so the turn feeds
                // nothing and recovers nothing. The fault that starts a streak never exhausts the
                // duration budget, so the view stays valid and backs off.
                fault.arm(0);
                runOnePass(job);
                Assert.assertTrue("the streak's first segment read must have been failed", fault.hasFired());
                final long streakStartUs = currentMicros;
                Assert.assertEquals("the first fault starts the streak", streakStartUs, instance.getFlushRetryStartUs());
                Assert.assertEquals("the first fault is charged to the count", 1, instance.getFlushRetryCount());
                Assert.assertEquals("a fault before the turn fed a row restores nothing", 0, instance.getCheckpointRuntimeRestores());
                Assert.assertFalse("the fault that starts the streak must not exhaust the duration budget", instance.isInvalid());

                fault.arm(1);
                runOnePass(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertTrue(
                        "the failing turn must run past the duration budget the streak started",
                        currentMicros - streakStartUs >= engine.getConfiguration().getLiveViewFlushRetryMaxDurationMicros()
                );
                events.assertLoggedRE(LiveViewEvent.O3_REPAIR_YIELDED, "\\[view=lv, turns=1,");
                events.assertLogged(LiveViewEvent.REDERIVED_AFTER_WAL_LOSS, "[view=lv");
                Assert.assertEquals(
                        "the repair must have come out of the failing turn's own in-process restore",
                        1,
                        instance.getCheckpointRuntimeRestores()
                );
                Assert.assertNull("the re-derive must not leave the restore's repair parked", instance.getSuspendedRepair());
                Assert.assertFalse("the re-derive recovered the view", instance.isInvalid());
                Assert.assertEquals("the re-derive zeroes the streak it ended", 0, instance.getFlushRetryCount());

                driveRefreshToQuiescence(job);
            }

            Assert.assertNull(instance.getSuspendedRepair());
            Assert.assertFalse(instance.isWindowStateDirty());
            Assert.assertFalse(instance.isInvalid());
            Assert.assertEquals("the streak's first fault and the mid-drain failure are the two faults", 2, instance.getRefreshFaultCount());
            assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_OUTPUT);
        });
    }

    @Test
    public void testARestartRestoreWhoseResumeAnchorFailsRecoversBeforeTheDrain() throws Exception {
        // A restart's replay meets a commit that is out of order within itself in the gap above
        // its root, and hands off to the out-of-order repair. The repair resumes from the anchor
        // root nearest the late row: it marks the window-state debt, sets the runtime aside and
        // restores that root. The anchor's restore fails here on a root file that is gone - a
        // failure no retry gets past, unlike EMFILE or EIO, which the repair hands to the
        // flush-retry accounting instead - and the repair absorbs the failure, retires the
        // timeline and returns with the debt still standing, so the restore returns normally over
        // a runtime short of the late commit's rows. The restart must leave that debt standing:
        // the same turn's gate then rebuilds the view before anything drains. A restart that
        // settled the debt on every return drained the next commit through the runtime the repair
        // gave up on, and committed acct-1's 10:00 row as 57.0 / 4 rather than 250.0 / 6.
        final AtomicBoolean isAnchorRestoreFaultArmed = new AtomicBoolean();
        final AtomicBoolean hasAnchorRestoreFaultFired = new AtomicBoolean();
        final AtomicBoolean isErrnoPending = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                return isErrnoPending.compareAndSet(true, false) ? CairoException.ERRNO_FILE_DOES_NOT_EXIST : super.errno();
            }

            @Override
            public long openRO(LPSZ name) {
                return isFailedAnchorRestoreOpen(name) ? -1 : super.openRO(name);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                return isFailedAnchorRestoreOpen(name) ? -1 : super.openRW(name, opts);
            }

            // Fails the first open under the view's checkpoint directory that the anchor's
            // restore makes once armed, reporting a missing file.
            private boolean isFailedAnchorRestoreOpen(LPSZ name) {
                if (isAnchorRestoreFaultArmed.get()
                        && Utf8s.containsAscii(name, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME)
                        && isOnStack("restoreAnchorRoot")
                        && isAnchorRestoreFaultArmed.compareAndSet(true, false)) {
                    hasAnchorRestoreFaultFired.set(true);
                    isErrnoPending.set(true);
                    return true;
                }
                return false;
            }
        };
        assertMemoryLeak(ff, () -> {
            commitOutOfOrderAboveTheAnchorRoot();
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + IN_ORDER_ROW_ABOVE_THE_O3_GAP);
            drainWalQueue();

            shutdown();
            engine.buildViewGraphs();
            isAnchorRestoreFaultArmed.set(true);
            final LiveViewInstance instance = instance("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                runOnePass(job);
                Assert.assertTrue("the anchor's restore must have been failed", hasAnchorRestoreFaultFired.get());
                driveRefreshToQuiescence(job);
            }

            assertViewRowsMatchRecompute(O3_GAP_THEN_IN_ORDER_ROW_OUTPUT);
            Assert.assertFalse(instance.isInvalid());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse(instance.isWindowStateDirty());
            assertNoRefreshFaults("lv");
            events.assertLogged(LiveViewEvent.O3_REPLAY, "resumeFromAnchor=true");
            events.assertLogged(LiveViewEvent.O3_RESUME_ANCHOR_RESTORE_FAILED, "[view=lv");
            // The debt the repair left had the restart's own turn recover the view before its
            // drain.
            events.assertLogged(LiveViewEvent.RUNTIME_RESTORE_DECLINED_REBUILDING, "[view=lv, cause=mid-drain refresh failure, reason=timeline is absent]");

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isInvalid());
            assertNoRefreshFaults("lv");
            assertViewRowsMatchRecompute(O3_GAP_THEN_IN_ORDER_ROW_OUTPUT);
        });
    }

    @Test
    public void testARestartRestoreRetriedAtTheGateWhoseResumeAnchorFailsRebuildsBeforeTheDrain() throws Exception {
        // The restart's restore fails on one EMFILE opening the timeline, a fault a retry may get
        // past, so the restart leaves the window-state debt and the next turn's gate retries the
        // restore in place. That retry replays the commit that is out of order within itself and
        // hands off to the out-of-order repair, which resumes from the anchor root: it marks the
        // debt, sets the runtime aside and restores that root. The anchor's restore fails once
        // here on a root file that is gone, which no retry gets past, and the repair absorbs the
        // failure, retires the timeline and returns with the debt standing, so the restore returns
        // normally over a runtime short of the unsorted commit's rows. The gate's restore must
        // leave that debt standing and fall back to the whole-view rebuild, as the restart's own
        // attempt does through its gate. A restore that settled the debt on every return let the
        // drain commit acct-1's 10:00 row through the runtime the repair gave up on, as 57.0 / 4
        // rather than 250.0 / 6.
        final AtomicBoolean isRestartFaultArmed = new AtomicBoolean();
        final AtomicBoolean hasRestartFaultFired = new AtomicBoolean();
        final AtomicBoolean isAnchorFaultArmed = new AtomicBoolean();
        final AtomicBoolean hasAnchorFaultFired = new AtomicBoolean();
        final FilesFacade ff = newRestartThenGateAnchorRestoreFault(
                isRestartFaultArmed,
                hasRestartFaultFired,
                isAnchorFaultArmed,
                hasAnchorFaultFired,
                CairoException.ERRNO_FILE_DOES_NOT_EXIST
        );
        assertMemoryLeak(ff, () -> {
            commitOutOfOrderAboveTheAnchorRoot();
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + IN_ORDER_ROW_ABOVE_THE_O3_GAP);
            drainWalQueue();

            shutdown();
            engine.buildViewGraphs();
            isRestartFaultArmed.set(true);
            isAnchorFaultArmed.set(true);
            final LiveViewInstance instance = instance("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                runOnePass(job);
                Assert.assertTrue("the restart's restore must have been failed", hasRestartFaultFired.get());
                Assert.assertFalse("the restart's restore must not have reached the anchor", hasAnchorFaultFired.get());
                Assert.assertTrue("the failed restart must leave the window-state debt", instance.isWindowStateDirty());
                driveRefreshToQuiescence(job);
            }

            Assert.assertTrue("the gate's restore must have failed the anchor's restore", hasAnchorFaultFired.get());
            assertViewRowsMatchRecompute(O3_GAP_THEN_IN_ORDER_ROW_OUTPUT);
            Assert.assertFalse(instance.isInvalid());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse(instance.isWindowStateDirty());
            Assert.assertEquals("the restart's restore fault is the one fault", 1, instance.getRefreshFaultCount());
            events.assertLogged(LiveViewEvent.TIMELINE_RESTORE_RETRYING, "[view=lv");
            events.assertLogged(LiveViewEvent.O3_REPLAY, "resumeFromAnchor=true");
            events.assertLogged(LiveViewEvent.O3_RESUME_ANCHOR_RESTORE_FAILED, "[view=lv");
            events.assertLogged(LiveViewEvent.RUNTIME_RESTORE_DECLINED_REBUILDING, "[view=lv, cause=" + "mid-drain refresh failure" + RUNTIME_SET_ASIDE_REASON);
            events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=mid-drain refresh failure]");

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isInvalid());
            assertNoRefreshFaults("lv");
            assertViewRowsMatchRecompute(O3_GAP_THEN_IN_ORDER_ROW_OUTPUT);
        });
    }

    @Test
    public void testARestartRestoreRetriedAtTheGateWhoseResumeAnchorFaultsOnceRetriesTheRestoreInPlace() throws Exception {
        // testARestartRestoreRetriedAtTheGateWhoseResumeAnchorFailsRebuildsBeforeTheDrain with the
        // anchor's restore failing on EMFILE, a fault a retry may get past, rather than on a root
        // file that is gone. The repair keeps the timeline, leaves the window-state debt and throws
        // the fault, which fails the gate's restore as a fault a retry may get past: the gate
        // hands it to the flush-retry accounting rather than falling back to the whole-view
        // rebuild, and the gate of the turn after the back-off restores in place, its repair
        // resuming from the same anchor.
        final AtomicBoolean isRestartFaultArmed = new AtomicBoolean();
        final AtomicBoolean hasRestartFaultFired = new AtomicBoolean();
        final AtomicBoolean isAnchorFaultArmed = new AtomicBoolean();
        final AtomicBoolean hasAnchorFaultFired = new AtomicBoolean();
        final FilesFacade ff = newRestartThenGateAnchorRestoreFault(
                isRestartFaultArmed,
                hasRestartFaultFired,
                isAnchorFaultArmed,
                hasAnchorFaultFired,
                ERRNO_EMFILE
        );
        assertMemoryLeak(ff, () -> {
            commitOutOfOrderAboveTheAnchorRoot();
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + IN_ORDER_ROW_ABOVE_THE_O3_GAP);
            drainWalQueue();

            shutdown();
            engine.buildViewGraphs();
            isRestartFaultArmed.set(true);
            isAnchorFaultArmed.set(true);
            final LiveViewInstance instance = instance("lv");
            final long resetsBefore = instance.getCheckpointTimelineResets();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                runOnePass(job);
                Assert.assertTrue("the restart's restore must have been failed", hasRestartFaultFired.get());
                Assert.assertFalse("the restart's restore must not have reached the anchor", hasAnchorFaultFired.get());
                Assert.assertTrue("the failed restart must leave the window-state debt", instance.isWindowStateDirty());
                driveRefreshToQuiescence(job);
            }

            Assert.assertTrue("the gate's restore must have failed the anchor's restore", hasAnchorFaultFired.get());
            assertViewRowsMatchRecompute(O3_GAP_THEN_IN_ORDER_ROW_OUTPUT);
            Assert.assertFalse(instance.isInvalid());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse(instance.isWindowStateDirty());
            Assert.assertEquals("the restart's and the anchor's are the two faults", 2, instance.getRefreshFaultCount());
            Assert.assertEquals("a fault a retry gets past must not retire the timeline", resetsBefore, instance.getCheckpointTimelineResets());
            Assert.assertEquals("no whole-view rebuild may have been asked for", 0, instance.getCheckpointRebuildAttempts());
            Assert.assertEquals("the gate's retry must have restored in place", 1, instance.getCheckpointRuntimeRestores());
            events.assertLogged(LiveViewEvent.TIMELINE_RESTORE_RETRYING, "[view=lv");
            events.assertLogged(LiveViewEvent.O3_REPLAY, "resumeFromAnchor=true");
            events.assertLogged(LiveViewEvent.O3_RESUME_ANCHOR_RESTORE_RETRYING, "[view=lv");
            events.assertLogged(LiveViewEvent.RUNTIME_RESTORE_RETRYING, "[view=lv, "
                    + "cause=mid-drain refresh failure");
            // The retry's replay hands off to the repair again, which resumes from the same anchor.
            events.assertLogged(LiveViewEvent.O3_RESUME_REPLAY_COMPLETED, "[view=lv");
            events.assertNotLogged(LiveViewEvent.RUNTIME_RESTORE_DECLINED_REBUILDING, RUNTIME_SET_ASIDE_REASON);
            events.assertNotLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED);

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isInvalid());
            assertNoRefreshFaults("lv");
            assertViewRowsMatchRecompute(O3_GAP_THEN_IN_ORDER_ROW_OUTPUT);
        });
    }

    @Test
    public void testAMidDrainRestoreWhoseResumeAnchorFailsRebuildsBeforeTheDrain() throws Exception {
        // A drain fails after it fed a row, and the running recovery restores the runtime from the
        // timeline. The restore's replay hands off to the out-of-order repair, which resumes from
        // the anchor root: it marks the window-state debt, sets the runtime aside and restores that
        // root. The anchor's restore fails once here on a root file that is gone, which no retry
        // gets past, and the repair absorbs the failure, retires the timeline and returns with the
        // debt standing, so the restore returns normally over a runtime short of the unsorted
        // commit's rows. The recovery must leave that debt standing
        // and fall back to the whole-view rebuild. A restore that settled the debt on every return
        // let the next turn's drain commit acct-1's 10:00 row through the runtime the repair gave
        // up on, as 57.0 / 4 rather than 250.0 / 6.
        final AtomicReference<String> baseDir = new AtomicReference<>();
        final AtomicBoolean isDrainFaultArmed = new AtomicBoolean();
        final AtomicBoolean hasDrainFaultFired = new AtomicBoolean();
        final AtomicBoolean isAnchorFaultArmed = new AtomicBoolean();
        final AtomicBoolean hasAnchorFaultFired = new AtomicBoolean();
        final AtomicBoolean isErrnoPending = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                return isErrnoPending.compareAndSet(true, false) ? CairoException.ERRNO_FILE_DOES_NOT_EXIST : super.errno();
            }

            @Override
            public long openRO(LPSZ name) {
                return isFailedDayFourAmountRead(name, baseDir, isDrainFaultArmed, hasDrainFaultFired)
                        || isFailedAnchorRestoreOpen(name) ? -1 : super.openRO(name);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                return isFailedAnchorRestoreOpen(name) ? -1 : super.openRW(name, opts);
            }

            // Fails the first open under the view's checkpoint directory that a running
            // restore's anchor restore makes once armed, reporting a missing file.
            private boolean isFailedAnchorRestoreOpen(LPSZ name) {
                if (isAnchorFaultArmed.get()
                        && Utf8s.containsAscii(name, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME)
                        && isOnStack("restoreAnchorRoot")
                        && isOnStack("tryRestoreRuntimeFromTimeline")
                        && isAnchorFaultArmed.compareAndSet(true, false)) {
                    hasAnchorFaultFired.set(true);
                    isErrnoPending.set(true);
                    return true;
                }
                return false;
            }
        };
        assertMemoryLeak(ff, () -> {
            commitOutOfOrderAboveTheAnchorRoot();
            baseDir.set(engine.verifyTableName("tx").getDirName());
            // The in-order row behind a duplicate the base collapses, which routes the drain
            // through the applied base, and a row in the next day, whose read fails.
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 30.0), " + IN_ORDER_ROW_ABOVE_THE_O3_GAP);
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:00:00.000000Z', 'acct-1', 2.0)");
            drainWalQueue();

            isDrainFaultArmed.set(true);
            isAnchorFaultArmed.set(true);
            final LiveViewInstance instance = instance("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                runOnePass(job);
                Assert.assertTrue("the drain's read of the fourth day must have been failed", hasDrainFaultFired.get());
                Assert.assertTrue("the recovery's restore must have failed the anchor's restore", hasAnchorFaultFired.get());
                driveRefreshToQuiescence(job);
            }

            final String expectedRows = O3_GAP_THEN_IN_ORDER_ROW_OUTPUT
                    + "2026-01-04T09:00:00.000000Z\tacct-1\t2.0\t1\n";
            assertViewRowsMatchRecompute(expectedRows);
            Assert.assertFalse(instance.isInvalid());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse(instance.isWindowStateDirty());
            Assert.assertEquals("the drain's read is the one fault", 1, instance.getRefreshFaultCount());
            events.assertLogged(LiveViewEvent.O3_REPLAY, "resumeFromAnchor=true");
            events.assertLogged(LiveViewEvent.O3_RESUME_ANCHOR_RESTORE_FAILED, "[view=lv");
            events.assertLogged(LiveViewEvent.RUNTIME_RESTORE_DECLINED_REBUILDING, "[view=lv, cause=" + "mid-drain refresh failure" + RUNTIME_SET_ASIDE_REASON);
            events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=mid-drain refresh failure]");

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isInvalid());
            assertNoRefreshFaults("lv");
            assertViewRowsMatchRecompute(expectedRows);
        });
    }

    @Test
    public void testAMidDrainRestoreWhoseResumeAnchorRepairCommitsKeepsTheViewRunningOverABaseThatLostADay() throws Exception {
        // testAMidDrainRestoreWhoseResumeAnchorFailsRebuildsBeforeTheDrain over a base that lost the
        // view's oldest day, with the anchor's restore going through. The repair the recovery's
        // restore hands off to marks the window-state debt as it sets the runtime aside, restores
        // the anchor root and commits its replacement, which settles the debt. The runtime then
        // stands where the view's durable output does, and the restore must report it restored. A
        // restore that declined because a step inside it marked the debt, whether or not a commit
        // settled it since, would fall back to the whole-view rebuild, which the restatement guard
        // refuses over the lost day: the view would stop on a fault the recovery already got past.
        final AtomicReference<String> baseDir = new AtomicReference<>();
        final AtomicBoolean isDrainFaultArmed = new AtomicBoolean();
        final AtomicBoolean hasDrainFaultFired = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                return isFailedDayFourAmountRead(name, baseDir, isDrainFaultArmed, hasDrainFaultFired) ? -1 : super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            commitOutOfOrderAboveTheAnchorRoot();
            baseDir.set(engine.verifyTableName("tx").getDirName());
            // The view walks past the DROP PARTITION and keeps the day's rows. A whole-view
            // rebuild from here would drop them, and the guard would refuse it.
            execute("ALTER TABLE tx DROP PARTITION LIST '2026-01-01'");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            // As in testAMidDrainRestoreWhoseResumeAnchorFailsRebuildsBeforeTheDrain: a duplicate
            // the base collapses routes the drain through the applied base, whose read of the
            // next day fails.
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                    + "('2026-01-03T10:00:00.000000Z', 'acct-1', 30.0), " + IN_ORDER_ROW_ABOVE_THE_O3_GAP);
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:00:00.000000Z', 'acct-1', 2.0)");
            drainWalQueue();

            isDrainFaultArmed.set(true);
            final LiveViewInstance instance = instance("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                runOnePass(job);
                Assert.assertTrue("the drain's read of the fourth day must have been failed", hasDrainFaultFired.get());
                driveRefreshToQuiescence(job);
            }

            // The lost day stays in the view.
            final String expectedRows = O3_GAP_THEN_IN_ORDER_ROW_OUTPUT
                    + "2026-01-04T09:00:00.000000Z\tacct-1\t2.0\t1\n";
            assertViewRows(expectedRows);
            Assert.assertFalse(instance.isInvalid());
            Assert.assertFalse("a restore whose repair committed must not stop the view", instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse(instance.isWindowStateDirty());
            Assert.assertEquals("the drain's read is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
            events.assertLogged(LiveViewEvent.O3_REPLAY, "resumeFromAnchor=true");
            events.assertNotLogged(LiveViewEvent.O3_RESUME_ANCHOR_RESTORE_RETRYING, LiveViewEvent.O3_RESUME_ANCHOR_KEYED_RESTORE_FAILED, LiveViewEvent.O3_RESUME_ANCHOR_RESTORE_FAILED);
            events.assertNotLogged(LiveViewEvent.RUNTIME_RESTORE_DECLINED_REBUILDING, RUNTIME_SET_ASIDE_REASON);
            events.assertNotLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED);
            events.assertNotLogged(LiveViewEvent.REBUILD_REFUSED);

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isInvalid());
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertNoRefreshFaults("lv");
            assertViewRows(expectedRows);
        });
    }

    @Test
    public void testAGateRebuildThatFailsAfterItsCommitRecoversBeforeTheDrain() throws Exception {
        // testAGateRestoreWhoseRepairFailsAfterItsCommitRecoversBeforeTheDrain, with the gate's
        // restore failing once more, on the missing timeline file, so the gate falls back to the
        // whole-view rebuild. The rebuild recomputes the view up to the base's applied head and
        // commits there, day four's two rows at 09:10 included, which settles the window-state
        // debt, and then finds the reader pool of the view's table full. The failed rebuild must
        // leave the debt standing as well, or the next turn drains the two rows a second time.
        assertAGateRecoveryThatFailsAfterItsCommitRecoversBeforeTheDrain(true);
    }

    @Test
    public void testAGateRestoreWhoseRepairFailsAfterItsCommitRecoversBeforeTheDrain() throws Exception {
        // The gate's restore of testAGateRestoreWhoseParkedRepairEndsTheTurn, with a repair that
        // finishes on its turn rather than parking. The restore's replay meets the commit that is
        // out of order within itself and hands off to the out-of-order repair, which recomputes
        // the view up to the base's applied head and commits its replacement there, day four's
        // two rows at 09:10 included. The commit settles the window-state debt. Right after it,
        // the repair finds the reader pool of the view's table full, and the restore rethrows the
        // refusal as a fault a retry may get past. The runtime then stands at the applied head,
        // while the view's watermarks still stand below the two rows. The failed recovery must
        // leave the debt standing, so the next turn recovers again before it drains. A recovery
        // that left the debt settled had that turn drain the two rows from the raw WAL a second
        // time - they tie the frontier the repair left, which the drain's strict out-of-order
        // check lets through - and the view held acct-1's 09:10 row as 5.0 / 3 as well.
        assertAGateRecoveryThatFailsAfterItsCommitRecoversBeforeTheDrain(false);
    }

    @Test
    public void testARestartRestoreRetriedAtTheGateWhoseRepairFailsAfterItsCommitRecoversBeforeTheDrain() throws Exception {
        // testAGateRestoreWhoseRepairFailsAfterItsCommitRecoversBeforeTheDrain, with the debt
        // left by a restart rather than by a failing turn whose two recoveries both fail. The
        // restart's restore fails on one EMFILE opening the timeline, which leaves the debt, and
        // the next turn's gate retries the restore in place. Its repair commits day four's two
        // rows at 09:10, the commits the view had not consumed before the restart, and then finds
        // the reader pool of the view's table full.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(O3_IN_THE_REPLAY_GAP);
            assertViewRows(O3_GAP_OUTPUT);
            commitDayFourBehindATie();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                runOnePass(job);
            }
            assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_FIRST_ROW_OUTPUT);

            shutdown();
            engine.buildViewGraphs();
            fault.armTimelineOpen(ERRNO_EMFILE);
            final LiveViewInstance instance = instance("lv");
            final boolean isDebtLeftByTheGate;
            try (ViewReaderRefusal refusal = new ViewReaderRefusal(instance.getLiveViewToken(), "tryRestoreRuntimeFromTimeline")) {
                engine.setPoolListener(refusal);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    job.setHooksForTest(refusal);
                    refusal.arm();
                    runOnePass(job);
                    Assert.assertFalse("the restart's restore must have been failed", fault.isTimelineOpenArmed());
                    Assert.assertEquals("the restart's restore must not have reached the repair", 0, refusal.getRefusals());
                    Assert.assertTrue("the failed restart must leave the window-state debt", instance.isWindowStateDirty());
                    final long watermarkBeforeTheGate = instance.getLastProcessedSeqTxn();

                    runOnePass(job);
                    Assert.assertEquals("the full pool must have refused one read", 1, refusal.getRefusals());
                    Assert.assertTrue(
                            "the pool must have refused the repair of the gate's restore, after its commit",
                            refusal.isRefusedAfterTheCommit()
                    );
                    Assert.assertEquals(
                            "the failed repair must not have moved the view's watermark",
                            watermarkBeforeTheGate,
                            instance.getLastProcessedSeqTxn()
                    );
                    isDebtLeftByTheGate = instance.isWindowStateDirty();

                    driveRefreshToQuiescence(job);
                } finally {
                    engine.setPoolListener(null);
                }
            }

            assertViewRowsMatchRecompute(O3_GAP_OUTPUT + DAY_FOUR_TIE_OUTPUT);
            Assert.assertTrue("the gate's failed recovery must leave the window-state debt standing", isDebtLeftByTheGate);
            Assert.assertFalse(instance.isInvalid());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse(instance.isWindowStateDirty());
            Assert.assertEquals("the restart's restore fault and the refusal are the two faults", 2, instance.getRefreshFaultCount());
            events.assertLogged(LiveViewEvent.TIMELINE_RESTORE_RETRYING, "[view=lv");
            events.assertLogged(RESTORE_REFUSED_BY_A_FULL_VIEW_READER_POOL);
            events.assertNotLogged(LiveViewEvent.ROW_COUNT_MISMATCH_TIMELINE_RETIRED);

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isInvalid());
            assertNoRefreshFaults("lv");
            assertViewRowsMatchRecompute(O3_GAP_OUTPUT + DAY_FOUR_TIE_OUTPUT);
        });
    }

    @Test
    public void testARestartRestoreWhoseParkedRepairEndsTheTurn() throws Exception {
        // A restore's replay walks the base WAL above the root it came back on, and that WAL is
        // raw: a commit whose own rows are not in timestamp order corrupts the accumulators if it
        // is fed in WAL order, so the replay hands off to the out-of-order repair. A localized
        // repair there parks on the refresh turn's budget like any other, and it owns the runtime
        // from that point - so the turn has to end on it. The drain below it would otherwise feed
        // rows through accumulators the parked replay is standing half-way through.
        //
        // The base deduplicates, which is what puts such a commit in the gap at all. Its drain
        // reads the applied base, whose reader yields rows in timestamp order, so a commit that is
        // out of order only within itself and entirely above the frontier is consumed with no
        // repair and no root sealed over it. The raw WAL under it still holds the rows unsorted.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(O3_IN_THE_REPLAY_GAP);
            Assert.assertEquals("the default cadence seals the first boundary only", 1, countSealedBoundaries("lv"));
            assertViewRows(O3_GAP_OUTPUT);
            final long gapWatermark = instance("lv").getLastProcessedSeqTxn();

            // One commit the view does not consume, so the drain the check suppresses has work of
            // its own waiting behind it.
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:00:00.000000Z', 'acct-1', 1.0)");
            drainWalQueue();

            shutdown();
            engine.buildViewGraphs();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                runOnePass(job);
                final LiveViewInstance instance = instance("lv");
                Assert.assertNotNull(
                        "the restart restore must leave the repair it handed off to parked on the view",
                        instance.getSuspendedRepair()
                );
                events.assertLoggedRE(LiveViewEvent.O3_REPLAY, "\\[view=lv, lateRowTs=");
                events.assertLoggedRE(LiveViewEvent.O3_REPAIR_YIELDED, "\\[view=lv, turns=1,");
                // Nothing below the check ran: the watermark still names the commit the restart
                // read off disk, and the commit waiting above it is not in the view.
                Assert.assertEquals(
                        "the parked repair owns the runtime, so the turn must not have drained over it",
                        gapWatermark,
                        instance.getLastProcessedSeqTxn()
                );
                Assert.assertEquals("a park is not a fault", 0, instance.getRefreshFaultCount());
                Assert.assertEquals(
                        "the repair must have come out of the restart's own restore",
                        0,
                        instance.getCheckpointRuntimeRestores()
                );
                Assert.assertEquals("the restore must not have fallen back to a rebuild", 0, instance.getCheckpointRebuildAttempts());
                assertViewRows(O3_GAP_OUTPUT);

                driveRefreshToQuiescence(job);
                Assert.assertNull(instance.getSuspendedRepair());
                Assert.assertFalse(instance.isInvalid());
                assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_FIRST_ROW_OUTPUT);
            }

            // The ladder the repair left behind is the one the next restart reads, and it needs no
            // repair of its own.
            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_FIRST_ROW_OUTPUT);
        });
    }

    @Test
    public void testAFailedPostRepairSealRetiresThePrefixARestartWouldReplayOver() throws Exception {
        // The other producer the hand-off's javadoc used to name - a failed post-O3 seal - and the
        // disposition that keeps it from being one.
        //
        // A repair that declines the checkpoint chain truncates instead: it keeps the roots below
        // its own output floor, writes the durable repair marker over them and re-seals a fresh
        // head once the replay is committed. The truncate alone does not move the generation's
        // base coordinate - publishTruncate carries the superblock's forward untouched - so
        // between it and that seal the preserved prefix is a generation valid against a base
        // snapshot predating the commit the repair just rewrote. A restart standing on such a
        // prefix replays raw base WAL above that coordinate, which walks the repaired commit
        // again in the arrival order the WAL still holds it in, and meets it out of order.
        //
        // The seal is what moves the coordinate, so a seal that fails has to take the prefix with
        // it. It does: the timeline is retired, the marker goes with it, and the restart rebuilds
        // from the applied base - a reader, in timestamp order, with no replay opened at all.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createBase("");
            createView();
            insertAndRefresh(SIX_ROWS);
            Assert.assertEquals("the default cadence seals the first boundary only", 1, countSealedBoundaries("lv"));
            final LiveViewInstance instance = instance("lv");
            final long resetsBefore = instance.getCheckpointTimelineResets();
            final long sealFailuresBefore = instance.getCheckpointSealFailures();

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Fails the root append the repair closes on and nothing else the turn runs: the
                // truncate publishes through publishTruncate, which this stage leaves alone, and
                // the declined chain leaves no range splice to fail.
                job.setCheckpointTimelineTestFailureStage(
                        LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_DATA_PUBLISH
                );
                execute(CORRECTION_COMMIT);
                drainWalQueue();
                drainJob(job);
                job.setCheckpointTimelineTestFailureStage(0);
                driveRefreshToQuiescence(job);
            }

            events.assertLoggedRE(LiveViewEvent.O3_HEAD_MISS_SPLICE_DECLINED, "\\[view=lv,");
            Assert.assertTrue(
                    "the repair's head seal must have been failed",
                    instance.getCheckpointSealFailures() > sealFailuresBefore
            );
            Assert.assertTrue(
                    "a repair that could not re-anchor its prefix must retire the timeline",
                    instance.getCheckpointTimelineResets() > resetsBefore
            );
            try (Path dir = checkpointsDir(instance); Path timeline = new Path()) {
                LiveViewCheckpointLayout.timelinePath(timeline, dir);
                Assert.assertFalse(
                        "the retire must take the prefix the truncate kept",
                        engine.getConfiguration().getFilesFacade().exists(timeline.$())
                );
                Assert.assertFalse(
                        "the retire must take the repair marker with it",
                        LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
                );
            }
            assertViewRows(CORRECTED_OUTPUT);

            shutdown();
            restart();
            assertRebuiltFromAppliedBase("lv");
            assertViewRows(CORRECTED_OUTPUT);
        });
    }

    @Test
    public void testARepairThatSealedItsHeadRestartsAboveTheCommitItRepaired() throws Exception {
        // The control for the case above, over the same repair with the seal left alone. The head
        // it appends carries the repair's own base coordinate, and the whole generation is
        // published under it - so the restart's replay starts above the commit the repair
        // rewrote rather than over it, and meets nothing out of order.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createBase("");
            createView();
            insertAndRefresh(SIX_ROWS);
            final LiveViewInstance instance = instance("lv");
            final long coordinateBefore = normalizedBaseSeqTxn(instance);
            final long resetsBefore = instance.getCheckpointTimelineResets();

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute(CORRECTION_COMMIT);
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            events.assertLoggedRE(LiveViewEvent.O3_HEAD_MISS_SPLICE_DECLINED, "\\[view=lv,");
            Assert.assertEquals(
                    "a repair that re-anchored its prefix keeps the timeline",
                    resetsBefore,
                    instance.getCheckpointTimelineResets()
            );
            Assert.assertTrue(
                    "the seal must have moved the generation past the coordinate the prefix was sealed under",
                    normalizedBaseSeqTxn(instance) > coordinateBefore
            );
            Assert.assertEquals(
                    "the generation the repair leaves behind must be valid against the repair's own"
                            + " base snapshot, which is the floor a restart replays above",
                    instance.getLastProcessedSeqTxn(),
                    normalizedBaseSeqTxn(instance)
            );
            assertViewRows(CORRECTED_OUTPUT);

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            final LiveViewInstance restarted = instance("lv");
            Assert.assertEquals(
                    "the restart's replay must have met no out-of-order commit",
                    0,
                    restarted.getO3BoundaryReplayRows() + restarted.getO3ResumeReplayRows()
            );
            assertViewRows(CORRECTED_OUTPUT);
        });
    }

    @Test
    public void testAHeadMissSpliceThatCannotPersistItsWatermarkStillRestartsFromTheTimeline() throws Exception {
        assertSpliceThatCannotPersistItsWatermarkRestartsFromTheTimeline(false, false);
    }

    @Test
    public void testAHeadMissSpliceThatCannotPersistItsWatermarkStillRestartsFromTheTimelineAfterAForwardCommit() throws Exception {
        assertSpliceThatCannotPersistItsWatermarkRestartsFromTheTimeline(false, true);
    }

    @Test
    public void testAResumeSpliceThatCannotPersistItsWatermarkStillRestartsFromTheTimeline() throws Exception {
        assertSpliceThatCannotPersistItsWatermarkRestartsFromTheTimeline(true, false);
    }

    @Test
    public void testAResumeSpliceThatCannotPersistItsWatermarkStillRestartsFromTheTimelineAfterAForwardCommit() throws Exception {
        assertSpliceThatCannotPersistItsWatermarkRestartsFromTheTimeline(true, true);
    }

    @Test
    public void testAMidDrainFailureOverABaseThatLostADayKeepsTheViewRunning() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            // The incremental path walks past the DROP PARTITION and keeps the day's rows. A
            // whole-view rebuild from here would drop them, and the restatement guard would
            // refuse it on the history floor and stop the view.
            execute("ALTER TABLE tx DROP PARTITION LIST '2026-01-01'");
            drainWalQueue();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                insertThreeAndFailMidDrain(job, fault);
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, .*replayedRows=[1-9]");
            events.assertNotLogged(LiveViewEvent.REBUILD_REFUSED);
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NOT_EVALUATED, guard.getAbstention());
            final LiveViewInstance instance = instance("lv");
            Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
            assertRestoredInProcess(instance, 1);
            // The dropped day stays, and the three commits the fault interrupted land on top of
            // accumulators that neither lost nor double-counted a row.
            assertViewRows(SEVEN_ROWS_OUTPUT);
        });
    }

    @Test
    public void testAMidDrainFailureRestoresTheRuntimeAndDerivesTheLeadAgain() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            final long durableSeqTxn = instance("lv").getLastProcessedSeqTxn();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                insertThreeAndFailMidDrain(job, fault);
                // The clock has not moved, so nothing has flushed since the fault: the
                // recovery dropped the lead the failed turn stood on, and the view waits out the
                // backoff the fault armed before any turn drains again.
                final LiveViewInstance recovering = instance("lv");
                Assert.assertEquals(durableSeqTxn, recovering.getLastProcessedSeqTxn());
                Assert.assertEquals(durableSeqTxn, recovering.getRefreshedUpToSeqTxn());
                Assert.assertEquals(0, recovering.getLeadRowCount());
                // At its deadline the next turn derives all three commits again, over the restored
                // runtime. FLUSH EVERY has elapsed by then as well, so the same turn flushes them.
                final long retryUs = recovering.getRefreshRetryNotBeforeUs();
                Assert.assertEquals(currentMicros + REFRESH_RETRY_BACKOFF_BASE_MICROS, retryUs);
                setCurrentMicros(retryUs);
                Assert.assertTrue(job.run());
                Assert.assertEquals(durableSeqTxn + 3, recovering.getLastProcessedSeqTxn());
                Assert.assertEquals(0, recovering.getLeadRowCount());
                driveRefreshToQuiescence(job);
            }

            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, .*replayedRows=3]");
            events.assertNotLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED);
            final LiveViewInstance instance = instance("lv");
            assertRestoredInProcess(instance, 1);
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertEquals(
                    "the turn that drained past the fault zeroes the retry the restore's turn charged",
                    0,
                    instance.getFlushRetryCount()
            );
            Assert.assertEquals(
                    "the view must have refreshed and flushed past every commit",
                    instance.getLastProcessedSeqTxn(),
                    instance.getRefreshedUpToSeqTxn()
            );
            // Row 09:30 is the one the failed turn had already fed: a runtime left as the turn
            // left it would count it twice, 76.0 over four rows.
            assertViewRows(SEVEN_ROWS_OUTPUT);

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            assertViewRows(SEVEN_ROWS_OUTPUT);
        });
    }

    @Test
    public void testAMidDrainRestoreKeepsNewSymbolsOnTheIdsTheirFlushCommits() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // As insertThreeAndFailMidDrain, but every commit brings an account the view's
                // table has never held. The first drains on a turn of its own and the second
                // feeds before the fault, so the turns the restore discards interned two values
                // that never reached the view's table.
                setCurrentMicros(instance("lv").getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                drainWalQueue();
                fault.arm(2);
                drainJob(job);
                Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
                driveRefreshToQuiescence(job);
            }

            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");
            events.assertNotLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED);
            assertRestoredInProcess(instance("lv"), 1);
            // The lead the drain derived again over the restored runtime carries the ids it
            // interned the three accounts at, and the flush committed them on the view's table
            // in the same order. An id counter the restore left past the discarded values would
            // put every one of them a slot or two above its committed id, which reads back as the
            // next committed account or as none.
            final String fiveAccountRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    """;
            assertViewRows(fiveAccountRows);
            final String fiveAccounts = """
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    """;
            assertAccountCountsMatchTheBase(fiveAccounts);
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            // No reader pinned the tier, so the restore's own tier rebuild took the two ids
            // back, and the flush that followed found its ids in step and re-stamped the slot:
            // the rows above came from it, not from a disk-only fallback.
            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
            assertSlotStampedAtTheViewTable(instance("lv"));

            // One more account after the flush: the next id past the committed ones must go to
            // it, not to an account the restored lead already holds.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance("lv").getRefreshFaultCount());
            assertSlotStampedAtTheViewTable(instance("lv"));
            assertViewRows(fiveAccountRows + "2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1\n");
            assertAccountCountsMatchTheBase(fiveAccounts + "acct-6\t1\n");
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
        });
    }

    @Test
    public void testAReaderPinnedAcrossAMidDrainRestoreDefersTheSymbolRewind() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    2026-01-02T09:20:00.000000Z\tacct-3
                    """;
            final String sixAccountRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1
                    """;
            final String sixAccounts = """
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    acct-6\t1
                    """;
            final StringSink pinnedSink = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // acct-3 drains on a turn of its own into the un-flushed lead, at the first id
                // past the two committed accounts. The clock stays on the last flush, so nothing
                // flushes until the restore's retry.
                setCurrentMicros(instance("lv").getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                drainJob(job);
                Assert.assertEquals(1, instance("lv").getLeadRowCount());

                // The reader opens on the slot that holds that lead and stays open across the
                // restore that discards it, the turn that derives it again and the flush.
                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // As insertThreeAndFailMidDrain: acct-4 drains on a turn of its own, the next
                    // two coalesce behind it, and the fault fails the read of the last one after
                    // acct-5 fed. The restore discards three interned accounts.
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                    drainWalQueue();
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)");
                    drainWalQueue();
                    fault.arm(2);
                    drainJob(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());

                    // The restore dropped the lead and restaged the published slot from the
                    // view's table, so only this reader's pin, on the other slot, keeps the
                    // restore's tier rebuild from taking the three ids back. The pinned slot still
                    // carries acct-3's row under the first of them, which no flush has committed
                    // and no drain has interned again yet: a rewind here would leave that row
                    // naming no account at all.
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    driveRefreshToQuiescence(job);

                    // Reads in the meantime agree with the base.
                    assertViewRows(sixAccountRows);
                    assertAccountCountsMatchTheBase(sixAccounts);
                    assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");

                    events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");
                    // The pin kept the restore's tier rebuild, and the drain that derived the four
                    // accounts again, from taking back the ids the discarded turns left: the pinned
                    // slot lists acct-3 at the first of them. That drain interned the accounts
                    // above them, so it sent them straight to the view's table rather than publish
                    // them as a lead over the stranded ids. The table then holds six accounts, past
                    // the pinned slot's horizon, so the rebuild behind that drain took the stranded
                    // ids back with the reader still open, and the slot it staged lists no id past
                    // the six. The reads above came from it and named every account under one key.
                    events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
                    final LiveViewInstance pending = instance("lv");
                    Assert.assertEquals("the retry must have sent its rows straight to disk", 0, pending.getLeadRowCount());
                    assertAccountIdsStandAt(pending, 6, 6);
                    assertSlotStagedBelowStrandedIds(pending, 6);
                    assertViewSymbolTableHoldsEachAccountOnce(6);

                    // The pinned reader still reads the slot it opened on, through the retry and
                    // its flush. This read cannot tell a rewind any more: the retry derives acct-3
                    // first again, so it binds an id a rewind took back to the same account. The
                    // read right behind the restore is the one that can.
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                }

                // With the pin gone, the drain of acct-7 finds nothing left to take back and
                // publishes acct-7 as a lead at the next committed id.
                execute("INSERT INTO tx VALUES ('2026-01-02T10:00:00.000000Z', 'acct-7', 256.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
                Assert.assertFalse("nothing may leave the tier stale", instance("lv").isTierStale());

                // From here on the drain interns at the committed ids again, so a lead flush
                // finds them in step and re-stamps the slot as a subset of disk.
                execute("INSERT INTO tx VALUES ('2026-01-02T10:10:00.000000Z', 'acct-8', 512.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
            final LiveViewInstance instance = instance("lv");
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(sixAccountRows
                    + "2026-01-02T10:00:00.000000Z\tacct-7\t256.0\t1\n"
                    + "2026-01-02T10:10:00.000000Z\tacct-8\t512.0\t1\n");
            assertAccountCountsMatchTheBase(sixAccounts + "acct-7\t1\nacct-8\t1\n");
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
        });
    }

    @Test
    public void testAReaderThatPinsTheTierAtTheSymbolRewindLetsTheRewindGoAhead() throws Exception {
        // The race between a read's two steps. The reader opens its disk cursor while the
        // published slot holds a lead with an account the view's table never committed, and
        // pins the tier only at the symbol-id rewind of the restore that discards that lead -
        // after the restore restaged the published slot from the view's table. The restage
        // stops that slot's symbol horizon at the committed counts, so the reader's pin there
        // must not refuse the rewind, which takes the discarded accounts' ids back with the
        // reader still open. The reader's disk snapshot is no older than the slot it pins, so it
        // reads through the tier, and every row it reads names its own account.
        // testAReaderPinnedAcrossAMidDrainRestoreDefersTheSymbolRewind pins the lead's slot
        // before the restore instead, which does refuse the rewind.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    """;
            final CountDownLatch diskCursorOpened = new CountDownLatch(1);
            final CountDownLatch pinTier = new CountDownLatch(1);
            final CountDownLatch tierPinned = new CountDownLatch(1);
            final CountDownLatch readRows = new CountDownLatch(1);
            final AtomicReference<Throwable> readerError = new AtomicReference<>();
            final AtomicBoolean isReaderRouted = new AtomicBoolean();
            final StringSink readerSink = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // acct-3 drains on a turn of its own into the un-flushed lead, at the first id past
                // the two committed accounts. The clock stays on the last flush, so nothing
                // flushes until the restore's retry.
                setCurrentMicros(instance("lv").getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                drainJob(job);
                Assert.assertEquals(1, instance("lv").getLeadRowCount());

                // The reader stops right after it opens its disk cursor, and again right after it
                // pins the tier, holding the pin until the end.
                LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(() -> {
                    diskCursorOpened.countDown();
                    awaitLatch(pinTier);
                });
                LiveViewRecordCursorFactory.setOnSlotPinnedHook(() -> {
                    tierPinned.countDown();
                    awaitLatch(readRows);
                });
                final Thread reader = new Thread(() -> {
                    try (
                            SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine);
                            SqlCompiler compiler = engine.getSqlCompiler();
                            RecordCursorFactory factory = compiler.compile("SELECT created_at, account_id FROM lv", ctx).getRecordCursorFactory();
                            LiveViewRecordCursor cursor = (LiveViewRecordCursor) liveViewFactoryOf(factory).getCursor(ctx)
                    ) {
                        isReaderRouted.set(cursor.isRoutingEligible());
                        println(factory.getMetadata(), cursor, readerSink);
                    } catch (Throwable t) {
                        readerError.set(t);
                    } finally {
                        clearWorkerThreadLocals();
                    }
                }, "lv-rewind-reader");
                reader.start();
                try {
                    awaitLatch(diskCursorOpened);
                    hooks(job).setSimulateSymbolRewindStart(() -> {
                        pinTier.countDown();
                        awaitLatch(tierPinned);
                    });
                    final long rewindsBefore = job.getStatsForTest().get(SYMBOL_REWIND_ATTEMPT_COUNT);
                    final long refusalsBefore = job.getStatsForTest().get(SYMBOL_REWIND_REFUSAL_COUNT);

                    // As in testAReaderPinnedAcrossAMidDrainRestoreDefersTheSymbolRewind: acct-4
                    // drains on a turn of its own, the next two coalesce behind it, and the fault
                    // fails the read of the last one after acct-5 fed. The restore discards three
                    // interned accounts, restages the published slot and tries the rewind.
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                    drainWalQueue();
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)");
                    drainWalQueue();
                    fault.arm(2);
                    drainJob(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
                    Assert.assertEquals("the reader must have pinned the tier at the rewind", 0, tierPinned.getCount());
                    Assert.assertEquals("the restore's tier rebuild must have tried the rewind", rewindsBefore + 1,
                            job.getStatsForTest().get(SYMBOL_REWIND_ATTEMPT_COUNT));
                    Assert.assertEquals("a pin on the restaged slot must not refuse the rewind", refusalsBefore,
                            job.getStatsForTest().get(SYMBOL_REWIND_REFUSAL_COUNT));

                    // The retry derives the four accounts again over the ids the rewind took back,
                    // and flushes them, while the reader still holds its pin.
                    driveRefreshToQuiescence(job);
                } finally {
                    pinTier.countDown();
                    readRows.countDown();
                    reader.join();
                    LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(null);
                    LiveViewRecordCursorFactory.setOnSlotPinnedHook(null);
                }
            }

            if (readerError.get() != null) {
                throw new AssertionError("the reader failed", readerError.get());
            }
            TestUtils.assertEquals(pinnedRows, readerSink);
            Assert.assertTrue("the reader must have read through the slot it pinned", isReaderRouted.get());
            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");
            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance("lv").getRefreshFaultCount());
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1
                    """);
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    acct-6\t1
                    """);
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
        });
    }

    @Test
    public void testAReaderPinnedAcrossARestoredHandOffKeepsEachAccountUnderOneSymbolKey() throws Exception {
        // A turn feeds two accounts new to the view and then fails its out-of-order hand-off,
        // because every pooled reader of the base is in use. The recovery restores the runtime
        // in place, and a reader pinned on the slot that held the un-flushed lead keeps the
        // restore's tier rebuild from taking back the ids the discarded turns interned. The retry
        // derives the accounts again above those ids, and its repair commits them at the table's
        // own ids, below. A slot that exposed the stranded band next to the committed ids would
        // list each of those accounts under two symbol keys. A keyed WINDOW JOIN from the view maps
        // each base key to the last master key that names it, a key no row carries, and returns
        // NULL aggregates; a lead above the band makes a scan resolve one account from two keys.
        assertMemoryLeak(() -> {
            createBase("");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    2026-01-02T09:20:00.000000Z\tacct-3
                    """;
            final String repairedRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:05:00.000000Z\tacct-1\t68.0\t2
                    2026-01-02T09:10:00.000000Z\tacct-1\t76.0\t3
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    """;
            // Each view row against the base rows of its own account within an hour either side.
            final String repairedJoin = """
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0
                    2026-01-02T09:00:00.000000Z\tacct-1\t76.0
                    2026-01-02T09:05:00.000000Z\tacct-1\t76.0
                    2026-01-02T09:10:00.000000Z\tacct-1\t76.0
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0
                    """;
            final String acctSixRow = "2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1\n";
            final String acctSixJoin = "2026-01-02T09:50:00.000000Z\tacct-6\t128.0\n";
            final String acctSevenRow = "2026-01-02T10:00:00.000000Z\tacct-7\t256.0\t1\n";
            final String acctSevenJoin = "2026-01-02T10:00:00.000000Z\tacct-7\t256.0\n";
            final ObjList<TableReader> baseReaders = new ObjList<>();
            final StringSink pinnedSink = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // acct-3 drains on a turn of its own into the un-flushed lead, at the first id
                // past the two committed accounts. The clock stays on the last flush, so nothing
                // flushes.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                drainJob(job);
                Assert.assertEquals(1, instance.getLeadRowCount());

                // The reader opens on the slot that holds that lead and stays open across the
                // failed turn, its retry and the next drain.
                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // One turn drains the next three commits: acct-4 and acct-5 feed, and the late
                    // row hands off to the out-of-order repair, which finds no reader of the base.
                    // Neither recovery the fed rows call for can compile the view without one, so
                    // the turn leaves the window-state debt to the next.
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                    execute(CORRECTION_COMMIT);
                    drainWalQueue();
                    try {
                        borrowEveryBaseReader(baseReaders);
                        drainJob(job);
                    } finally {
                        Misc.freeObjList(baseReaders);
                    }
                    Assert.assertEquals("the hand-off must fault its turn", 1, instance.getRefreshFaultCount());
                    Assert.assertTrue("the fed rows must leave a window-state debt", instance.isWindowStateDirty());
                    events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED, "\\[view=lv, retryCount=1, error=.*table busy \\[reason=pool size exceeded]");
                    assertAccountIdsStandAt(instance, 2, 5);
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // The retry, at the deadline the failed turn armed, restores the runtime in
                    // place first. The pinned slot lists acct-3 at the first id past the two
                    // committed accounts, which keeps that restore's tier rebuild from taking back
                    // the three ids the discarded turns interned, so the retry derives the
                    // accounts again above them, and its repair commits them at the table's own
                    // ids. The repair's rebuild stages the slot from the table, with its account
                    // horizon at the five committed accounts, and now takes the stranded ids back
                    // with the reader still pinned: its slot lists no id past them.
                    advanceClockToNextRefreshPass();
                    drainJob(job);
                    Assert.assertEquals("the retry must not fault", 1, instance.getRefreshFaultCount());
                    Assert.assertFalse("the retry must settle the window-state debt", instance.isWindowStateDirty());
                    events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, ");
                    assertViewRows(repairedRows);
                    assertViewWindowJoin(repairedJoin);
                    assertViewSymbolTableHoldsEachAccountOnce(5);
                    events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
                    assertAccountIdsStandAt(instance, 5, 5);
                    assertSlotStagedBelowStrandedIds(instance, 5);

                    // acct-6 arrives with the reader still pinned and no flush due. With the
                    // stranded ids gone, its drain interns it at the next committed id and
                    // publishes it as a lead.
                    setCurrentMicros(instance.getLastFlushTimeUs());
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)");
                    drainWalQueue();
                    drainJob(job);
                    Assert.assertEquals("acct-6 must not fault its turn", 1, instance.getRefreshFaultCount());
                    assertViewRows(repairedRows + acctSixRow);
                    assertViewWindowJoin(repairedJoin + acctSixJoin);
                    assertViewSymbolTableHoldsEachAccountOnce(6);
                    Assert.assertEquals("acct-6 must be the un-flushed lead", 1, instance.getLeadRowCount());
                    assertAccountIdsStandAt(instance, 5, 6);

                    // The pinned reader still reads the slot it opened on.
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                }

                // With the pin gone, the next flush lands the lead, and nothing is left to rewind.
                execute("INSERT INTO tx VALUES ('2026-01-02T10:00:00.000000Z', 'acct-7', 256.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
                events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
            }

            Assert.assertEquals("the failed hand-off is the one fault", 1, instance.getRefreshFaultCount());
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(repairedRows + acctSixRow + acctSevenRow);
            assertViewWindowJoin(repairedJoin + acctSixJoin + acctSevenJoin);
            assertViewSymbolTableHoldsEachAccountOnce(7);
            assertAccountCountsMatchTheBase("""
                    acct-1\t4
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    acct-6\t1
                    acct-7\t1
                    """);
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
        });
    }

    @Test
    public void testAReaderPinnedAcrossARestoredHandOffLeavesLaterDrainsInTheUnflushedLead() throws Exception {
        // As testAReaderPinnedAcrossARestoredHandOffKeepsEachAccountUnderOneSymbolKey up to the
        // retry. The retry's repair commits the three accounts the discarded turns interned, so
        // the slot the reader pins, which lists acct-3 at the id the table has since committed it
        // at, lists no id the table has not committed. Nothing the pin protects then stands in the
        // way of taking the stranded ids back, and no later drain may pay for them: each drain
        // with no flush due keeps its account in the un-flushed lead, with no commit to the view's
        // table and no restage of the tier behind it, for as long as the reader stays open.
        assertMemoryLeak(() -> {
            createBase("");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    2026-01-02T09:20:00.000000Z\tacct-3
                    """;
            final String repairedRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:05:00.000000Z\tacct-1\t68.0\t2
                    2026-01-02T09:10:00.000000Z\tacct-1\t76.0\t3
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    """;
            final String repairedJoin = """
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0
                    2026-01-02T09:00:00.000000Z\tacct-1\t76.0
                    2026-01-02T09:05:00.000000Z\tacct-1\t76.0
                    2026-01-02T09:10:00.000000Z\tacct-1\t76.0
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0
                    """;
            final String[] laterCommits = {
                    "('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)",
                    "('2026-01-02T10:00:00.000000Z', 'acct-7', 256.0)",
                    "('2026-01-02T10:10:00.000000Z', 'acct-8', 512.0)"
            };
            final String[] laterRows = {
                    "2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1\n",
                    "2026-01-02T10:00:00.000000Z\tacct-7\t256.0\t1\n",
                    "2026-01-02T10:10:00.000000Z\tacct-8\t512.0\t1\n"
            };
            final String[] laterJoins = {
                    "2026-01-02T09:50:00.000000Z\tacct-6\t128.0\n",
                    "2026-01-02T10:00:00.000000Z\tacct-7\t256.0\n",
                    "2026-01-02T10:10:00.000000Z\tacct-8\t512.0\n"
            };
            final ObjList<TableReader> baseReaders = new ObjList<>();
            final StringSink pinnedSink = new StringSink();
            final StringSink expectedRows = new StringSink();
            final StringSink expectedJoin = new StringSink();
            final TableToken lvToken = instance.getLiveViewToken();
            final long lvSeqTxnAfterRetry;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                drainJob(job);
                Assert.assertEquals(1, instance.getLeadRowCount());

                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                    execute(CORRECTION_COMMIT);
                    drainWalQueue();
                    try {
                        borrowEveryBaseReader(baseReaders);
                        drainJob(job);
                    } finally {
                        Misc.freeObjList(baseReaders);
                    }
                    Assert.assertEquals("the hand-off must fault its turn", 1, instance.getRefreshFaultCount());
                    Assert.assertTrue("the fed rows must leave a window-state debt", instance.isWindowStateDirty());

                    advanceClockToNextRefreshPass();
                    drainJob(job);
                    Assert.assertEquals("the retry must not fault", 1, instance.getRefreshFaultCount());
                    Assert.assertFalse("the retry must settle the window-state debt", instance.isWindowStateDirty());
                    assertViewRows(repairedRows);

                    // Three drains with the reader still pinned and no flush due.
                    lvSeqTxnAfterRetry = engine.getTableSequencerAPI().lastTxn(lvToken);
                    expectedRows.put(repairedRows);
                    expectedJoin.put(repairedJoin);
                    setCurrentMicros(instance.getLastFlushTimeUs());
                    for (int i = 0; i < laterCommits.length; i++) {
                        execute("INSERT INTO tx VALUES " + laterCommits[i]);
                        drainWalQueue();
                        drainJob(job);
                        Assert.assertEquals(
                                "a drain with no flush due must not commit to the view's table [drain=" + i + ']',
                                lvSeqTxnAfterRetry,
                                engine.getTableSequencerAPI().lastTxn(lvToken)
                        );
                        Assert.assertEquals(
                                "a drain with no flush due must keep its rows in the un-flushed lead [drain=" + i + ']',
                                i + 1,
                                instance.getLeadRowCount()
                        );
                        Assert.assertEquals("no drain may fault", 1, instance.getRefreshFaultCount());
                        expectedRows.put(laterRows[i]);
                        expectedJoin.put(laterJoins[i]);
                        assertViewRows(expectedRows.toString());
                        assertViewWindowJoin(expectedJoin.toString());
                        assertViewSymbolTableHoldsEachAccountOnce(6 + i);
                    }

                    // The pinned reader still reads the slot it opened on.
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                }

                // The next flush lands the three-row lead in one commit.
                driveRefreshToQuiescence(job);
            }

            Assert.assertEquals("the failed hand-off is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertEquals(
                    "the lead must land in one commit to the view's table",
                    lvSeqTxnAfterRetry + 1,
                    engine.getTableSequencerAPI().lastTxn(lvToken)
            );
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(expectedRows.toString());
            assertViewWindowJoin(expectedJoin.toString());
            assertViewSymbolTableHoldsEachAccountOnce(8);
            assertAccountCountsMatchTheBase("""
                    acct-1\t4
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    acct-6\t1
                    acct-7\t1
                    acct-8\t1
                    """);
        });
    }

    @Test
    public void testAReaderPinnedOnALeadTheRetryHasNotCommittedSendsDrainsToDiskBackToBackWhileTheyConverge() throws Exception {
        // A reader pins the slot that holds a four-commit lead when a mid-drain fault discards
        // it. Two of its accounts, acct-3 and acct-4, are new to the view, so the pinned slot
        // lists them past the accounts the view's table has committed. The retry derives the
        // lead again above the ids the restore stranded, so each of its drains goes straight to
        // the view's table, until the table has committed as many accounts as the pinned slot
        // lists and the rewind behind the drain can take the stranded ids back with the reader
        // still open.
        //
        // Draining to disk costs an LV commit and an IN MEMORY restage. A drain that committed
        // an account the pinned slot lists, or that stopped on the turn budget with commits
        // left, lets the next one follow at once: the deferral is converging, so the table
        // commits what the pinned lead lists at the view's normal rate, and the deferral ends
        // after one drain per turn budget of the commits the lead covers, with no further
        // interval passing. A drain that did neither would keep the drains behind it from
        // readers until the cadence flush lands them; see
        // testAReaderPinnedOnALeadTheTableNeverCommitsKeepsLaterDrainsFromReadersUntilTheCadenceFlush.
        // The view's FLUSH EVERY is longer than the retry backoff, so no flush falls due while
        // the drains converge: a drain kept from readers would commit nothing to the view's
        // table, where each drain to disk commits once.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView("1s");
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken lvToken = instance.getLiveViewToken();
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    2026-01-02T09:20:00.000000Z\tacct-1
                    2026-01-02T09:30:00.000000Z\tacct-3
                    2026-01-02T09:40:00.000000Z\tacct-1
                    2026-01-02T09:50:00.000000Z\tacct-4
                    """;
            final String durableRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    """;
            final String firstAcctOneRow = "2026-01-02T09:20:00.000000Z\tacct-1\t28.0\t3\n";
            final String acctThreeRow = "2026-01-02T09:30:00.000000Z\tacct-3\t32.0\t1\n";
            final String secondAcctOneRow = "2026-01-02T09:40:00.000000Z\tacct-1\t92.0\t4\n";
            final String acctFourRow = "2026-01-02T09:50:00.000000Z\tacct-4\t128.0\t1\n";
            final String laterRows = """
                    2026-01-02T10:00:00.000000Z\tacct-5\t256.0\t1
                    2026-01-02T10:10:00.000000Z\tacct-6\t512.0\t1
                    2026-01-02T10:20:00.000000Z\tacct-7\t1024.0\t1
                    """;
            final StringSink pinnedSink = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The four rows coalesce into leads the one-second cadence has yet to flush in
                // full, so a pass one interval later flushes what is left.
                setCurrentMicros(currentMicros + 1_000_000);
                drainJob(job);
                Assert.assertEquals(0, instance.getLeadRowCount());

                // Four commits drain on turns of their own into one un-flushed lead: acct-1,
                // acct-3, acct-1 again and acct-4. The two new accounts take the first two ids
                // past the two committed ones. The clock stays on the last flush, so nothing
                // flushes.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-1', 16.0)");
                drainWalQueue();
                drainJob(job);
                execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-3', 32.0)");
                drainWalQueue();
                drainJob(job);
                final long acctThreeTxn = engine.getTableSequencerAPI().lastTxn(baseToken);
                execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-1', 64.0)");
                drainWalQueue();
                drainJob(job);
                final long secondAcctOneTxn = engine.getTableSequencerAPI().lastTxn(baseToken);
                execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-4', 128.0)");
                drainWalQueue();
                drainJob(job);
                final long acctFourTxn = engine.getTableSequencerAPI().lastTxn(baseToken);
                Assert.assertEquals(4, instance.getLeadRowCount());

                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                    final LiveViewInMemoryTier tier = instance.getInMemoryTier();
                    final int accountCol;
                    try (TableReader reader = getReader("lv")) {
                        accountCol = reader.getMetadata().getColumnIndex("account_id");
                    }
                    Assert.assertEquals(
                            "the pinned slot must list both new accounts",
                            4,
                            tier.getSlot(tier.getPublishedIdx()).newSymbolMaxId(accountCol)
                    );

                    // As insertThreeAndFailMidDrain: acct-5 drains on a turn of its own, into the
                    // other slot, the next two coalesce behind it, and the fault fails the read of
                    // the last one after acct-6 fed. The restore discards four interned accounts,
                    // and the pinned slot keeps two of them.
                    execute("INSERT INTO tx VALUES ('2026-01-02T10:00:00.000000Z', 'acct-5', 256.0)");
                    drainWalQueue();
                    execute("INSERT INTO tx VALUES ('2026-01-02T10:10:00.000000Z', 'acct-6', 512.0)");
                    execute("INSERT INTO tx VALUES ('2026-01-02T10:20:00.000000Z', 'acct-7', 1024.0)");
                    drainWalQueue();
                    fault.arm(2);
                    drainJob(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
                    events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    assertAccountIdsStandAt(instance, 2, 6);
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // The retry's first drain is a notification's, which asks for the first two
                    // lead commits under a two-commit turn budget. It derives acct-1 and acct-3
                    // above the ids the restore stranded and sends them straight to the view's
                    // table, which then holds one of the two accounts the pinned slot lists past
                    // the committed ones, so the rewind behind it is still refused.
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_COMMITS, 2);
                    final long lvSeqTxnBeforeRetry = engine.getTableSequencerAPI().lastTxn(lvToken);
                    advanceClockToNextRefreshPass();
                    Assert.assertTrue("no flush may fall due while the drains converge", currentMicros - instance.getLastFlushTimeUs() < 1_000_000);
                    engine.notifyLiveViewBaseTableCommit(baseToken, acctThreeTxn);
                    Assert.assertTrue("the retry must refresh the view", job.run());
                    assertViewRows(durableRows + firstAcctOneRow + acctThreeRow);
                    assertViewSymbolTableHoldsEachAccountOnce(3);
                    Assert.assertEquals("the retry must go to the view's table", lvSeqTxnBeforeRetry + 1, engine.getTableSequencerAPI().lastTxn(lvToken));
                    Assert.assertEquals(acctThreeTxn, instance.getLastProcessedSeqTxn());
                    Assert.assertEquals(0, instance.getLeadRowCount());
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    assertAccountIdsStandAt(instance, 3, 7);
                    assertSlotStagedBelowStrandedIds(instance, 3);

                    // One commit per turn from here, and the clock stands still. That drain drained
                    // all it was asked for, but it brought the table closer to the pinned slot's
                    // horizon, so the next goes to disk at once: the fallback scan drives the view
                    // to the base's head, and the turn budget stops the drain after the second
                    // acct-1, with commits left.
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_COMMITS, 1);
                    Assert.assertTrue("a drain behind one that committed an account the pinned slot lists must go to disk at once", job.run());
                    assertViewRows(durableRows + firstAcctOneRow + acctThreeRow + secondAcctOneRow);
                    assertViewSymbolTableHoldsEachAccountOnce(3);
                    Assert.assertEquals("the second acct-1 must go to the view's table", lvSeqTxnBeforeRetry + 2, engine.getTableSequencerAPI().lastTxn(lvToken));
                    Assert.assertEquals(secondAcctOneTxn, instance.getLastProcessedSeqTxn());
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    assertAccountIdsStandAt(instance, 3, 7);
                    assertSlotStagedBelowStrandedIds(instance, 3);

                    // That drain committed no account, but it stopped on the turn budget, so the
                    // next goes to disk at once as well: acct-4 goes to the table, which then
                    // holds every account the pinned slot lists, so the rewind behind it takes the
                    // stranded ids back with the reader still open. Three drains for four commits,
                    // each one turn budget.
                    Assert.assertTrue("a drain behind one that stopped on the turn budget must go to disk at once", job.run());
                    assertViewRows(durableRows + firstAcctOneRow + acctThreeRow + secondAcctOneRow + acctFourRow);
                    assertViewSymbolTableHoldsEachAccountOnce(4);
                    Assert.assertEquals("acct-4 must go to the view's table", lvSeqTxnBeforeRetry + 3, engine.getTableSequencerAPI().lastTxn(lvToken));
                    Assert.assertEquals(acctFourTxn, instance.getLastProcessedSeqTxn());
                    events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
                    assertAccountIdsStandAt(instance, 4, 4);

                    // The pinned reader still reads its lead rows under their accounts: the rewind
                    // took back only ids past the slot's horizon.
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // The remaining commits drain on turns of their own, as un-flushed leads or on
                    // the cadence flush, and never again straight to disk.
                    drainJob(job);
                    assertViewRows(durableRows + firstAcctOneRow + acctThreeRow + secondAcctOneRow + acctFourRow + laterRows);
                    assertViewSymbolTableHoldsEachAccountOnce(7);
                    Assert.assertFalse("nothing may leave the tier stale", instance.isTierStale());
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                }

                // A pass one interval later flushes the leads.
                setCurrentMicros(currentMicros + 1_000_000);
                driveRefreshToQuiescence(job);
                Assert.assertEquals(0, instance.getLeadRowCount());
            }

            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(durableRows + firstAcctOneRow + acctThreeRow + secondAcctOneRow + acctFourRow + laterRows);
            assertViewSymbolTableHoldsEachAccountOnce(7);
            assertAccountCountsMatchTheBase("""
                    acct-1\t5
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    acct-6\t1
                    acct-7\t1
                    """);
            assertAccountRowsMatchTheBase("acct-4", "2026-01-02T09:50:00.000000Z\tacct-4\n");
        });
    }

    @Test
    public void testAReaderPinnedOnALeadTheTableNeverCommitsKeepsLaterDrainsFromReadersUntilTheCadenceFlush() throws Exception {
        // A reader pins the slot that holds a four-commit lead: acct-3, new to the view, and three
        // commits of accounts the view's table has. A REPLACE_RANGE empties the day acct-3 came
        // from, and a mid-drain fault's recovery rebuilds the view from the applied base, which no
        // longer holds acct-3's row. The view follows the base over a REPLACE_RANGE band, as the
        // repair of one the drain meets does, so the rebuild drops acct-3's row, which a drop of
        // its day would have frozen. The view's table then never commits acct-3, so the pinned slot lists it past
        // the committed accounts for as long as the reader stays open, and the symbol id the
        // discarded turns interned it at stays stranded.
        //
        // The first drain from there goes straight to the view's table, at the cost of an LV commit
        // and an IN MEMORY restage. The rebuild already derived every commit the pinned lead was
        // built from, so no later drain can bring the table closer to the pinned slot's horizon,
        // and sending each to disk would cost every drain that commit and restage for as long as
        // the pin lasts. Each keeps its rows from readers instead: it joins an un-flushed lead the
        // slot holds unstamped, so reads run disk-only, at no LV commit or restage of its own. The
        // cadence flush lands that lead, and the restage behind it retries the rewind. So the view
        // pays one LV commit and one restage per FLUSH EVERY interval, and its drains keep pace
        // with a base that commits faster than one turn budget per interval.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken lvToken = instance.getLiveViewToken();
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    2026-01-03T09:00:00.000000Z\tacct-3
                    2026-01-04T09:00:00.000000Z\tacct-1
                    2026-01-04T09:10:00.000000Z\tacct-2
                    2026-01-04T09:20:00.000000Z\tacct-1
                    """;
            final int intervals = 3;
            final int commitCount = 8 + 2 * intervals;
            final long[] laterTxns = new long[commitCount];
            final StringSink pinnedSink = new StringSink();
            final StringSink expectedRows = new StringSink();
            expectedRows.put("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    """);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // acct-3 drains on a turn of its own into the un-flushed lead, at the first id past
                // the two committed accounts, and three commits drain on turns of their own into
                // the same lead. The clock stays on the
                // last flush, so nothing flushes.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-03T09:00:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                drainJob(job);
                for (int i = 0; i < 3; i++) {
                    laterTxns[i] = insertAndDrainWalQueue(alternatingAccountCommit(i));
                    drainJob(job);
                }
                Assert.assertEquals(4, instance.getLeadRowCount());

                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // A checkpoint freeze skips the turn the next commit's notification drives,
                    // so the notification of the commit after it drains both in one pass, and
                    // the fault fails the read of the second after the first fed. A live repair
                    // marker declines the restore, so the recovery rebuilds the view from the
                    // applied base, after a REPLACE_RANGE empties acct-3's day: every commit but
                    // acct-3's. It cannot take back the id acct-3 holds, which the pinned slot lists.
                    laterTxns[3] = insertAndDrainWalQueue(alternatingAccountCommit(3));
                    runFrozenTurn(job, instance);
                    Assert.assertEquals("the frozen turn must drain nothing", laterTxns[2], instance.getRefreshedUpToSeqTxn());
                    laterTxns[4] = insertAndDrainWalQueue(alternatingAccountCommit(4));
                    final long emptiedDayTxn = emptyBaseDay3AndDrainWalQueue();
                    writeRepairMarker(instance);
                    fault.arm(1);
                    drainJob(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
                    events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=mid-drain refresh failure]");
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    Assert.assertEquals(emptiedDayTxn, instance.getLastProcessedSeqTxn());
                    for (int i = 0; i < 5; i++) {
                        expectedRows.put(alternatingAccountRow(i));
                    }
                    assertViewRows(expectedRows.toString());
                    assertAccountIdsStandAt(instance, 2, 3);
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // One commit per turn from here, and a backlog of three commits the base
                    // applied. A frozen turn takes their notifications, so the fallback scan
                    // drives the view to the base's head. The clock stands a FLUSH EVERY interval
                    // past the last flush, so a flush is due.
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_COMMITS, 1);
                    int committed = 5;
                    for (; committed < 8; committed++) {
                        laterTxns[committed] = insertAndDrainWalQueue(alternatingAccountCommit(committed));
                    }
                    runFrozenTurn(job, instance);
                    advanceClockToNextRefreshPass();
                    Assert.assertTrue("a flush must be due", currentMicros - instance.getLastFlushTimeUs() >= 100_000);
                    long lvSeqTxn = engine.getTableSequencerAPI().lastTxn(lvToken);

                    // The first drain of the refusal goes straight to the view's table: an LV
                    // commit, and a restage that stops the slot's account horizon at the
                    // committed accounts.
                    Assert.assertTrue("the first drain must refresh the view", job.run());
                    Assert.assertEquals("the first drain must go to the view's table", ++lvSeqTxn, engine.getTableSequencerAPI().lastTxn(lvToken));
                    Assert.assertEquals(laterTxns[5], instance.getLastProcessedSeqTxn());
                    expectedRows.put(alternatingAccountRow(5));
                    assertViewRows(expectedRows.toString());
                    assertViewSymbolTableHoldsEachAccountOnce(2);
                    assertSlotStagedBelowStrandedIds(instance, 2);

                    // The next drain brings the table no closer to the pinned slot's horizon, so it
                    // keeps its row from readers, and the flush due in the same turn lands it and
                    // restages the slot again.
                    Assert.assertTrue("the second drain must refresh the view", job.run());
                    Assert.assertEquals("the due flush must land the kept lead", ++lvSeqTxn, engine.getTableSequencerAPI().lastTxn(lvToken));
                    Assert.assertEquals(laterTxns[6], instance.getLastProcessedSeqTxn());
                    expectedRows.put(alternatingAccountRow(6));
                    assertViewRows(expectedRows.toString());
                    assertViewSymbolTableHoldsEachAccountOnce(2);
                    assertSlotStagedBelowStrandedIds(instance, 2);

                    // From there each interval follows the same course. One drain keeps its row
                    // from readers in an un-flushed lead the slot holds unstamped, with no LV
                    // commit or restage. The view drains every commit the base brings, two per
                    // interval under a one-commit budget, and reads trail it by that lead, as a
                    // coupled view's do. The next interval's first turn drains into the lead too,
                    // and the flush due then lands it in one LV commit, with one restage behind it.
                    int flushed = 7;
                    for (int interval = 0; interval < intervals; interval++) {
                        final long lastProcessed = instance.getLastProcessedSeqTxn();
                        Assert.assertTrue("the drain must refresh the view [interval=" + interval + ']', job.run());
                        Assert.assertEquals(
                                "a drain kept from readers must not commit to the view's table [interval=" + interval + ']',
                                lvSeqTxn,
                                engine.getTableSequencerAPI().lastTxn(lvToken)
                        );
                        Assert.assertEquals("a drain kept from readers must drain the base [interval=" + interval + ']', laterTxns[committed - 1], instance.getRefreshedUpToSeqTxn());
                        Assert.assertEquals(lastProcessed, instance.getLastProcessedSeqTxn());
                        assertLeadKeptFromReaders(instance, 1, 2);
                        assertViewRows(expectedRows.toString());
                        for (int turn = 0; turn < 2; turn++) {
                            Assert.assertFalse("a turn with nothing to drain or flush must report no work [interval=" + interval + ", turn=" + turn + ']', job.run());
                            Assert.assertEquals(lvSeqTxn, engine.getTableSequencerAPI().lastTxn(lvToken));
                            assertLeadKeptFromReaders(instance, 1, 2);
                        }

                        // Two more commits, whose notifications a frozen turn takes, so the
                        // fallback scan drives the view, and the clock moves one interval on.
                        for (int i = 0; i < 2; i++, committed++) {
                            laterTxns[committed] = insertAndDrainWalQueue(alternatingAccountCommit(committed));
                        }
                        runFrozenTurn(job, instance);
                        setCurrentMicros(currentMicros + 100_000);
                        Assert.assertTrue("the next interval must refresh the view [interval=" + interval + ']', job.run());
                        Assert.assertEquals(
                                "one flush per interval must land the kept lead in one LV commit [interval=" + interval + ']',
                                ++lvSeqTxn,
                                engine.getTableSequencerAPI().lastTxn(lvToken)
                        );
                        Assert.assertEquals(laterTxns[committed - 2], instance.getLastProcessedSeqTxn());
                        Assert.assertEquals(0, instance.getLeadRowCount());
                        assertSlotStagedBelowStrandedIds(instance, 2);
                        for (; flushed < committed - 1; flushed++) {
                            expectedRows.put(alternatingAccountRow(flushed));
                        }
                        assertViewRows(expectedRows.toString());
                        assertViewSymbolTableHoldsEachAccountOnce(2);
                    }
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    assertAccountIdsStandAt(instance, 2, 3);

                    // The pinned reader still reads the slot it opened on.
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                }

                // With the pin gone, the next restage takes the stranded id back, and the rest of
                // the backlog drains as un-flushed leads.
                driveRefreshToQuiescence(job);
            }

            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertFalse(instance.isInvalid());
            assertSlotStampedAtTheViewTable(instance);
            expectedRows.put(alternatingAccountRow(commitCount - 1));
            assertViewRows(expectedRows.toString());
            assertViewSymbolTableHoldsEachAccountOnce(2);
            assertAccountCountsMatchTheBase("""
                    acct-1\t10
                    acct-2\t8
                    """);
        });
    }

    @Test
    public void testAReaderPinnedOnALeadTheTableNeverCommitsKeepsTheViewWithinAFlushIntervalOfTheBase() throws Exception {
        // A reader pins the slot that holds a four-commit lead: acct-3, new to the view, and three
        // commits of accounts the view's table has. A REPLACE_RANGE empties the day acct-3 came
        // from, and a mid-drain fault's recovery rebuilds the view from the applied base, which no
        // longer holds acct-3's row. The view follows the base over a REPLACE_RANGE band, as the
        // repair of one the drain meets does, so the rebuild drops acct-3's row, which a drop of
        // its day would have frozen. The view's table then never commits acct-3, so the pinned slot lists it
        // past the committed accounts for as long as the reader stays open, and no later commit
        // brings a new account to take its place.
        //
        // From there the base commits twice per FLUSH EVERY interval under a one-commit turn
        // budget, for six intervals, with the reader open throughout. However long the pin lasts,
        // the view must stay within one interval's commits of the base: in the commits it has made
        // durable, and so in the base WAL it lets go of. Its reads must return exactly the rows it
        // has made durable, and the pinned reader the rows it opened on.
        final int intervals = 6;
        final int commitsPerInterval = 2;
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    2026-01-03T09:00:00.000000Z\tacct-3
                    2026-01-04T09:00:00.000000Z\tacct-1
                    2026-01-04T09:10:00.000000Z\tacct-2
                    2026-01-04T09:20:00.000000Z\tacct-1
                    """;
            final String durableRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    """;
            final int commitCount = 8 + intervals * commitsPerInterval;
            final long[] laterTxns = new long[commitCount];
            final StringSink pinnedSink = new StringSink();
            final StringSink expectedRows = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // acct-3 drains on a turn of its own into the un-flushed lead, at the first id past
                // the two committed accounts, and three commits drain on turns of their own into
                // the same lead. The clock stays on the
                // last flush, so nothing flushes.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-03T09:00:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                drainJob(job);
                for (int i = 0; i < 3; i++) {
                    laterTxns[i] = insertAndDrainWalQueue(alternatingAccountCommit(i));
                    drainJob(job);
                }
                Assert.assertEquals(4, instance.getLeadRowCount());

                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // As testAReaderPinnedOnALeadTheTableNeverCommitsKeepsLaterDrainsFromReadersUntilTheCadenceFlush:
                    // the recovery rebuilds the view from the applied base, which a REPLACE_RANGE
                    // emptied of acct-3's row, so the id acct-3 holds stays stranded behind the
                    // pinned slot.
                    laterTxns[3] = insertAndDrainWalQueue(alternatingAccountCommit(3));
                    runFrozenTurn(job, instance);
                    Assert.assertEquals("the frozen turn must drain nothing", laterTxns[2], instance.getRefreshedUpToSeqTxn());
                    laterTxns[4] = insertAndDrainWalQueue(alternatingAccountCommit(4));
                    final long emptiedDayTxn = emptyBaseDay3AndDrainWalQueue();
                    writeRepairMarker(instance);
                    fault.arm(1);
                    drainJob(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
                    events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=mid-drain refresh failure]");
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    Assert.assertEquals(emptiedDayTxn, instance.getLastProcessedSeqTxn());
                    assertAccountIdsStandAt(instance, 2, 3);

                    // One commit per turn from here, and a backlog of three commits the base
                    // applied. A frozen turn takes their notifications, so the fallback scan
                    // drives the view to the base's head.
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_COMMITS, 1);
                    int committed = 5;
                    for (; committed < 8; committed++) {
                        laterTxns[committed] = insertAndDrainWalQueue(alternatingAccountCommit(committed));
                    }
                    runFrozenTurn(job, instance);
                    advanceClockToNextRefreshPass();

                    // Each interval the job runs four turns, more than the commits the base brings,
                    // then the base commits twice and the clock moves one interval on.
                    for (int interval = 0; interval < intervals; interval++) {
                        for (int turn = 0; turn < 4; turn++) {
                            job.run();
                        }
                        final long baseHead = engine.getTableSequencerAPI().lastTxn(baseToken);
                        final long lastProcessed = instance.getLastProcessedSeqTxn();
                        Assert.assertTrue(
                                "the view must stay within one interval's commits of the base [interval=" + interval
                                        + ", baseHead=" + baseHead + ", lastProcessed=" + lastProcessed + ']',
                                baseHead - lastProcessed <= commitsPerInterval
                        );
                        final long lvConsumed = instance.getStateReader().getLvConsumedSeqTxn();
                        Assert.assertTrue(
                                "the view must let go of the base WAL it has consumed [interval=" + interval
                                        + ", baseHead=" + baseHead + ", lvConsumed=" + lvConsumed + ']',
                                baseHead - lvConsumed <= commitsPerInterval
                        );
                        expectedRows.clear();
                        expectedRows.put(durableRows);
                        for (int i = 0; i < committed && laterTxns[i] <= lastProcessed; i++) {
                            expectedRows.put(alternatingAccountRow(i));
                        }
                        assertViewRows(expectedRows.toString());
                        cursor.toTop();
                        println(factory.getMetadata(), cursor, pinnedSink);
                        TestUtils.assertEquals(pinnedRows, pinnedSink);
                        for (int i = 0; i < commitsPerInterval; i++, committed++) {
                            laterTxns[committed] = insertAndDrainWalQueue(alternatingAccountCommit(committed));
                        }
                        setCurrentMicros(currentMicros + 100_000);
                    }
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    assertAccountIdsStandAt(instance, 2, 3);
                }

                // With the pin gone, the next flush's rebuild takes the stranded id back.
                driveRefreshToQuiescence(job);
            }

            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertFalse(instance.isInvalid());
            assertSlotStampedAtTheViewTable(instance);
            Assert.assertEquals(engine.getTableSequencerAPI().lastTxn(baseToken), instance.getLastProcessedSeqTxn());
            expectedRows.clear();
            expectedRows.put(durableRows);
            for (int i = 0; i < commitCount; i++) {
                expectedRows.put(alternatingAccountRow(i));
            }
            assertViewRows(expectedRows.toString());
            assertViewSymbolTableHoldsEachAccountOnce(2);
            assertAccountCountsMatchTheBase("""
                    acct-1\t13
                    acct-2\t11
                    """);
        });
    }

    @Test
    public void testAReaderPinnedOnALeadTheTableNeverCommitsShowsNoDrainAboveAFlushThatLandedNothing() throws Exception {
        // As testAReaderPinnedOnALeadTheTableNeverCommitsKeepsLaterDrainsFromReadersUntilTheCadenceFlush:
        // a reader pins a slot that lists acct-3, which the view's table never commits, so the view
        // keeps its drains from readers, and the cadence flush lands them and restages the slot.
        //
        // Something else holds the view's table writer when one such flush runs, so its inline apply
        // lands nothing, and the flush restages nothing: reads return the table as it stands. The
        // next drain finds the tier stale, flushes its row behind the pending block, where the held
        // writer leaves it too, and restages the slot from the table as it stands, stamped with the
        // table's applied seqTxn, below both blocks. The drain after it finds the view's WAL two
        // blocks ahead of its table, and has to keep its rows from readers as well. Published as a
        // lead readers can see, they would pass the slot's fence and be served on top of the table
        // and the slot, above the pending blocks' rows, which neither holds: a read would return
        // later rows without the earlier ones, with running totals that count rows it does not show.
        // Reads return the table as it stands instead, until the next cadence flush lands the blocks
        // with the kept rows.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken lvToken = instance.getLiveViewToken();
            final SeqTxnTracker lvTracker = engine.getTableSequencerAPI().getTxnTracker(lvToken);
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    2026-01-03T09:00:00.000000Z\tacct-3
                    2026-01-04T09:00:00.000000Z\tacct-1
                    2026-01-04T09:10:00.000000Z\tacct-2
                    2026-01-04T09:20:00.000000Z\tacct-1
                    """;
            final String sevenCommitRows = fourRowsThenAlternatingAccountRows(7);
            final long[] laterTxns = new long[12];
            final StringSink pinnedSink = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // acct-3 and three more commits drain into one un-flushed lead.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-03T09:00:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                drainJob(job);
                for (int i = 0; i < 3; i++) {
                    laterTxns[i] = insertAndDrainWalQueue(alternatingAccountCommit(i));
                    drainJob(job);
                }
                Assert.assertEquals(4, instance.getLeadRowCount());

                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // The recovery rebuilds the view from the applied base, which a REPLACE_RANGE
                    // emptied of acct-3's row, so the id acct-3 holds stays stranded behind the
                    // pinned slot.
                    laterTxns[3] = insertAndDrainWalQueue(alternatingAccountCommit(3));
                    runFrozenTurn(job, instance);
                    laterTxns[4] = insertAndDrainWalQueue(alternatingAccountCommit(4));
                    final long emptiedDayTxn = emptyBaseDay3AndDrainWalQueue();
                    writeRepairMarker(instance);
                    fault.arm(1);
                    drainJob(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
                    Assert.assertEquals(emptiedDayTxn, instance.getLastProcessedSeqTxn());
                    assertAccountIdsStandAt(instance, 2, 3);

                    // One commit per turn over a backlog of three, with a flush due: the first drain
                    // goes to the view's table, the second keeps its row from readers and the flush
                    // due in the same turn lands it, and the third keeps its row from readers.
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_COMMITS, 1);
                    int committed = 5;
                    for (; committed < 8; committed++) {
                        laterTxns[committed] = insertAndDrainWalQueue(alternatingAccountCommit(committed));
                    }
                    runFrozenTurn(job, instance);
                    advanceClockToNextRefreshPass();
                    for (int turn = 0; turn < 3; turn++) {
                        Assert.assertTrue("the drain must refresh the view [turn=" + turn + ']', job.run());
                    }
                    Assert.assertEquals(laterTxns[6], instance.getLastProcessedSeqTxn());
                    assertLeadKeptFromReaders(instance, 1, 2);
                    assertViewRows(sevenCommitRows);

                    // Two more commits, whose notifications a frozen turn takes, and the clock moves
                    // one interval on.
                    for (int i = 0; i < 2; i++, committed++) {
                        laterTxns[committed] = insertAndDrainWalQueue(alternatingAccountCommit(committed));
                    }
                    runFrozenTurn(job, instance);
                    setCurrentMicros(currentMicros + 100_000);
                    // The lock reason is the WAL apply's own, which the inline apply takes for a
                    // concurrent holder and returns from without suspending the table.
                    try (TableWriter ignore = engine.getWriterUnsafe(lvToken, TableUtils.WAL_2_TABLE_WRITE_REASON)) {
                        // The turn drains a commit into the kept lead, and the due flush commits the
                        // lead's two rows to the view's WAL, where the held writer leaves them. The
                        // flush restages nothing, and leaves the slot out of the read path.
                        Assert.assertTrue("the flush must refresh the view", job.run());
                        Assert.assertEquals(laterTxns[8], instance.getLastProcessedSeqTxn());
                        Assert.assertEquals(
                                "the held writer must leave the flush's block committed but unapplied",
                                1,
                                lvTracker.getSeqTxn() - lvTracker.getWriterTxn()
                        );
                        Assert.assertEquals(0, instance.getLeadRowCount());
                        Assert.assertTrue("a flush that landed nothing must leave the tier stale", instance.isTierStale());
                        Assert.assertEquals(
                                "a flush that landed nothing must not restage the slot",
                                Numbers.LONG_NULL,
                                instance.getInMemoryTier().getSlot(instance.getInMemoryTier().getPublishedIdx()).lvSeqTxn()
                        );
                        assertViewRows(sevenCommitRows);

                        // The next drain, within the interval, finds the tier stale. It flushes its
                        // row to the view's WAL behind the pending block, where the held writer
                        // leaves it as well, and restages the slot from the table as it stands.
                        Assert.assertTrue("the drain must refresh the view", job.run());
                        Assert.assertEquals(laterTxns[9], instance.getLastProcessedSeqTxn());
                        Assert.assertEquals(
                                "the held writer must leave the drain's block committed but unapplied",
                                2,
                                lvTracker.getSeqTxn() - lvTracker.getWriterTxn()
                        );
                        Assert.assertFalse("the restage must clear the tier-stale marking", instance.isTierStale());
                        assertSlotStagedBelowStrandedIds(instance, 2);
                        assertViewRows(sevenCommitRows);

                        // The drain after it finds the view's WAL two blocks ahead of its table.
                        laterTxns[10] = insertAndDrainWalQueue(alternatingAccountCommit(10));
                        Assert.assertTrue("the drain must refresh the view", job.run());
                        Assert.assertEquals(laterTxns[10], instance.getRefreshedUpToSeqTxn());
                        assertViewRows(sevenCommitRows);
                        assertLeadKeptFromReaders(instance, 1, 2);
                    }

                    // With the writer free, nothing lands the blocks ahead of the cadence flush, and
                    // reads keep returning the table as it stands.
                    job.run();
                    assertViewRows(sevenCommitRows);
                    setCurrentMicros(currentMicros + 100_000);
                    Assert.assertTrue("the flush must refresh the view", job.run());
                    Assert.assertEquals(
                            "the flush must land the pending blocks with its own",
                            lvTracker.getSeqTxn(),
                            lvTracker.getWriterTxn()
                    );
                    Assert.assertEquals(laterTxns[10], instance.getLastProcessedSeqTxn());
                    assertSlotStagedBelowStrandedIds(instance, 2);
                    assertViewRows(fourRowsThenAlternatingAccountRows(11));
                    assertViewSymbolTableHoldsEachAccountOnce(2);

                    // The pinned reader still reads the slot it opened on.
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                }

                // With the pin gone, the next drain takes the stranded id back.
                laterTxns[11] = insertAndDrainWalQueue(alternatingAccountCommit(11));
                driveRefreshToQuiescence(job);
            }

            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertFalse(instance.isInvalid());
            Assert.assertEquals(laterTxns[11], instance.getLastProcessedSeqTxn());
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(fourRowsThenAlternatingAccountRows(12));
            assertViewSymbolTableHoldsEachAccountOnce(2);
            assertAccountCountsMatchTheBase("""
                    acct-1\t9
                    acct-2\t7
                    """);
        });
    }

    @Test
    public void testAReaderPinnedOnALeadTheTableNeverCommitsShowsNoDrainAboveADrainToDiskThatLandedNothing() throws Exception {
        // As testAReaderPinnedOnALeadTheTableNeverCommitsKeepsLaterDrainsFromReadersUntilTheCadenceFlush:
        // a reader pins a slot that lists acct-3, which the view's table never commits, so the first
        // drain behind the recovery goes straight to the view's table and restages the slot.
        //
        // Something else holds the view's table writer, so that drain's inline apply lands nothing,
        // and the restage stages the slot from the table as it stands, without the drain's block.
        // The next drain finds the view's WAL a block ahead of its table, and no flush due, and has
        // to keep its rows from readers. Published as a lead readers can see, they would be served
        // on top of the table and the slot, above the pending block's row, which neither holds.
        // Reads return the table as it stands instead, until the cadence flush lands the block with
        // the kept rows. The view's FLUSH EVERY is longer than the step the clock takes to the first
        // drain, so no cadence flush runs in between.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView("1s");
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken lvToken = instance.getLiveViewToken();
            final SeqTxnTracker lvTracker = engine.getTableSequencerAPI().getTxnTracker(lvToken);
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    2026-01-03T09:00:00.000000Z\tacct-3
                    2026-01-04T09:00:00.000000Z\tacct-1
                    2026-01-04T09:10:00.000000Z\tacct-2
                    2026-01-04T09:20:00.000000Z\tacct-1
                    """;
            final String fiveCommitRows = fourRowsThenAlternatingAccountRows(5);
            final long[] laterTxns = new long[9];
            final StringSink pinnedSink = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The four rows coalesce into leads the one-second cadence has yet to flush in
                // full, so a pass one interval later flushes what is left.
                setCurrentMicros(currentMicros + 1_000_000);
                drainJob(job);
                Assert.assertEquals(0, instance.getLeadRowCount());

                // acct-3 and three more commits drain into one un-flushed lead.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-03T09:00:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                drainJob(job);
                for (int i = 0; i < 3; i++) {
                    laterTxns[i] = insertAndDrainWalQueue(alternatingAccountCommit(i));
                    drainJob(job);
                }
                Assert.assertEquals(4, instance.getLeadRowCount());

                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // The recovery rebuilds the view from the applied base, which a REPLACE_RANGE
                    // emptied of acct-3's row, so the id acct-3 holds stays stranded behind the
                    // pinned slot.
                    laterTxns[3] = insertAndDrainWalQueue(alternatingAccountCommit(3));
                    runFrozenTurn(job, instance);
                    laterTxns[4] = insertAndDrainWalQueue(alternatingAccountCommit(4));
                    final long emptiedDayTxn = emptyBaseDay3AndDrainWalQueue();
                    writeRepairMarker(instance);
                    fault.arm(1);
                    drainJob(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
                    Assert.assertEquals(emptiedDayTxn, instance.getLastProcessedSeqTxn());
                    assertAccountIdsStandAt(instance, 2, 3);

                    // One commit per turn over a backlog of three, with no flush due.
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_COMMITS, 1);
                    for (int committed = 5; committed < 8; committed++) {
                        laterTxns[committed] = insertAndDrainWalQueue(alternatingAccountCommit(committed));
                    }
                    runFrozenTurn(job, instance);
                    advanceClockToNextRefreshPass();
                    Assert.assertTrue("no flush may be due", currentMicros - instance.getLastFlushTimeUs() < 1_000_000);
                    // The lock reason is the WAL apply's own, which the inline apply takes for a
                    // concurrent holder and returns from without suspending the table.
                    try (TableWriter ignore = engine.getWriterUnsafe(lvToken, TableUtils.WAL_2_TABLE_WRITE_REASON)) {
                        // The first drain goes to the view's table, where the held writer leaves its
                        // block, and the restage behind it stages the slot from the table as it stands.
                        Assert.assertTrue("the drain must refresh the view", job.run());
                        Assert.assertEquals(laterTxns[5], instance.getLastProcessedSeqTxn());
                        Assert.assertEquals(
                                "the held writer must leave the drain's block committed but unapplied",
                                1,
                                lvTracker.getSeqTxn() - lvTracker.getWriterTxn()
                        );
                        Assert.assertEquals(0, instance.getLeadRowCount());
                        assertSlotStagedBelowStrandedIds(instance, 2);
                        assertViewRows(fiveCommitRows);

                        // The next drain finds the view's WAL a block ahead of its table.
                        Assert.assertTrue("the drain must refresh the view", job.run());
                        Assert.assertEquals(laterTxns[6], instance.getRefreshedUpToSeqTxn());
                        assertViewRows(fiveCommitRows);
                        assertLeadKeptFromReaders(instance, 1, 2);
                    }

                    // With the writer free, the next drain joins the kept lead, and nothing lands the
                    // block ahead of the cadence flush.
                    Assert.assertTrue("the drain must refresh the view", job.run());
                    Assert.assertEquals(laterTxns[7], instance.getRefreshedUpToSeqTxn());
                    assertLeadKeptFromReaders(instance, 2, 2);
                    assertViewRows(fiveCommitRows);
                    setCurrentMicros(currentMicros + 1_000_000);
                    Assert.assertTrue("the flush must refresh the view", job.run());
                    Assert.assertEquals(
                            "the flush must land the pending block with its own",
                            lvTracker.getSeqTxn(),
                            lvTracker.getWriterTxn()
                    );
                    Assert.assertEquals(laterTxns[7], instance.getLastProcessedSeqTxn());
                    assertSlotStagedBelowStrandedIds(instance, 2);
                    assertViewRows(fourRowsThenAlternatingAccountRows(8));
                    assertViewSymbolTableHoldsEachAccountOnce(2);

                    // The pinned reader still reads the slot it opened on.
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                }

                // With the pin gone, the next drain takes the stranded id back, and the pass one
                // interval later flushes its lead.
                laterTxns[8] = insertAndDrainWalQueue(alternatingAccountCommit(8));
                driveRefreshToQuiescence(job);
                setCurrentMicros(currentMicros + 1_000_000);
                driveRefreshToQuiescence(job);
            }

            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertFalse(instance.isInvalid());
            Assert.assertEquals(laterTxns[8], instance.getLastProcessedSeqTxn());
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(fourRowsThenAlternatingAccountRows(9));
            assertViewSymbolTableHoldsEachAccountOnce(2);
            assertAccountCountsMatchTheBase("""
                    acct-1\t8
                    acct-2\t5
                    """);
        });
    }

    @Test
    public void testAGateRecoveryWhoseDrainIsKeptFromReadersEndsTheRetryStreak() throws Exception {
        // A reader pins the slot that holds a two-account lead when a mid-drain fault discards
        // it, which leaves symbol ids the restore cannot take back. The retry goes straight to
        // the view's table past them and faults mid-drain as well, and the recovery behind it
        // fails, which leaves the window-state debt. The next turn the refresh-retry backoff lets
        // through recovers at the gate and then drains: the drain that went to disk in this FLUSH
        // EVERY interval faulted, so it brought the table no closer to the pinned slot's horizon,
        // and this one keeps its rows from readers instead of going to disk. It still drains every
        // commit the two faults stopped, so it gets the view past them and ends the flush-retry
        // streak they started, though no read sees its rows until the cadence flush lands them.
        // The view's FLUSH EVERY is longer than the backoff, so the turn falls in the interval the
        // faulting drain went to disk in.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView("1s");
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    2026-01-02T09:20:00.000000Z\tacct-3
                    2026-01-02T09:30:00.000000Z\tacct-4
                    """;
            final String durableRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    """;
            final String retriedRows = """
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1
                    2026-01-02T10:00:00.000000Z\tacct-7\t256.0\t1
                    """;
            final StringSink pinnedSink = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The four rows coalesce into leads the one-second cadence has yet to flush in
                // full, so a pass one interval later flushes what is left.
                setCurrentMicros(currentMicros + 1_000_000);
                drainJob(job);
                Assert.assertEquals(0, instance.getLeadRowCount());
                final long durableSeqTxn = instance.getLastProcessedSeqTxn();
                Assert.assertEquals(engine.getTableSequencerAPI().lastTxn(baseToken), durableSeqTxn);

                // acct-3 and acct-4 drain on turns of their own into one un-flushed lead, at the
                // first two ids past the two committed accounts. The clock stays on the last
                // flush, so nothing flushes.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                drainJob(job);
                execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                drainWalQueue();
                drainJob(job);
                Assert.assertEquals(2, instance.getLeadRowCount());

                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // As insertThreeAndFailMidDrain: acct-5 drains on a turn of its own, into the
                    // other slot, the next two coalesce behind it, and the fault fails the read of
                    // the last one after acct-6 fed. The restore discards four interned accounts,
                    // and the pinned slot keeps two of them.
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                    drainWalQueue();
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)");
                    execute("INSERT INTO tx VALUES ('2026-01-02T10:00:00.000000Z', 'acct-7', 256.0)");
                    drainWalQueue();
                    final long firstFaultUs = currentMicros;
                    fault.arm(2);
                    drainJob(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
                    events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    assertAccountIdsStandAt(instance, 2, 6);
                    Assert.assertEquals("the streak starts at the first fault", firstFaultUs, instance.getFlushRetryStartUs());

                    // The retry goes straight to the view's table past the stranded ids, and fails
                    // the read of acct-4's commit after acct-3 fed. The recovery behind it fails
                    // too, so the turn leaves the window-state debt.
                    advanceClockToNextRefreshPass();
                    final long routeUs = currentMicros;
                    fault.arm(1);
                    fault.armTimelineOpen();
                    fault.armAppliedScan();
                    job.run();
                    Assert.assertTrue("the retry's segment read must have been failed", fault.hasFired());
                    Assert.assertFalse("the recovery's restore must have been failed", fault.isTimelineOpenArmed());
                    Assert.assertTrue("the recovery's rebuild must have been failed", fault.hasAppliedScanFired());
                    Assert.assertTrue("the failed recovery must leave the window-state debt", instance.isWindowStateDirty());
                    Assert.assertEquals(durableSeqTxn, instance.getLastProcessedSeqTxn());
                    final int retryCount = instance.getFlushRetryCount();
                    Assert.assertTrue("the failed recovery is charged", retryCount > 0);
                    Assert.assertEquals("the streak still runs from the first fault", firstFaultUs, instance.getFlushRetryStartUs());

                    // The next turn the backoff lets through falls in the interval the retry went
                    // to disk in. Its gate restores the runtime, and its drain keeps its rows from
                    // readers: the retry faulted, so it committed nothing that brings the table
                    // closer to the pinned slot's horizon, and it stopped on no turn budget. The
                    // drain gets the view past every commit the two faults stopped, into a lead the
                    // slot holds unstamped, so the streak ends while reads still serve the durable
                    // rows alone.
                    advanceClockToNextRefreshPass();
                    Assert.assertTrue("the gate turn must fall in the retry's FLUSH EVERY interval", currentMicros - routeUs < 1_000_000);
                    Assert.assertTrue("the gate turn must refresh the view", job.run());
                    Assert.assertFalse("the gate's recovery must settle the window-state debt", instance.isWindowStateDirty());
                    events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");
                    Assert.assertEquals("the drain must get past the faulting commits", engine.getTableSequencerAPI().lastTxn(baseToken), instance.getRefreshedUpToSeqTxn());
                    Assert.assertEquals("no flush may land the kept rows yet", durableSeqTxn, instance.getLastProcessedSeqTxn());
                    Assert.assertEquals("the drain that got past the faults ends the streak", 0, instance.getFlushRetryCount());
                    Assert.assertEquals(Numbers.LONG_NULL, instance.getFlushRetryStartUs());
                    assertLeadKeptFromReaders(instance, 5, 2);
                    assertViewRows(durableRows);
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // The next interval's cadence flush lands the kept rows, once. The table then
                    // holds every account the pinned slot lists, so the restage behind the flush
                    // takes the stranded ids back with the reader still open.
                    setCurrentMicros(routeUs + 1_000_000);
                    Assert.assertTrue("the next interval must refresh the view", job.run());
                    assertViewRows(durableRows + retriedRows);
                    Assert.assertEquals(engine.getTableSequencerAPI().lastTxn(baseToken), instance.getLastProcessedSeqTxn());
                    Assert.assertEquals(0, instance.getFlushRetryCount());
                    Assert.assertEquals(Numbers.LONG_NULL, instance.getFlushRetryStartUs());
                    events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
                    assertAccountIdsStandAt(instance, 7, 7);
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                }

                driveRefreshToQuiescence(job);
            }

            Assert.assertFalse(instance.isInvalid());
            Assert.assertEquals("the two injected faults", 2, instance.getRefreshFaultCount());
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(durableRows + retriedRows);
            assertViewSymbolTableHoldsEachAccountOnce(7);
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    acct-6\t1
                    acct-7\t1
                    """);
        });
    }

    @Test
    public void testALateRowHandOffThatFindsNoBaseReaderKeepsTheLeadsNewAccountLabel() throws Exception {
        assertMemoryLeak(() -> assertLeadKeepsItsNewAccountLabelBehindALateRowHandOffThatFindsNoBaseReader(false));
    }

    @Test
    public void testALateRowHandOffThatFindsNoBaseReaderKeepsTheLeadsNewAccountLabelWhileItsRetryIsParked() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> assertLeadKeepsItsNewAccountLabelBehindALateRowHandOffThatFindsNoBaseReader(true));
    }

    @Test
    public void testARepairParkedBehindAMidDrainRestoreDefersTheSymbolRewind() throws Exception {
        // A mid-drain restore whose replay of the gap meets an out-of-order commit hands off to
        // the out-of-order repair, and a repair that parks on its turn budget is still attached
        // to the view when the restore restages the tier. The restaged slot is not stale and the
        // view counts no lead, while the symbol cache holds the id the discarded turn interned
        // its new account at, one past the table's committed count. That id is not stranded:
        // the parked repair stands on an uncommitted replacement that reaches the same commit,
        // and its own commit gives the account that very id. So the rewind the restage attempts
        // has to stand down for as long as the repair is parked.
        //
        // No read tells the two apart: the restaged slot holds committed ids only, no turn
        // drains while the repair is parked, and the drain after it anchors the cache on the
        // table's count again. So the case asserts the id the cache holds while the repair is
        // parked, and that nothing logged a rewind.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(fault.facade(), () -> {
            // A deduplicating base, which is what leaves an out-of-order commit in the replay
            // gap. See testARestartRestoreWhoseParkedRepairEndsTheTurn.
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(O3_IN_THE_REPLAY_GAP);
            assertViewRows(O3_GAP_OUTPUT);
            final LiveViewInstance instance = instance("lv");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The first commit drains on its own turn, and the next two coalesce behind it,
                // so the fault strikes after the failing turn fed the second: the one that
                // brings acct-2, an account the view's table has never held.
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:00:00.000000Z', 'acct-1', 1.0)");
                drainWalQueue();
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:10:00.000000Z', 'acct-2', 2.0)");
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:20:00.000000Z', 'acct-1', 4.0)");
                drainWalQueue();
                runOnePass(job);
                assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_FIRST_ROW_OUTPUT);
                assertAccountIdsStandAt(instance, 1, 1);

                fault.arm(1);
                runOnePass(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertEquals(
                        "the failing turn's own recovery must have restored the runtime",
                        1,
                        instance.getCheckpointRuntimeRestores()
                );
                Assert.assertNotNull(
                        "the restore must leave the repair it handed off to parked on the view",
                        instance.getSuspendedRepair()
                );
                Assert.assertFalse("the restore must have restaged the tier behind the parked repair", instance.isTierStale());
                events.assertLoggedRE(LiveViewEvent.O3_REPAIR_YIELDED, "\\[view=lv, turns=1,");
                // The restage ran with the repair attached, so acct-2 keeps the id the
                // discarded turn interned it at, one past the table's only account.
                assertAccountIdsStandAt(instance, 1, 2);
                events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_FIRST_ROW_OUTPUT);

                driveRefreshToQuiescence(job);
            }

            // The repair finished across the turns after it. Its replacement reached the commits
            // the failed turn was draining, so it committed acct-2 at the id the cache held for
            // it, and no rebuild found an id to take back.
            Assert.assertNull(instance.getSuspendedRepair());
            Assert.assertFalse(instance.isWindowStateDirty());
            Assert.assertFalse(instance.isInvalid());
            Assert.assertEquals("the injected mid-drain failure is the one fault", 1, instance.getRefreshFaultCount());
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_REBUILDING_TIER);
            assertAccountIdsStandAt(instance, 2, 2);
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_FIRST_ROW_OUTPUT + """
                    2026-01-04T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-04T09:20:00.000000Z\tacct-1\t5.0\t2
                    """);
            assertAccountCountsMatchTheBase("""
                    acct-1\t9
                    acct-2\t1
                    """);
            assertAccountRowsMatchTheBase("acct-2", "2026-01-04T09:10:00.000000Z\tacct-2\n");
        });
    }

    @Test
    public void testATierRebuildOverUnappliedViewBlocksDefersTheSymbolRewind() throws Exception {
        // A turn that finds the tier marked for a rebuild flushes its row straight to the view's
        // WAL and restages the slot from the view's table. Under a held writer neither that
        // block nor the one before it applies, so the restaged slot is not stale, the view
        // counts no lead and no repair is parked, while the symbol cache stands two ids past
        // the table's committed count: the ids the two blocks' accounts were interned at, and
        // will be committed at once the blocks land. Only the view's own WAL tells those ids
        // from the ones a discarded turn leaves behind, so the rewind that rebuild attempts has
        // to find the blocks pending and stand down. A rewind there would hand the next new
        // account an id one of the pending accounts is about to be committed at.
        //
        // No read shows it: whatever lands the pending blocks next, a retry of their apply or a
        // later flush's own, either rebuilds the slot from the table or takes it out of the read
        // path. So the case asserts the ids the cache still holds behind that rebuild, and that
        // nothing logged a rewind.
        assertMemoryLeak(() -> {
            createBase("");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken viewToken = instance.getLiveViewToken();
            final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            final LiveViewSymbolCache symbolCache = instance.getInMemoryTier().getSymbolCache();
            final String sixRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    """;
            final String fourAccounts = """
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    """;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The lock reason is the WAL apply's own, which the inline apply takes for a
                // concurrent holder and returns from without suspending the table.
                try (TableWriter ignore = engine.getWriterUnsafe(viewToken, TableUtils.WAL_2_TABLE_WRITE_REASON)) {
                    // The first held flush lands nothing, so it takes the tier out of the read
                    // path and marks it for a rebuild.
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    Assert.assertTrue("a flush whose apply landed nothing must mark the tier for a rebuild", instance.isTierStale());
                    // The second turn finds the tier so, flushes its row straight to the WAL and
                    // restages the slot from the table as it stands, without either block.
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(
                            "the two held flushes must leave two blocks committed but unapplied",
                            2,
                            viewTracker.getSeqTxn() - viewTracker.getWriterTxn()
                    );
                    Assert.assertFalse("the second held flush must have restaged the slot from the table", instance.isTierStale());
                    Assert.assertEquals(0, instance.getLeadRowCount());
                    assertNoRefreshFaults("lv");

                    // The pending blocks own the two ids past the table's two accounts.
                    assertAccountIdsStandAt(instance, 2, 4);
                    try (TableReader reader = getReader("lv")) {
                        final int accountCol = reader.getMetadata().getColumnIndex("account_id");
                        TestUtils.assertEquals("acct-3", symbolCache.newSymbolValueOf(accountCol, 2));
                        TestUtils.assertEquals("acct-4", symbolCache.newSymbolValueOf(accountCol, 3));
                    }
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    assertViewTrailsAtTheFourAppliedRows();
                }

                // The writer is free: the next pass lands both blocks, at the ids their accounts
                // were interned at, and rebuilds the slot behind them.
                driveRefreshToQuiescence(job);
                Assert.assertEquals("both blocks must have landed", viewTracker.getSeqTxn(), viewTracker.getWriterTxn());
                assertAccountIdsStandAt(instance, 4, 4);
                assertViewRows(sixRows);
                assertAccountCountsMatchTheBase(fourAccounts);

                // One more account: the next id past the committed ones goes to it.
                execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
            assertNoRefreshFaults("lv");
            assertAccountIdsStandAt(instance, 5, 5);
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(sixRows + "2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1\n");
            assertAccountCountsMatchTheBase(fourAccounts + "acct-5\t1\n");
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            assertAccountRowsMatchTheBase("acct-4", "2026-01-02T09:30:00.000000Z\tacct-4\n");
            assertAccountRowsMatchTheBase("acct-5", "2026-01-02T09:40:00.000000Z\tacct-5\n");
        });
    }

    @Test
    public void testALeadFlushKeepsAccountsOnTheirIdsBehindAFailedRebuildOverABaseThatLostADay() throws Exception {
        // A lead flush whose ids are out of step with the view's table at an unchanged symbol
        // count. A lead meets the new accounts in the order the base's WAL committed them, and
        // so does every pass that derives a discarded lead again, so the view's WAL writer can
        // hold one of them ahead of that order only from a pass that read the applied base
        // instead. Here that pass is the whole-view rebuild a failed restore falls back to,
        // over a base that has dropped the day that brought the earlier account, which no reader
        // has seen: the rebuild appends the later account alone, fails further on, and the
        // rolled-back writer goes back to the pool still holding it. The flush of the lead the next turn derives from
        // the WAL then commits the later account first, although the lead interned the earlier
        // one first. The ids the slot holds would swap the two accounts' labels, so the flush
        // has to compare the values themselves and leave the slot un-stamped.
        final AtomicReference<String> baseDir = new AtomicReference<>();
        // -1 disarmed; otherwise the reads of the base's WAL timestamp column still to skip.
        final AtomicInteger walReadCountdown = new AtomicInteger(-1);
        final AtomicBoolean isTimelineOpenArmed = new AtomicBoolean();
        final AtomicBoolean isLastDayOpenArmed = new AtomicBoolean();
        final AtomicBoolean isErrnoPending = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                // Every fault reports a missing file, so the failed restore falls back to the
                // rebuild at once rather than retrying.
                return isErrnoPending.compareAndSet(true, false) ? CairoException.ERRNO_FILE_DOES_NOT_EXIST : super.errno();
            }

            @Override
            public long openRO(LPSZ name) {
                final String dir = baseDir.get();
                if (dir != null && Utf8s.containsAscii(name, dir)) {
                    if (Utf8s.containsAscii(name, "wal")) {
                        // The lead drain's read of one base commit.
                        if (Utf8s.endsWithAscii(name, "created_at.d")
                                && walReadCountdown.get() >= 0
                                && walReadCountdown.getAndDecrement() == 0) {
                            isErrnoPending.set(true);
                            return -1;
                        }
                    } else if (isLastDayOpenArmed.get()
                            && Utf8s.containsAscii(name, "2026-01-05")
                            && Utf8s.endsWithAscii(name, "amount.d")
                            && isLastDayOpenArmed.compareAndSet(true, false)) {
                        // The rebuild's scan of the applied base reaches the last day only after
                        // it appended every row of the days before.
                        isErrnoPending.set(true);
                        return -1;
                    }
                }
                return super.openRO(name);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                // The restore's first open of the timeline, which maps its superblock.
                if (isTimelineOpenArmed.get()
                        && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TIMELINE_FILE_NAME)
                        && isTimelineOpenArmed.compareAndSet(true, false)) {
                    isErrnoPending.set(true);
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("");
            createView();
            baseDir.set(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            final long durableSeqTxn = instance("lv").getLastProcessedSeqTxn();
            // The view keeps acct-A's row: its drain read the commit from the base's WAL and
            // walked past the DROP PARTITION behind it.
            final String eightRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-2\t0.5\t1
                    2026-01-03T09:00:00.000000Z\tacct-A\t16.0\t1
                    2026-01-04T09:00:00.000000Z\tacct-B\t32.0\t1
                    2026-01-05T09:00:00.000000Z\tacct-1\t64.0\t1
                    """;
            final String fourAccounts = """
                    acct-1\t4
                    acct-2\t2
                    acct-A\t1
                    acct-B\t1
                    """;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // An acct-2 commit drains on a turn of its own into the un-flushed lead. acct-A
                // and acct-B each open a day, a third commit opens the day after, and the base
                // then drops acct-A's day. The clock stays on the last flush, so nothing flushes
                // on the cadence before the fault, which fails the read of the third commit in the
                // turn that fed acct-A and acct-B, so no reader has seen either. The recovery
                // stores the lead, which readers have seen, as the base dropped a day since the
                // watermark. Both recoveries behind it fail: the restore on its first open of the
                // timeline, and the rebuild on the last day of the applied base, after it appended
                // acct-B to the view's WAL writer without ever meeting acct-A.
                setCurrentMicros(instance("lv").getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-2', 0.5)");
                execute("INSERT INTO tx VALUES ('2026-01-03T09:00:00.000000Z', 'acct-A', 16.0)");
                execute("INSERT INTO tx VALUES ('2026-01-04T09:00:00.000000Z', 'acct-B', 32.0)");
                execute("INSERT INTO tx VALUES ('2026-01-05T09:00:00.000000Z', 'acct-1', 64.0)");
                execute("ALTER TABLE tx DROP PARTITION LIST '2026-01-03'");
                drainWalQueue();
                walReadCountdown.set(3);
                isTimelineOpenArmed.set(true);
                isLastDayOpenArmed.set(true);
                drainJob(job);
                Assert.assertEquals("the mid-drain segment read must have been failed", -1, walReadCountdown.get());
                Assert.assertFalse("the recovery's restore must have been failed", isTimelineOpenArmed.get());
                Assert.assertFalse("the recovery's rebuild must have been failed on the last day", isLastDayOpenArmed.get());
                final LiveViewInstance recovering = instance("lv");
                Assert.assertTrue("the failed recovery must leave the window-state debt", recovering.isWindowStateDirty());
                Assert.assertEquals(durableSeqTxn + 1, recovering.getLastProcessedSeqTxn());
                // The failed turn interned acct-A and acct-B past the committed accounts, so the
                // recovery's flush of the acct-2 lead finds the slot's ids out of step as well.
                Assert.assertEquals(1, events.count(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK, SYMBOL_IDS_OUT_OF_STEP));

                // The next turn's gate restores the runtime, now that nothing fails, the drain
                // derives the three commits again from the WAL, and the flush commits them
                // through the writer the rebuild rolled back.
                driveRefreshToQuiescence(job);

                // Reads behind that flush name every row's own account.
                assertViewRows(eightRows);
                assertViewAccountCounts(fourAccounts);
                assertViewAccountRows("acct-A", "2026-01-03T09:00:00.000000Z\tacct-A\n");
                assertAccountRowsMatchTheBase("acct-B", "2026-01-04T09:00:00.000000Z\tacct-B\n");

                events.assertLogged("live view could not restore its runtime from the checkpoint timeline");
                events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTE_FAILED, "[view=lv, cause=mid-drain refresh failure, ");
                events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");
                // No reader pinned the tier, so the restore's own tier rebuild took back the ids
                // the failed turns interned the two accounts at, and the drain behind it interned
                // acct-A first again. The flush committed acct-B first, so the lead and the
                // view's table count the same accounts and only the values tell their ids apart.
                events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
                final LiveViewInstance pending = instance("lv");
                final LiveViewInMemoryTier pendingTier = pending.getInMemoryTier();
                final LiveViewSymbolCache symbolCache = pendingTier.getSymbolCache();
                try (TableReader reader = getReader("lv")) {
                    final int accountCol = reader.getMetadata().getColumnIndex("account_id");
                    final SymbolMapReader committed = reader.getSymbolMapReader(accountCol);
                    Assert.assertEquals("the view's table must hold the four accounts", 4, committed.getSymbolCount());
                    Assert.assertEquals("the lead must have interned as many", 4, symbolCache.newSymbolMaxIdExclusive(accountCol));
                    TestUtils.assertEquals("the lead must have interned acct-A first", "acct-A", symbolCache.newSymbolValueOf(accountCol, 2));
                    TestUtils.assertEquals("the flush must have committed the writer's account first", "acct-B", committed.valueOf(2));
                    TestUtils.assertEquals("acct-B", symbolCache.newSymbolValueOf(accountCol, 3));
                    TestUtils.assertEquals("acct-A", committed.valueOf(3));
                }
                // The flush detected it and left the slot un-stamped instead of re-stamping ids
                // the view's table gives to the other account, so the reads above ran disk-only.
                Assert.assertEquals(2, events.count(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK, SYMBOL_IDS_OUT_OF_STEP));
                Assert.assertEquals(1, pending.getCheckpointRuntimeRestores());
                Assert.assertEquals("the mid-drain fault is the one fault", 1, pending.getRefreshFaultCount());
                Assert.assertEquals(durableSeqTxn + 5, pending.getLastProcessedSeqTxn());
                Assert.assertTrue("the out-of-step flush must mark the tier stale", pending.isTierStale());
                Assert.assertEquals(
                        "the out-of-step flush must un-stamp the published slot",
                        Numbers.LONG_NULL,
                        pendingTier.getSlot(pendingTier.getPublishedIdx()).lvSeqTxn()
                );

                // One more account: the stale tier routes it straight to disk and rebuilds the
                // slot behind it. That commit took everything the writer held, so the account
                // after it lands on the id its lead interned it at, and its flush re-stamps the
                // slot as a subset of disk.
                execute("INSERT INTO tx VALUES ('2026-01-05T10:00:00.000000Z', 'acct-C', 128.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                Assert.assertFalse("the rebuild must clear the stale marking", instance("lv").isTierStale());
                execute("INSERT INTO tx VALUES ('2026-01-05T10:10:00.000000Z', 'acct-D', 256.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            Assert.assertEquals(2, events.count(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK, SYMBOL_IDS_OUT_OF_STEP));
            final LiveViewInstance instance = instance("lv");
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(eightRows
                    + "2026-01-05T10:00:00.000000Z\tacct-C\t128.0\t1\n"
                    + "2026-01-05T10:10:00.000000Z\tacct-D\t256.0\t1\n");
            assertViewAccountCounts(fourAccounts + "acct-C\t1\nacct-D\t1\n");
            assertViewAccountRows("acct-A", "2026-01-03T09:00:00.000000Z\tacct-A\n");
            assertAccountRowsMatchTheBase("acct-B", "2026-01-04T09:00:00.000000Z\tacct-B\n");
            assertAccountRowsMatchTheBase("acct-D", "2026-01-05T10:10:00.000000Z\tacct-D\n");
        });
    }

    @Test
    public void testALeadFlushThatCannotPersistItsWatermarkKeepsOutOfStepSymbolIdsOutOfTheTier() throws Exception {
        // A lead flush that lands its block and then cannot persist the consumed watermark
        // skips the re-stamp, and the in-step check that guards it: the slot keeps its
        // pre-flush stamp, behind the view's table, and the flushed rows under the ids the
        // drain interned them at. Reads run disk-only for the moment. The next lead publish
        // would stamp that slot at the table's seqTxn and count those rows as its overlap,
        // which a read resolves through the table's symbols. So the flush has to check the ids
        // on this path too, and take a slot whose ids the table gave to other accounts out of
        // the read path until a rebuild replaces it.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    2026-01-02T09:20:00.000000Z\tacct-3
                    """;
            final String sixAccountRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1
                    """;
            final String sixAccounts = """
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    acct-6\t1
                    """;
            final String acctSevenRow = "2026-01-02T10:00:00.000000Z\tacct-7\t256.0\t1\n";
            final StringSink pinnedSink = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // A lead drain whose rewind the pin refuses sends its rows straight to disk, so
                // no lead goes over the stranded ids (see
                // testAReaderPinnedAcrossARestoredHandOffKeepsEachAccountUnderOneSymbolKey). The
                // flush's in-step check stays as the backstop for a lead that does, which this
                // case covers, so the job publishes the retry's rows as a lead all the same.
                hooks(job).setSimulateStrandedIdLead(true);
                // As testAReaderPinnedAcrossAMidDrainRestoreDefersTheSymbolRewind up to the
                // restore: acct-3 is an un-flushed lead when the reader opens on its slot, and
                // the fault then discards three interned accounts whose ids the pin keeps the
                // restore's tier rebuild from taking back.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                drainJob(job);
                Assert.assertEquals(1, instance.getLeadRowCount());
                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                    drainWalQueue();
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)");
                    drainWalQueue();
                    fault.arm(2);
                    drainJob(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
                    final long durableSeqTxn = instance.getLastProcessedSeqTxn();
                    final long consumedSeqTxn = instance.getStateReader().getLvConsumedSeqTxn();
                    Assert.assertEquals("the consumed watermark must start level with the processed one", durableSeqTxn, consumedSeqTxn);

                    // The pinned slot carries acct-3's row under the first of the stranded ids,
                    // and only the pin keeps the restore's tier rebuild from taking them back.
                    // This read comes ahead of the retry, which interns acct-3 again: a rewind
                    // under the pin would leave the row naming no account until then.
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // The retry derives the four accounts again, above the ids the pin kept
                    // stranded, and flushes them. The flush opens the view's state file twice:
                    // to persist the consumed watermark its apply earned, which the fault fails,
                    // and to persist the rest of its state instead, which goes through.
                    fault.armViewStateOpen();
                    driveRefreshToQuiescence(job);
                    Assert.assertTrue("the flush's first write of the view's state file must have been failed", fault.hasViewStateOpenFired());
                    events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");
                    events.assertLogged(LiveViewEvent.CONSUMED_SEQTXN_ADVANCE_AFTER_FLUSH_FAILED, "[view=lv, ");
                    Assert.assertEquals("the flush must have landed the four commits", durableSeqTxn + 4, instance.getLastProcessedSeqTxn());
                    Assert.assertEquals(
                            "the flush must have left the consumed watermark where the failed write found it",
                            consumedSeqTxn,
                            instance.getStateReader().getLvConsumedSeqTxn()
                    );
                    Assert.assertEquals("the second write must have gone through, so the flush faults no turn", 1, instance.getRefreshFaultCount());
                    Assert.assertEquals(0, instance.getLeadRowCount());

                    // Reads behind that flush agree with the base.
                    assertViewRows(sixAccountRows);
                    assertAccountCountsMatchTheBase(sixAccounts);
                    assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");

                    // The pin held at both rewind attempts - the restore's tier rebuild and the
                    // retry's drain - so the retry interned the four accounts above the three
                    // stranded ids, and the view's table committed them right behind the first two.
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    final LiveViewInMemoryTier tier = instance.getInMemoryTier();
                    try (TableReader reader = getReader("lv")) {
                        final int accountCol = reader.getMetadata().getColumnIndex("account_id");
                        Assert.assertEquals(
                                "the view's table must hold the six accounts",
                                6,
                                reader.getSymbolMapReader(accountCol).getSymbolCount()
                        );
                        Assert.assertEquals(
                                "the retry must have interned above the three stranded ids",
                                9,
                                tier.getSymbolCache().newSymbolMaxIdExclusive(accountCol)
                        );
                    }
                    // The flush had no re-stamp left to guard, and checked its ids all the same:
                    // it un-stamped the slot and marked the tier stale.
                    events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK, SYMBOL_IDS_OUT_OF_STEP);
                    Assert.assertTrue("the out-of-step flush must mark the tier stale", instance.isTierStale());
                    Assert.assertEquals(
                            "the out-of-step flush must un-stamp the published slot",
                            Numbers.LONG_NULL,
                            tier.getSlot(tier.getPublishedIdx()).lvSeqTxn()
                    );

                    // The pinned reader still reads the slot it opened on. Behind the retry this
                    // read cannot tell a rewind: the retry binds an id a rewind took back to
                    // acct-3 again.
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                }

                // acct-7 arrives with the pin gone and no flush due. A tier that was not stale
                // would take it as a lead on top of the four flushed rows and stamp the slot at
                // the table's seqTxn, and reads would then resolve those rows' ids through the
                // table's symbols, which give them to other accounts. The stale tier routes
                // acct-7 straight to disk instead and rebuilds the slot behind it, and the
                // rebuild takes the stranded ids back.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T10:00:00.000000Z', 'acct-7', 256.0)");
                drainWalQueue();
                drainJob(job);
                assertViewRows(sixAccountRows + acctSevenRow);
                assertAccountCountsMatchTheBase(sixAccounts + "acct-7\t1\n");
                assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
                assertAccountRowsMatchTheBase("acct-6", "2026-01-02T09:50:00.000000Z\tacct-6\n");
                events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
                Assert.assertEquals("the stale tier must have sent acct-7 straight to disk", 0, instance.getLeadRowCount());
                Assert.assertFalse("the rebuild must clear the stale marking", instance.isTierStale());

                // From here on the drain interns at the committed ids again, so a lead flush
                // finds them in step and re-stamps the slot as a subset of disk.
                execute("INSERT INTO tx VALUES ('2026-01-02T10:10:00.000000Z', 'acct-8', 512.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK, SYMBOL_IDS_OUT_OF_STEP);
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertEquals(
                    "a flush that persists its watermark must bring it level again",
                    instance.getLastProcessedSeqTxn(),
                    instance.getStateReader().getLvConsumedSeqTxn()
            );
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(sixAccountRows + acctSevenRow + "2026-01-02T10:10:00.000000Z\tacct-8\t512.0\t1\n");
            assertAccountCountsMatchTheBase(sixAccounts + "acct-7\t1\nacct-8\t1\n");
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            // The flushes that skipped their seal, or failed ahead of it, counted their rows at the
            // commit, so no later seal finds the counter short of the table.
            assertTimelineSurvivesARestart(sixAccountRows + acctSevenRow + "2026-01-02T10:10:00.000000Z\tacct-8\t512.0\t1\n");
        });
    }

    @Test
    public void testADrainThatFailsBeforeItsFirstRowLeavesAnOutOfStepSlotsSymbolIdsToItsRebuild() throws Exception {
        assertOutOfStepLeadFlushKeepsAccountsOnTheirIds(false, false);
    }

    @Test
    public void testALeadFlushThatCannotReadTheCommittedSymbolsKeepsOutOfStepSymbolIdsOutOfTheTier() throws Exception {
        assertOutOfStepLeadFlushKeepsAccountsOnTheirIds(true, false);
    }

    @Test
    public void testALeadFlushWhoseOutOfStepSlotUnstampFailsKeepsItsSymbolIdsOutOfTheTier() throws Exception {
        assertOutOfStepLeadFlushKeepsAccountsOnTheirIds(false, true);
    }

    @Test
    public void testAReadTrailsALeadFlushThatLandedNothingAndPersistedNoWatermark() throws Exception {
        assertReadsTrailALeadFlushThatLandedNothingAndPersistedNoWatermark(false);
    }

    @Test
    public void testAReadTrailsALeadFlushThatLandedNothingAndPersistedNoWatermarkUnderATableLargerThanTheTier() throws Exception {
        assertReadsTrailALeadFlushThatLandedNothingAndPersistedNoWatermark(true);
    }

    @Test
    public void testALeadFlushThatLandsABacklogAndPersistsNoWatermarkLeavesNoGapInTheTier() throws Exception {
        assertNoGapBehindALeadFlushThatLandedABacklogAndPersistedNoWatermark(false);
    }

    @Test
    public void testALeadFlushThatLandsABacklogAndCannotWriteItsStateLeavesNoGapInTheTier() throws Exception {
        assertNoGapBehindALeadFlushThatLandedABacklogAndPersistedNoWatermark(true);
    }

    @Test
    public void testALeadFlushStalledByPinsOnBothSlotsThatPersistsNoWatermarkLeavesNoGapInTheTier() throws Exception {
        // A lead publish that finds a reader on each slot of the tier cannot take either, so the
        // turn flushes the lead and its own rows straight to the view's table instead. The
        // published slot never received the turn's rows, so the flush must mark the tier for a
        // rebuild, whether or not it then persists its consumed watermark. A flush that left the
        // tier as it was would have the next lead publish append onto the slot over the gap and
        // stamp it as the table's tail: a read through it drops the stalled turn's rows and shows
        // the rows under them twice, at an unchanged row count.
        final AtomicInteger opensToFail = new AtomicInteger();
        assertMemoryLeak(newViewStateOpenFault(opensToFail), () -> {
            createBase("");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken viewToken = instance.getLiveViewToken();
            final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            final String sixRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    """;
            final String fourAccounts = """
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    """;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // No flush is due while the readers hold their slots, so each turn publishes a
                // lead. A reader on the published slot sends the first publish to the other slot,
                // and a second reader then pins that one too.
                setCurrentMicros(instance.getLastFlushTimeUs());
                final int firstPin = tier.acquireRead();
                try {
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                    drainWalQueue();
                    drainJob(job);
                    Assert.assertEquals("the turn must publish its row as a lead", 1, instance.getLeadRowCount());
                    final int secondPin = tier.acquireRead();
                    try {
                        Assert.assertNotEquals("the publish must have swapped to the other slot", firstPin, secondPin);
                        // The flush opens the view's state file twice: to persist the consumed
                        // watermark, which the fault fails, and to persist the rest of its state
                        // instead, which goes through.
                        opensToFail.set(1);
                        execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                        drainWalQueue();
                        drainJob(job);
                        Assert.assertNotEquals(
                                "readers on both slots must have stalled the publish",
                                Numbers.LONG_NULL,
                                instance.getWriterStallStartUs()
                        );
                        Assert.assertEquals("the flush's first write of the view's state file must have been failed", 0, opensToFail.get());
                        events.assertLogged(LiveViewEvent.CONSUMED_SEQTXN_ADVANCE_AFTER_FLUSH_FAILED, "[view=lv, ");
                        Assert.assertEquals(
                                "the flush must have landed the lead and the stalled turn's row",
                                viewTracker.getSeqTxn(),
                                viewTracker.getWriterTxn()
                        );
                        Assert.assertEquals(0, instance.getLeadRowCount());
                    } finally {
                        tier.releaseRead(secondPin);
                    }
                } finally {
                    tier.releaseRead(firstPin);
                }
                assertNoRefreshFaults("lv");
                // The table holds every row.
                assertViewRows(sixRows);
                assertAccountCountsMatchTheBase(fourAccounts);

                // No flush is due, so a tier that was not marked would take this row as a lead.
                execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                drainWalQueue();
                drainJob(job);
                assertViewRows(sixRows + "2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1\n");
                driveRefreshToQuiescence(job);
            }

            assertNoRefreshFaults("lv");
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(sixRows + "2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1\n");
            assertAccountCountsMatchTheBase(fourAccounts + "acct-5\t1\n");
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            assertAccountRowsMatchTheBase("acct-4", "2026-01-02T09:30:00.000000Z\tacct-4\n");
            assertAccountRowsMatchTheBase("acct-5", "2026-01-02T09:40:00.000000Z\tacct-5\n");
        });
    }

    @Test
    public void testALeadFlushStalledByPinsOnBothSlotsThatCannotWriteItsStateIsNotDrainedAgain() throws Exception {
        // A lead publish that finds a reader on each slot of the tier cannot take either, so the
        // turn flushes the lead and its own row straight to the view's table, and moves the
        // refresh cursor over the base commit it drained once the flush returns. A flush that
        // cannot write the view's state file at all leaves by exception instead, behind its
        // commit. The cursor has to cover the drained commit all the same: left under it, the
        // next turn drains that commit again and appends its row a second time, carrying window
        // values that counted the row twice.
        final AtomicInteger opensToFail = new AtomicInteger();
        assertMemoryLeak(newViewStateOpenFault(opensToFail), () -> {
            createBase("");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken viewToken = instance.getLiveViewToken();
            final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            final String sixRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    """;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // No flush is due while the readers hold their slots, so each turn publishes a
                // lead. A reader on the published slot sends the first publish to the other slot,
                // and a second reader then pins that one too.
                setCurrentMicros(instance.getLastFlushTimeUs());
                final int firstPin = tier.acquireRead();
                try {
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                    drainWalQueue();
                    drainJob(job);
                    Assert.assertEquals("the turn must publish its row as a lead", 1, instance.getLeadRowCount());
                    final int secondPin = tier.acquireRead();
                    try {
                        Assert.assertNotEquals("the publish must have swapped to the other slot", firstPin, secondPin);
                        // The flush opens the view's state file twice: to persist the consumed
                        // watermark, and to persist the rest of its state when that fails.
                        final long consumedSeqTxn = instance.getStateReader().getLvConsumedSeqTxn();
                        opensToFail.set(2);
                        execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                        drainWalQueue();
                        drainJob(job);
                        Assert.assertNotEquals(
                                "readers on both slots must have stalled the publish",
                                Numbers.LONG_NULL,
                                instance.getWriterStallStartUs()
                        );
                        Assert.assertEquals("both of the flush's writes of the view's state file must have been failed", 0, opensToFail.get());
                        Assert.assertEquals(
                                "the flush must have left the consumed watermark where its failed write found it",
                                consumedSeqTxn,
                                instance.getStateReader().getLvConsumedSeqTxn()
                        );
                        Assert.assertEquals(
                                "the flush must have landed the lead and the stalled turn's row",
                                viewTracker.getSeqTxn(),
                                viewTracker.getWriterTxn()
                        );
                        Assert.assertEquals(0, instance.getLeadRowCount());
                    } finally {
                        tier.releaseRead(secondPin);
                    }
                } finally {
                    tier.releaseRead(firstPin);
                }
                assertLeadFlushFaultedItsTurn(instance, 1, STATE_FILE_WRITE_FAILED);
                // The table holds every row.
                assertViewRows(sixRows);
                assertAccountCountsMatchTheBase("""
                        acct-1\t3
                        acct-2\t1
                        acct-3\t1
                        acct-4\t1
                        """);

                // The next commit brings the stalled turn's account another row, whose window
                // values continue from that turn's row, and an account new to the view.
                execute("""
                        INSERT INTO tx VALUES
                            ('2026-01-02T09:40:00.000000Z', 'acct-4', 64.0),
                            ('2026-01-02T09:50:00.000000Z', 'acct-5', 128.0)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            assertViewRows(sixRows + """
                    2026-01-02T09:40:00.000000Z\tacct-4\t96.0\t2
                    2026-01-02T09:50:00.000000Z\tacct-5\t128.0\t1
                    """);
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t2
                    acct-5\t1
                    """);
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            assertAccountRowsMatchTheBase("acct-4", """
                    2026-01-02T09:30:00.000000Z\tacct-4
                    2026-01-02T09:40:00.000000Z\tacct-4
                    """);
            assertAccountRowsMatchTheBase("acct-5", "2026-01-02T09:50:00.000000Z\tacct-5\n");
            Assert.assertEquals("no later turn faults", 1, instance.getRefreshFaultCount());
            Assert.assertEquals("the turn that got past the fault must end the retry streak", 0, instance.getFlushRetryCount());
            assertSlotStampedAtTheViewTable(instance);
        });
    }

    @Test
    public void testALeadFlushOverAStaleTierThatCannotWriteItsStateIsNotDrainedAgain() throws Exception {
        assertStaleTierLeadFlushIsNotDrainedAgain(false, false);
    }

    @Test
    public void testALeadFlushOverAStaleTierIsNotDrainedAgainWhileTheStateFileStaysUnwritable() throws Exception {
        assertStaleTierLeadFlushIsNotDrainedAgain(true, false);
    }

    @Test
    public void testALeadFlushOverAStaleTierWhoseRebuildFailsIsNotDrainedAgain() throws Exception {
        assertStaleTierLeadFlushIsNotDrainedAgain(false, true);
    }

    @Test
    public void testALeadFlushWhoseSlotUnstampFailsIsNotFlushedAgain() throws Exception {
        assertLeadFlushWhoseSlotUnstampFailsIsNotFlushedAgain(false);
    }

    @Test
    public void testALeadFlushThatLandsABacklogAndWhoseSlotUnstampFailsLeavesNoGapInTheTier() throws Exception {
        assertLeadFlushWhoseSlotUnstampFailsIsNotFlushedAgain(true);
    }

    @Test
    public void testADedupViewPinnedAcrossAMidDrainRestoreTakesTheStrandedIdBackWithTheReaderOpen() throws Exception {
        // A deduplicating base is never lead-eligible: every turn commits its rows, applies them
        // and publishes them into the tier as a subset of disk, under the ids the drain interned.
        // So every slot a reader can pin lists only ids the view's table committed, and a reader
        // pinning the tier across a mid-drain restore does not keep the restore's rebuild from
        // taking back the id the discarded turn interned. The turn after the restore interns at
        // the committed ids, and its publish finds them in step with the apply.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    """;
            final String fiveAccountRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    """;
            final String fiveAccounts = """
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    """;
            final StringSink pinnedSink = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    // acct-3 drains, commits and publishes on a turn of its own. The next two
                    // coalesce into one turn, and the fault fails the read of acct-5 after acct-4
                    // fed, so the restore strands the id that turn interned acct-4 at.
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                    drainWalQueue();
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                    drainWalQueue();
                    runOnePass(job);
                    fault.arm(1);
                    runOnePass(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
                    driveRefreshToQuiescence(job);

                    assertViewRows(fiveAccountRows);
                    assertAccountCountsMatchTheBase(fiveAccounts);
                    assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
                    events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");
                    // The restore's rebuild took the stranded id back with the reader open, so the
                    // retry interned acct-4 and acct-5 at the ids the apply committed: the cache
                    // stands at the five accounts the view's table committed.
                    assertAccountIdsStandAt(instance("lv"), 5, 5);
                    events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_REBUILDING_TIER);
                    // The tier is not stale, and the pinned reader still reads the slot it opened
                    // on. Its rows carry committed ids alone, as do all rows a view publishes
                    // while its base deduplicates, and a rewind takes none of those back.
                    Assert.assertFalse(instance("lv").isTierStale());
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                }

                // With the pin gone, the next turn finds nothing left to take back, and its
                // publish finds the ids in step.
                execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_REBUILDING_TIER);
            final LiveViewInstance instance = instance("lv");
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(fiveAccountRows + "2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1\n");
            assertAccountCountsMatchTheBase(fiveAccounts + "acct-6\t1\n");
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
        });
    }

    @Test
    public void testAnAppliedScanRestoreKeepsAccountsOnTheirIdsWhenALaterAccountSortsAboveTheDiscardedRow() throws Exception {
        assertAppliedScanRestoreKeepsAccountsOnTheirIds(false);
    }

    @Test
    public void testAnAppliedScanRestoreKeepsAccountsOnTheirIdsWhenALaterAccountSortsBelowTheDiscardedRow() throws Exception {
        assertAppliedScanRestoreKeepsAccountsOnTheirIds(true);
    }

    @Test
    public void testAReaderPinnedAcrossAnAppliedScanRestoreLetsTheRestoreTakeTheStrandedIdBack() throws Exception {
        // As the applied-scan restore cases, with a reader pinning the tier across the restore and
        // the retry. The pinned slot lists only the accounts the view's table committed, so its
        // reader can resolve no id the rewind takes back, and the restore's rebuild takes back the
        // id the discarded turn interned acct-X at with the reader still open. From there the case
        // runs as testAnAppliedScanRestoreKeepsAccountsOnTheirIdsWhenALaterAccountSortsBelowTheDiscardedRow
        // does: the view's WAL writer kept acct-X through its rollback, so the retry's publish finds
        // its ids out of step and rebuilds the slot from disk. The pinned reader reads its rows
        // throughout.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            final long rawWalCleanCycles = instance("lv").getDedupRawWalCleanCycles();
            final String pinnedRows = """
                    created_at\taccount_id
                    2026-01-01T09:00:00.000000Z\tacct-1
                    2026-01-01T09:10:00.000000Z\tacct-2
                    2026-01-02T09:00:00.000000Z\tacct-1
                    2026-01-02T09:10:00.000000Z\tacct-1
                    """;
            final String expectedRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-Y\t8.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-X\t2.0\t1
                    2026-01-03T09:00:00.000000Z\tacct-1\t4.0\t1
                    """;
            final String accounts = """
                    acct-1\t4
                    acct-2\t1
                    acct-X\t1
                    acct-Y\t1
                    """;
            final StringSink pinnedSink = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                try (
                        RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);

                    execute("""
                            INSERT INTO tx VALUES
                                ('2026-01-02T09:30:00.000000Z', 'acct-X', 1.0),
                                ('2026-01-02T09:30:00.000000Z', 'acct-X', 2.0)
                            """);
                    execute("INSERT INTO tx VALUES ('2026-01-03T09:00:00.000000Z', 'acct-1', 4.0)");
                    drainWalQueue();
                    fault.armAppliedScan("2026-01-03");
                    runOnePass(job);
                    Assert.assertTrue("the applied scan's open of the new day must have been failed", fault.hasAppliedScanFired());
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-Y', 8.0)");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);

                    assertViewRows(expectedRows);
                    assertAccountCountsMatchTheBase(accounts);
                    assertAccountRowsMatchTheBase("acct-X", "2026-01-02T09:30:00.000000Z\tacct-X\n");
                    assertAccountRowsMatchTheBase("acct-Y", "2026-01-02T09:20:00.000000Z\tacct-Y\n");
                    events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");
                    // The restore's rebuild rewound with the reader open, so the retry interned
                    // acct-Y and acct-X at the committed ids: the cache stands at the four accounts
                    // the view's table committed.
                    assertAccountIdsStandAt(instance("lv"), 4, 4);
                    events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
                    events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_REBUILDING_TIER, SYMBOL_IDS_OUT_OF_STEP_REBUILT);
                    Assert.assertFalse(instance("lv").isTierStale());
                    // The pinned slot carries committed ids alone, which a rewind never takes
                    // back, so this read shows that nothing wrote the slot, not that no rewind ran.
                    cursor.toTop();
                    println(factory.getMetadata(), cursor, pinnedSink);
                    TestUtils.assertEquals(pinnedRows, pinnedSink);
                }

                // acct-Z twice on one key, which the base collapses, so this turn drains the
                // applied base too. With the pin gone it finds nothing left to take back.
                execute("""
                        INSERT INTO tx VALUES
                            ('2026-01-03T10:00:00.000000Z', 'acct-Z', 1.0),
                            ('2026-01-03T10:00:00.000000Z', 'acct-Z', 16.0)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            final LiveViewInstance instance = instance("lv");
            Assert.assertEquals("every turn must have drained the applied base", rawWalCleanCycles, instance.getDedupRawWalCleanCycles());
            assertRestoredInProcess(instance, 1);
            Assert.assertEquals("the applied scan fault is the one fault", 1, instance.getRefreshFaultCount());
            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_REBUILDING_TIER, SYMBOL_IDS_OUT_OF_STEP_REBUILT);
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(expectedRows + "2026-01-03T10:00:00.000000Z\tacct-Z\t16.0\t1\n");
            assertAccountCountsMatchTheBase(accounts + "acct-Z\t1\n");
            assertAccountRowsMatchTheBase("acct-Z", "2026-01-03T10:00:00.000000Z\tacct-Z\n");
        });
    }

    @Test
    public void testAReadOfADedupViewTrailsAnUnappliedBlockThatWouldOutgrowTheTable() throws Exception {
        assertReadsTrailAnUnappliedViewBlock(false, false);
    }

    @Test
    public void testAReadOfADedupViewTrailsAnUnappliedBlockUnderATableLargerThanTheTier() throws Exception {
        assertReadsTrailAnUnappliedViewBlock(true, false);
    }

    @Test
    public void testAReadOfADedupViewTrailsAnUnappliedBlockOfAnAppliedBaseDrain() throws Exception {
        assertReadsTrailAnUnappliedViewBlock(false, true);
    }

    @Test
    public void testADedupViewsNextTurnLandsItsUnappliedBlocksAndRebuildsTheTier() throws Exception {
        // As the cases above, with the view's table writer held across two turns and a base
        // commit queued before the job runs again: the third turn's own apply lands the two
        // pending blocks with its own, and the retry of a pending apply never runs. That turn's
        // rows sit on top of two turns' rows the tier never took, so it cannot publish onto the
        // slot either, and rebuilds it from the table.
        //
        // The held turns bring accounts new to the table. Their ids sit above the table's symbol
        // count until the blocks land, and the blocks own them: the second turn meets acct-4
        // again at the id the first interned it at, and the third meets both accounts in the
        // order the table commits them. Nothing takes those ids back in between, since a stale
        // tier keeps the rewind away, and the rebuilt slot holds every row under the id the
        // table gave its account.
        assertMemoryLeak(() -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken viewToken = instance.getLiveViewToken();
            final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            final long rawWalCleanCycles = instance.getDedupRawWalCleanCycles();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The lock reason is the WAL apply's own, which the inline apply takes for a
                // concurrent holder and returns from without suspending the table.
                try (TableWriter ignore = engine.getWriterUnsafe(viewToken, TableUtils.WAL_2_TABLE_WRITE_REASON)) {
                    execute("""
                            INSERT INTO tx VALUES
                                ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0),
                                ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)
                            """);
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(
                            "the held writer must leave the first turn's block committed but unapplied",
                            1,
                            viewTracker.getSeqTxn() - viewTracker.getWriterTxn()
                    );
                    assertViewTrailsAtTheFourAppliedRows();
                    assertTierStandsDownForAnUnappliedBlock(instance);

                    execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-4', 64.0)");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(
                            "the held writer must leave both turns' blocks committed but unapplied",
                            2,
                            viewTracker.getSeqTxn() - viewTracker.getWriterTxn()
                    );
                    assertViewTrailsAtTheFourAppliedRows();
                    assertTierStandsDownForAnUnappliedBlock(instance);
                }
                Assert.assertFalse(
                        "a busy writer must not suspend the view's table",
                        engine.getTableSequencerAPI().isSuspended(viewToken)
                );

                // The writer is free, and a base commit is queued before the job runs again, so
                // the third turn's own apply lands the two pending blocks with its own.
                execute("""
                        INSERT INTO tx VALUES
                            ('2026-01-02T09:50:00.000000Z', 'acct-3', 128.0),
                            ('2026-01-02T10:00:00.000000Z', 'acct-4', 256.0)
                        """);
                drainWalQueue();
                advanceClockToNextRefreshPass();
                Assert.assertTrue("the queued base commit must give the job work", job.run());
                Assert.assertEquals(
                        "the third turn's own apply must have landed every block",
                        viewTracker.getSeqTxn(),
                        viewTracker.getWriterTxn()
                );
                driveRefreshToQuiescence(job);
            }

            assertNoRefreshFaults("lv");
            Assert.assertEquals(
                    "every turn must have drained the raw base WAL",
                    rawWalCleanCycles + 3,
                    instance.getDedupRawWalCleanCycles()
            );
            assertSlotStampedAtTheViewTable(instance);
            final String nineRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-4\t96.0\t2
                    2026-01-02T09:50:00.000000Z\tacct-3\t144.0\t2
                    2026-01-02T10:00:00.000000Z\tacct-4\t352.0\t3
                    """;
            assertViewRows(nineRows);
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t2
                    acct-4\t3
                    """);
            assertAccountRowsMatchTheBase("acct-3", """
                    2026-01-02T09:20:00.000000Z\tacct-3
                    2026-01-02T09:50:00.000000Z\tacct-3
                    """);
            assertAccountRowsMatchTheBase("acct-4", """
                    2026-01-02T09:30:00.000000Z\tacct-4
                    2026-01-02T09:40:00.000000Z\tacct-4
                    2026-01-02T10:00:00.000000Z\tacct-4
                    """);

            // The turn after the rebuild publishes onto the slot again, a new account included.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO tx VALUES ('2026-01-02T10:10:00.000000Z', 'acct-5', 512.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            assertNoRefreshFaults("lv");
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(nineRows + "2026-01-02T10:10:00.000000Z\tacct-5\t512.0\t1\n");
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t2
                    acct-4\t3
                    acct-5\t1
                    """);
            assertAccountRowsMatchTheBase("acct-5", "2026-01-02T10:10:00.000000Z\tacct-5\n");
            // The first held turn took the tier out of the read path and the second found it so.
            // The third turn rebuilt the slot once, and the turn after it published normally. No
            // turn discarded a pass, so no id was ever stranded: every id above the table's
            // symbol count belonged to a block on its way to the table.
            events.assertOnlyOnce(LiveViewEvent.OWN_WAL_PENDING_SERVING_FROM_DISK, VIEW_BLOCK_PENDING);
            events.assertOnlyOnce(LiveViewEvent.IN_MEM_TIER_TRAILS_TABLE, TIER_TRAILS_REBUILT);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_REBUILDING_TIER);
        });
    }

    @Test
    public void testADedupViewWhoseApplyFailsServesTheAppliedRowsUntilTheNextTurnLandsItsBlock() throws Exception {
        // The apply needs no busy writer to leave a block behind: a failure inside it suspends
        // the view's table and returns just as quietly, with the turn's rows staged for the tier
        // all the same. Nothing retries the apply of a suspended table, so the block waits for
        // the next turn, whose own apply runs whatever the suspension says, lands both blocks
        // and lifts it.
        final AtomicReference<String> viewDir = new AtomicReference<>();
        final AtomicBoolean isArmed = new AtomicBoolean();
        final AtomicBoolean hasFired = new AtomicBoolean();
        assertMemoryLeak(newViewPartitionOpenFault(viewDir, isArmed, hasFired), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken viewToken = instance.getLiveViewToken();
            final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            viewDir.set(viewToken.getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The turn's row opens a new day in the view's table, and the fault fails the
                // apply's first open of a column file there.
                execute("INSERT INTO tx VALUES ('2026-01-03T09:00:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                isArmed.set(true);
                driveRefreshToQuiescence(job);
                Assert.assertTrue("the apply's open of the new day must have been failed", hasFired.get());
                Assert.assertTrue(
                        "the failed apply must suspend the view's table",
                        engine.getTableSequencerAPI().isSuspended(viewToken)
                );
                Assert.assertEquals(
                        "the failed apply must leave the turn's block committed but unapplied",
                        1,
                        viewTracker.getSeqTxn() - viewTracker.getWriterTxn()
                );
                assertViewTrailsAtTheFourAppliedRows();
                assertTierStandsDownForAnUnappliedBlock(instance);

                execute("INSERT INTO tx VALUES ('2026-01-03T09:10:00.000000Z', 'acct-4', 32.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                Assert.assertEquals(
                        "the next turn's apply must have landed both blocks",
                        viewTracker.getSeqTxn(),
                        viewTracker.getWriterTxn()
                );
                Assert.assertFalse(
                        "an apply that lands lifts the suspension",
                        engine.getTableSequencerAPI().isSuspended(viewToken)
                );
            }

            assertNoRefreshFaults("lv");
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-03T09:00:00.000000Z\tacct-3\t16.0\t1
                    2026-01-03T09:10:00.000000Z\tacct-4\t32.0\t1
                    """);
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    """);
            assertAccountRowsMatchTheBase("acct-3", "2026-01-03T09:00:00.000000Z\tacct-3\n");
            assertAccountRowsMatchTheBase("acct-4", "2026-01-03T09:10:00.000000Z\tacct-4\n");
            events.assertOnlyOnce(LiveViewEvent.OWN_WAL_PENDING_SERVING_FROM_DISK, VIEW_BLOCK_PENDING);
            events.assertOnlyOnce(LiveViewEvent.IN_MEM_TIER_TRAILS_TABLE, TIER_TRAILS_REBUILT);
        });
    }

    @Test
    public void testADedupViewPublishSkippedUnderPinsOnBothSlotsLeavesNoGapInTheTier() throws Exception {
        // A publish that finds a reader on each slot of the tier cannot take either, and a view
        // over a deduplicating base lets it go: the table holds the turn's rows, the tier trails.
        // The published slot then lacks those rows, so the next turn must not append its own on
        // top and stamp the slot as the table's tail. A read through such a slot would cut that
        // many rows off the end of the table, which drops the skipped turn's rows and shows the
        // rows under them twice, at an unchanged row count.
        assertMemoryLeak(() -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            final String sixRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    """;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // A reader on the published slot sends the next publish to the other slot, and a
                // second reader then pins that one too.
                final int firstPin = tier.acquireRead();
                try {
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    final int secondPin = tier.acquireRead();
                    try {
                        Assert.assertNotEquals("the publish must have swapped to the other slot", firstPin, secondPin);
                        execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                        drainWalQueue();
                        driveRefreshToQuiescence(job);
                        Assert.assertNotEquals(
                                "readers on both slots must have stalled the publish",
                                Numbers.LONG_NULL,
                                instance.getWriterStallStartUs()
                        );
                    } finally {
                        tier.releaseRead(secondPin);
                    }
                } finally {
                    tier.releaseRead(firstPin);
                }
                assertNoRefreshFaults("lv");
                // The table holds the skipped turn's rows, and the slot's stamp trails it.
                assertViewRows(sixRows);

                execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-3', 64.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            assertNoRefreshFaults("lv");
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(sixRows + "2026-01-02T09:40:00.000000Z\tacct-3\t80.0\t2\n");
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t2
                    acct-4\t1
                    """);
            assertAccountRowsMatchTheBase("acct-3", """
                    2026-01-02T09:20:00.000000Z\tacct-3
                    2026-01-02T09:40:00.000000Z\tacct-3
                    """);
            assertAccountRowsMatchTheBase("acct-4", "2026-01-02T09:30:00.000000Z\tacct-4\n");
            events.assertOnlyOnce(LiveViewEvent.IN_MEM_TIER_TRAILS_TABLE, TIER_TRAILS_REBUILT);
            events.assertNotLogged(LiveViewEvent.OWN_WAL_PENDING_SERVING_FROM_DISK);
        });
    }

    @Test
    public void testADedupViewPublishSkippedByAWatermarkPersistFailureLeavesNoGapInTheTier() throws Exception {
        // A turn that cannot persist its consumed watermark has applied its rows all the same,
        // and skips the publish. The published slot then lacks those rows, as it does after a
        // publish that readers on both slots stalled, and the next turn must not append its own
        // on top of the gap.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final String fiveRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    """;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                fault.armViewStateOpen();
                driveRefreshToQuiescence(job);
                Assert.assertTrue("the turn's first write of the view's state file must have been failed", fault.hasViewStateOpenFired());
                events.assertLogged(LiveViewEvent.CONSUMED_SEQTXN_ADVANCE_AFTER_APPLY_FAILED, "[view=lv, ");
                assertNoRefreshFaults("lv");
                // The table holds the turn's rows, and the slot's stamp trails it.
                assertViewRows(fiveRows);

                execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            assertNoRefreshFaults("lv");
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(fiveRows + "2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1\n");
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    """);
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            assertAccountRowsMatchTheBase("acct-4", "2026-01-02T09:30:00.000000Z\tacct-4\n");
            events.assertOnlyOnce(LiveViewEvent.IN_MEM_TIER_TRAILS_TABLE, TIER_TRAILS_REBUILT);
            events.assertNotLogged(LiveViewEvent.OWN_WAL_PENDING_SERVING_FROM_DISK);
        });
    }

    @Test
    public void testADedupForwardAppendThatCannotPersistItsWatermarkKeepsItsTimeline() throws Exception {
        assertForwardAppendThatCannotPersistItsWatermarkKeepsItsTimeline(true, false);
    }

    @Test
    public void testADedupForwardAppendThatCannotPersistItsWatermarkKeepsItsTimelineOverALossyBase() throws Exception {
        assertForwardAppendThatCannotPersistItsWatermarkKeepsItsTimeline(true, true);
    }

    @Test
    public void testAnIncrementalApplyThatCannotPersistItsWatermarkKeepsItsTimeline() throws Exception {
        assertForwardAppendThatCannotPersistItsWatermarkKeepsItsTimeline(false, false);
    }

    @Test
    public void testAnIncrementalApplyThatCannotPersistItsWatermarkKeepsItsTimelineOverALossyBase() throws Exception {
        assertForwardAppendThatCannotPersistItsWatermarkKeepsItsTimeline(false, true);
    }

    @Test
    public void testARestoreBehindALiveRepairMarkerFallsBackToTheRebuild() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            // What a prefix-preserving repair leaves while its truncated head is not yet
            // re-sealed: the superblock still names the discarded head, so no restore may read
            // the timeline under it.
            writeRepairMarker(instance("lv"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                insertThreeAndFailMidDrain(job, fault);
                driveRefreshToQuiescence(job);
            }

            events.assertLogged(LiveViewEvent.RUNTIME_RESTORE_DECLINED_REBUILDING, "[view=lv, cause=mid-drain refresh failure, reason=prefix preservation repair marker present]");
            events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=mid-drain refresh failure]");
            final LiveViewInstance instance = instance("lv");
            Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
            Assert.assertTrue("the rebuild retires the timeline under the marker", instance.getCheckpointTimelineResets() > 0);
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            try (Path dir = checkpointsDir(instance)) {
                Assert.assertFalse(
                        "the retire takes the marker with the timeline",
                        LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
                );
            }
            // The base holds every row, so the rebuild is compared and reproduces them.
            assertViewRows(SEVEN_ROWS_OUTPUT);
        });
    }

    @Test
    public void testARestoreThatCannotReproduceTheViewFallsBackToTheRebuild() throws Exception {
        assertMemoryLeak(() -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            // The fourth commit carries a duplicate the base collapses into its last row. The
            // view's drain reads the applied base and emits one row for it; a replay of the raw
            // WAL above the first root feeds both.
            insertAndRefresh(
                    "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
                    "('2026-01-01T09:10:00.000000Z', 'acct-2', 2.0)",
                    "('2026-01-02T09:00:00.000000Z', 'acct-1', 4.0)",
                    "('2026-01-02T09:10:00.000000Z', 'acct-1', 7.0), ('2026-01-02T09:10:00.000000Z', 'acct-1', 8.0)",
                    "('2026-01-03T09:00:00.000000Z', 'acct-1', 16.0)"
            );
            final String viewRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-03T09:00:00.000000Z\tacct-1\t16.0\t1
                    """;
            assertViewRows(viewRows);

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

            // The restore's own check refuses a replay that feeds five rows above the first root
            // where the view holds four, and the rebuild covers for it, with the guard stood down
            // as behind every such restore over a deduplicating base. The base still holds every
            // row, so the rebuild reproduces them.
            assertGuardStoodDownBehindADedupRestoreMismatch(
                    guard,
                    LiveViewEvent.RUNTIME_RESTORE_FAILED_REBUILDING,
                    "\\[view=lv, cause=base table metadata change, "
            );
            events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=base table metadata change]");
            final LiveViewInstance instance = instance("lv");
            Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse(instance.isWindowStateDirty());
            assertViewRows(viewRows + "2026-01-03T10:00:00.000000Z\tacct-1\t80.0\t2\n");
        });
    }

    @Test
    public void testARestartOverADedupBaseThatLostADayRestatesTheViewWhenItsRestoreMeetsACollapsedDuplicate() throws Exception {
        assertMemoryLeak(() -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            // The fourth commit carries a duplicate the base collapses, above the only root the
            // default cadence seals. The view then walks past the day the base loses, so a rebuild
            // from the applied base drops that day.
            insertAndRefresh(COLLAPSED_DUPLICATE_ROWS);
            dropPartitionAndRefresh("2026-01-01", COLLAPSED_DUPLICATE_OUTPUT);

            shutdown();
            final LiveViewRebuildRestatementGuard guard = restart();

            // The restore's replay of the raw WAL feeds both copies of the duplicate, so the
            // restore refuses the timeline, and the rebuild it falls back to runs without the
            // guard: the view follows the base and loses the day the base lost.
            assertRebuiltFromAppliedBase("lv");
            assertGuardStoodDownBehindADedupRestoreMismatch(guard, LiveViewEvent.TIMELINE_RESTORE_FAILED, "\\[view=lv, ");
            assertNoRefreshFaults("lv");
            assertViewRows(COLLAPSED_DUPLICATE_RESTATED_OUTPUT);

            // Later commits keep flowing, on top of the accumulation the rebuild derived.
            insertAndRefresh("('2026-01-03T09:10:00.000000Z', 'acct-1', 32.0)");
            assertViewRows(COLLAPSED_DUPLICATE_RESTATED_OUTPUT + "2026-01-03T09:10:00.000000Z\tacct-1\t48.0\t2\n");
        });
    }

    @Test
    public void testARestartOverATtlDedupBaseRestatesTheViewWhenItsRestoreMeetsTwoCollidingCommits() throws Exception {
        assertMemoryLeak(() -> {
            // TTL measures a partition's age against the earlier of the table's newest row and the
            // wall clock, so the clock moves past every row first.
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL, amount DOUBLE) "
                    + "TIMESTAMP(created_at) PARTITION BY DAY TTL 1 DAY WAL DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            // The third commit moves the base's newest row to day three, which evicts day one.
            insertAndRefresh(
                    "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
                    "('2026-01-01T09:10:00.000000Z', 'acct-2', 2.0)",
                    "('2026-01-03T09:00:00.000000Z', 'acct-1', 4.0)"
            );
            // Two commits on one (timestamp, key) that the base applies before the view drains
            // either: the base keeps the second, and the view drains that one row out of the
            // applied base, while the raw WAL above the root holds both.
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:10:00.000000Z', 'acct-1', 7.0)");
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T09:10:00.000000Z', 'acct-1', 8.0)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            insertAndRefresh("('2026-01-03T09:20:00.000000Z', 'acct-2', 16.0)");
            assertQuery("SELECT min(created_at), count() FROM tx")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            min\tcount
                            2026-01-03T09:00:00.000000Z\t3
                            """);
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-03T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-03T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-03T09:20:00.000000Z\tacct-2\t16.0\t1
                    """);

            shutdown();
            final LiveViewRebuildRestatementGuard guard = restart();

            // The rebuild follows the base, which TTL emptied of day one.
            assertRebuiltFromAppliedBase("lv");
            assertGuardStoodDownBehindADedupRestoreMismatch(guard, LiveViewEvent.TIMELINE_RESTORE_FAILED, "\\[view=lv, ");
            assertNoRefreshFaults("lv");
            final String restatedRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-03T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-03T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-03T09:20:00.000000Z\tacct-2\t16.0\t1
                    """;
            assertViewRows(restatedRows);
            insertAndRefresh("('2026-01-03T09:30:00.000000Z', 'acct-1', 32.0)");
            assertViewRows(restatedRows + "2026-01-03T09:30:00.000000Z\tacct-1\t44.0\t3\n");
        });
    }

    @Test
    public void testARestartOverADedupBaseThatLostADayRefusesTheRebuildBehindARestoreThatFailsOtherwise() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(COLLAPSED_DUPLICATE_ROWS);
            dropPartitionAndRefresh("2026-01-01", COLLAPSED_DUPLICATE_OUTPUT);

            shutdown();
            engine.buildViewGraphs();
            // The restore fails before its replay reaches the duplicate: the failed open of the
            // timeline stands in for a root it cannot read. Only a replay that
            // disagrees with the view's durable output stands the guard down, so the guard still
            // refuses the rebuild that would drop the day the base lost. Armed after the boot
            // pass, which reads the same file, so the open the restore makes is the one that fails.
            fault.armTimelineOpen();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }
            Assert.assertFalse("the restart's restore must have been failed", fault.isTimelineOpenArmed());

            final LiveViewInstance instance = instance("lv");
            Assert.assertTrue("the guard must refuse the rebuild", instance.isCheckpointRecoveryBlocked());
            Assert.assertEquals("rebuild_blocked", LiveViewCheckpointRecoveryPhase.routeName(instance.getCheckpointRestoreRoute()));
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            events.assertLogged(LiveViewEvent.TIMELINE_RESTORE_FAILED, "[view=lv, ");
            events.assertNotLogged(LiveViewRefreshJob.RESTORE_MISMATCH_MESSAGE);
            events.assertNotLogged(LiveViewEvent.REBUILD_UNGUARDED);
            events.assertLogged(LiveViewEvent.REBUILD_REFUSED, "[view=lv, cause=timeline restore failed, ");
            assertViewRows(COLLAPSED_DUPLICATE_OUTPUT);
        });
    }

    @Test
    public void testABaseSchemaChangeOverADedupBaseThatLostADayRestatesTheViewWhenItsRestoreMeetsACollapsedDuplicate() throws Exception {
        assertMemoryLeak(() -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(COLLAPSED_DUPLICATE_ROWS);
            dropPartitionAndRefresh("2026-01-01", COLLAPSED_DUPLICATE_OUTPUT);

            // A schema change on the running view, then a commit the base collapses into one row:
            // the collapse routes the drain through the applied base, where the drift surfaces,
            // and the restore that puts the runtime back replays the raw base WAL above the newest
            // root, as a restart does.
            execute("ALTER TABLE tx ADD COLUMN note INT");
            execute("""
                    INSERT INTO tx (created_at, account_id, amount) VALUES
                        ('2026-01-03T10:00:00.000000Z', 'acct-1', 30.0),
                        ('2026-01-03T10:00:00.000000Z', 'acct-1', 32.0)
                    """);
            drainWalQueue();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            assertGuardStoodDownBehindADedupRestoreMismatch(
                    guard,
                    LiveViewEvent.RUNTIME_RESTORE_FAILED_REBUILDING,
                    "\\[view=lv, cause=base table metadata change, "
            );
            events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=base table metadata change]");
            final LiveViewInstance instance = instance("lv");
            Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
            Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertFalse(instance.isWindowStateDirty());
            final String restatedRows = COLLAPSED_DUPLICATE_RESTATED_OUTPUT + "2026-01-03T10:00:00.000000Z\tacct-1\t48.0\t2\n";
            assertViewRows(restatedRows);

            execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-03T11:00:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertViewRows(restatedRows + "2026-01-03T11:00:00.000000Z\tacct-1\t112.0\t3\n");
            Assert.assertEquals(1, instance.getRefreshFaultCount());
        });
    }

    @Test
    public void testAMidDrainFailureOverADedupBaseThatLostADayRestatesTheViewWhenItsRestoreMeetsACollapsedDuplicate() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        fault.reportReadErrno(ERRNO_EIO);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(COLLAPSED_DUPLICATE_ROWS);
            dropPartitionAndRefresh("2026-01-01", COLLAPSED_DUPLICATE_OUTPUT);
            final LiveViewInstance instance = instance("lv");
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // As in failMidDrainIntoARebuildThenIdleThenFailOnce, on day three, above the view's
                // frontier: the fault fails the read of the third commit after the turn fed the
                // second.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-03T09:20:00.000000Z', 'acct-2', 16.0)");
                drainWalQueue();
                execute("INSERT INTO tx VALUES ('2026-01-03T09:30:00.000000Z', 'acct-1', 32.0)");
                execute("INSERT INTO tx VALUES ('2026-01-03T09:40:00.000000Z', 'acct-2', 64.0)");
                drainWalQueue();
                fault.arm(2);
                drainJob(job);
                driveRefreshToQuiescence(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                guard = job.rebuildRestatementGuardForTest();
            }

            assertGuardStoodDownBehindADedupRestoreMismatch(
                    guard,
                    LiveViewEvent.RUNTIME_RESTORE_FAILED_REBUILDING,
                    "\\[view=lv, cause=mid-drain refresh failure, "
            );
            events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=mid-drain refresh failure]");
            Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
            Assert.assertEquals("the mid-drain fault is the one fault", 1, instance.getRefreshFaultCount());
            final String restatedRows = COLLAPSED_DUPLICATE_RESTATED_OUTPUT
                    + "2026-01-03T09:20:00.000000Z\tacct-2\t16.0\t1\n"
                    + "2026-01-03T09:30:00.000000Z\tacct-1\t48.0\t2\n"
                    + "2026-01-03T09:40:00.000000Z\tacct-2\t80.0\t2\n";
            assertViewRows(restatedRows);

            execute("INSERT INTO tx VALUES ('2026-01-03T09:50:00.000000Z', 'acct-1', 64.0)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertViewRows(restatedRows + "2026-01-03T09:50:00.000000Z\tacct-1\t112.0\t3\n");
            Assert.assertEquals(1, instance.getRefreshFaultCount());
        });
    }

    @Test
    public void testADedupRestoreMismatchAtARestartStandsTheGuardDownForItsOwnRebuildOnly() throws Exception {
        assertGuardStandsDownForTheMismatchedRestoresOwnRebuildOnly(true);
    }

    @Test
    public void testADedupRestoreMismatchInPlaceStandsTheGuardDownForItsOwnRebuildOnly() throws Exception {
        assertGuardStandsDownForTheMismatchedRestoresOwnRebuildOnly(false);
    }

    @Test
    public void testAMidDrainFailureOverABaseThatLostADayRefusesTheRebuildBehindARestoreThatFails() throws Exception {
        // This test pins the dedup-keys term of the guard's stand-down
        // (LiveViewRefreshJob.armRebuildRestatementGuard): behind a restore whose replay
        // disagrees with the view's durable output, the guard stands down only when the snapshot
        // the rebuild pins has dedup keys. Here the replay disagrees and that snapshot has none:
        // the base collapsed a duplicate while it deduplicated, the view derived the one row it
        // kept, and the base dropped its dedup keys afterwards. Its WAL still holds both copies,
        // so the restore fails its row count as it does over a deduplicating base, and the guard
        // compares and refuses to drop the day the base lost. The test needs the DEDUP DISABLE to
        // reach a mismatch without dedup keys: over a base that never had them, the restore would
        // replay the very WAL rows the view drained, and its row count would match.
        //
        // The blocked view this test expects is a known limit of the stand-down, not the outcome
        // it aims for. The timeline is intact, and the mismatch comes from the same collapsed
        // duplicate the stand-down exists for; the guard stays only because the stand-down reads
        // the dedup keys at rebuild time, when the base no longer has them. A stand-down that
        // went by the dedup keys the base had when it collapsed the duplicate would restate the
        // view here, and this test's expectations would then become those of
        // testAMidDrainFailureOverADedupBaseThatLostADayRestatesTheViewWhenItsRestoreMeetsACollapsedDuplicate.
        // Such a change fails this test as written, and these expectations change with it.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            // COLLAPSED_DUPLICATE_ROWS without its day-three commit, so the duplicate sits in the
            // last commit, above the only root the default cadence seals, and the three commits
            // insertThreeAndFailMidDrain brings on day two stay above the view's frontier.
            insertAndRefresh(
                    COLLAPSED_DUPLICATE_ROWS[0],
                    COLLAPSED_DUPLICATE_ROWS[1],
                    COLLAPSED_DUPLICATE_ROWS[2],
                    COLLAPSED_DUPLICATE_ROWS[3]
            );
            execute("ALTER TABLE tx DROP PARTITION LIST '2026-01-01'");
            execute("ALTER TABLE tx DEDUP DISABLE");
            drainWalQueue();
            final LiveViewInstance instance = instance("lv");
            final long processedBefore;
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                processedBefore = instance.getLastProcessedSeqTxn();
                // The recovery's restore replays the base's WAL above the root, feeds both copies
                // of the duplicate where the view's table holds one row, and fails its own row
                // count, so the recovery falls back to the rebuild.
                insertThreeAndFailMidDrain(job, fault);
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            Assert.assertTrue("the guard must refuse the rebuild", instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse(instance.isInvalid());
            Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORE_FAILED_REBUILDING, "\\[view=lv, cause=mid-drain refresh failure, .*does not match durable materialization");
            events.assertNotLogged(LiveViewEvent.REBUILD_UNGUARDED);
            events.assertLogged(LiveViewEvent.REBUILD_REFUSED, "[view=lv, cause=mid-drain refresh failure, ");
            // The refusal committed nothing and rebuilt nothing: the view keeps the day the base
            // lost, under the lead the first of the three commits published before the fault.
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-2\t16.0\t1
                    """);
        });
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootOverABaseThatLostADay() throws Exception {
        assertMemoryLeak(() -> {
            createBase("");
            createView();
            insertAndRefresh(TIED_ROWS);
            assertSingleRootAt("2026-01-01T09:00:00.000000Z");
            dropPartitionAndRefresh("2026-01-01", TIED_ROWS_OUTPUT);

            // The tied row and both day-two rows sit above the root's base seqTxn.
            restartAndAssertRestoredOverATie(TIED_ROWS_OUTPUT, 3);
            // The day the base lost stays, and the view keeps refreshing on top of the day-two
            // accumulation the restore put back.
            insertAndRefresh("('2026-01-02T09:20:00.000000Z', 'acct-1', 16.0)");
            assertViewRows(TIED_ROWS_OUTPUT + "2026-01-02T09:20:00.000000Z\tacct-1\t28.0\t3\n");
        });
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootOverABaseTtlEvicted() throws Exception {
        assertMemoryLeak(() -> {
            // TTL measures a partition's age against the earlier of the table's newest row and the
            // wall clock, so the clock moves past every row first.
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL, amount DOUBLE) "
                    + "TIMESTAMP(created_at) PARTITION BY DAY TTL 1 DAY WAL");
            createView();
            // The third commit moves the base's newest row to day three, which evicts day one.
            insertAndRefresh(TIED_ROWS[0], TIED_ROWS[1], "('2026-01-03T09:00:00.000000Z', 'acct-1', 4.0)");
            assertSingleRootAt("2026-01-01T09:00:00.000000Z");
            assertQuery("SELECT min(created_at), count() FROM tx")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            min\tcount
                            2026-01-03T09:00:00.000000Z\t1
                            """);
            final String viewRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:00:00.000000Z\tacct-2\t2.0\t1
                    2026-01-03T09:00:00.000000Z\tacct-1\t4.0\t1
                    """;
            assertViewRows(viewRows);

            restartAndAssertRestoredOverATie(viewRows, 2);
            insertAndRefresh("('2026-01-03T09:10:00.000000Z', 'acct-1', 8.0)");
            assertViewRows(viewRows + "2026-01-03T09:10:00.000000Z\tacct-1\t12.0\t2\n");
        });
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootOverADeduplicatingBase() throws Exception {
        assertMemoryLeak(() -> {
            // The tied row carries a key of its own, so the base keeps both rows at the root's
            // timestamp and the raw WAL the restore replays holds exactly what the base applied.
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(TIED_ROWS);
            assertSingleRootAt("2026-01-01T09:00:00.000000Z");

            restartAndAssertRestoredOverATie(TIED_ROWS_OUTPUT, 3);
            insertAndRefresh("('2026-01-02T09:20:00.000000Z', 'acct-1', 16.0)");
            assertViewRows(TIED_ROWS_OUTPUT + "2026-01-02T09:20:00.000000Z\tacct-1\t28.0\t3\n");
        });
    }

    @Test
    public void testARestartAfterAnUpsertOnTheNewestRootsTimestampKeepsTheReplacement() throws Exception {
        assertMemoryLeak(() -> {
            // The second commit replaces the row the root folded. Reaching the frontier, it takes
            // the out-of-order repair, which publishes a root over the replacement, so no restore
            // replays it from the raw WAL - where it would read as a second row.
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(
                    "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
                    "('2026-01-01T09:00:00.000000Z', 'acct-1', 5.0)",
                    "('2026-01-02T09:00:00.000000Z', 'acct-1', 4.0)"
            );
            final String viewRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t5.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    """;
            assertViewRows(viewRows);

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
            assertNoRefreshFaults("lv");
            assertViewRows(viewRows);
            insertAndRefresh("('2026-01-02T09:10:00.000000Z', 'acct-1', 8.0)");
            assertViewRows(viewRows + "2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2\n");
        });
    }

    @Test
    public void testARestartRestoresATieOnTheSeedRoot() throws Exception {
        assertMemoryLeak(() -> assertRestartRestoresATieOnTheSeedRoot(false));
    }

    @Test
    public void testARestartRestoresATieOnTheSeedRootOverABaseThatLostADay() throws Exception {
        assertMemoryLeak(() -> assertRestartRestoresATieOnTheSeedRoot(true));
    }

    @Test
    public void testAMidDrainFailureRestoresATieOnTheNewestRootOverABaseThatLostADay() throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(TIED_ROWS);
            assertSingleRootAt("2026-01-01T09:00:00.000000Z");
            execute("ALTER TABLE tx DROP PARTITION LIST '2026-01-01'");
            drainWalQueue();
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                insertThreeAndFailMidDrain(job, fault);
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            assertRestoredInProcess(instance("lv"), 1);
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NOT_EVALUATED, guard.getAbstention());
            assertViewRows(TIED_ROWS_OUTPUT
                    + "2026-01-02T09:20:00.000000Z\tacct-2\t16.0\t1\n"
                    + "2026-01-02T09:30:00.000000Z\tacct-1\t44.0\t3\n"
                    + "2026-01-02T09:40:00.000000Z\tacct-2\t80.0\t2\n");
            // The restore replayed the tied row and both day-two rows, and nothing rebuilt.
            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, .*replayedRows=3]");
            events.assertNotLogged(LiveViewEvent.REBUILD_REFUSED);
        });
    }

    @Test
    public void testALateCommitAfterARestartDoesNotResumeFromTheRootItsTieOutgrew() throws Exception {
        assertMemoryLeak(() -> {
            createBase("");
            createView();
            insertAndRefresh(
                    "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
                    "('2026-01-01T09:00:00.000000Z', 'acct-2', 2.0)",
                    "('2026-01-01T09:20:00.000000Z', 'acct-2', 4.0)"
            );
            assertSingleRootAt("2026-01-01T09:00:00.000000Z");
            restartAndAssertRestoredOverATie("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:00:00.000000Z\tacct-2\t2.0\t1
                    2026-01-01T09:20:00.000000Z\tacct-2\t6.0\t2
                    """, 2);

            // A late row between the root and the frontier. The root the restore stood on is the
            // head again and the newest root below the late row, but it does not hold the tied
            // row: a resume from it reads the base from just above it, and would answer 8.0 over
            // one row and 12.0 over two for acct-2.
            insertAndRefresh("('2026-01-01T09:10:00.000000Z', 'acct-2', 8.0)");
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:00:00.000000Z\tacct-2\t2.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t10.0\t2
                    2026-01-01T09:20:00.000000Z\tacct-2\t14.0\t3
                    """);
            events.assertLogged(LiveViewEvent.RESUME_ANCHOR_REANCHORED, "[view=lv, anchorMaxTs=2026-01-01T09:00:00.000000Z");
        });
    }

    @Test
    public void testALateCommitAfterARestartDoesNotResumeFromTheRootItsTieOutgrewOverANanosecondBase() throws Exception {
        // The case above over a base whose created_at has nanosecond precision. The root at 09:00
        // counts the one row its seal held, and the resume steps below it with a line that names
        // it in nanoseconds.
        assertMemoryLeak(() -> {
            createBase("", "TIMESTAMP_NS");
            createView();
            insertAndRefresh(
                    "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
                    "('2026-01-01T09:00:00.000000Z', 'acct-2', 2.0)",
                    "('2026-01-01T09:20:00.000000Z', 'acct-2', 4.0)"
            );
            Assert.assertEquals("the default cadence seals one boundary", 1, countSealedBoundaries("lv"));
            Assert.assertEquals(NanosTimestampDriver.floor("2026-01-01T09:00:00.000000Z"), instance("lv").getHeadCheckpointMaxTs());
            restartAndAssertRestoredOverATie("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:00:00.000000000Z\tacct-2\t2.0\t1
                    2026-01-01T09:20:00.000000000Z\tacct-2\t6.0\t2
                    """, 2);

            insertAndRefresh("('2026-01-01T09:10:00.000000Z', 'acct-2', 8.0)");
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:00:00.000000000Z\tacct-2\t2.0\t1
                    2026-01-01T09:10:00.000000000Z\tacct-2\t10.0\t2
                    2026-01-01T09:20:00.000000000Z\tacct-2\t14.0\t3
                    """);
            events.assertLoggedRE(LiveViewEvent.RESUME_ANCHOR_REANCHORED, Pattern.quote("live view resume anchor no longer covers its timestamp group, re-anchoring below it "
                    + "[view=lv, anchorMaxTs=2026-01-01T09:00:00.000000000Z, anchorCheckpointId=") + "\\d+"
                    + Pattern.quote(", lvRowPosition=1]"));
        });
    }

    @Test
    public void testALateCommitAfterAResumeWhoseCleanupFaultedDoesNotResumeFromTheRootItsTieOutgrew() throws Exception {
        // A cleanup fault discards the resume's splice after its commit, leaving the head root without
        // the tie fed after its seal, so the retry must re-anchor below that root again.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 3);
        assertMemoryLeak(() -> {
            createBase("");
            createView();
            insertAndRefresh(
                    """
                            ('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0),
                            ('2026-01-01T09:01:00.000000Z', 'acct-2', 2.0),
                            ('2026-01-01T09:02:00.000000Z', 'acct-1', 4.0)""",
                    """
                            ('2026-01-01T09:05:00.000000Z', 'acct-2', 8.0),
                            ('2026-01-01T09:06:00.000000Z', 'acct-1', 16.0),
                            ('2026-01-01T09:10:00.000000Z', 'acct-1', 32.0)""",
                    """
                            ('2026-01-01T09:10:00.000000Z', 'acct-1', 64.0),
                            ('2026-01-01T09:30:00.000000Z', 'acct-1', 128.0)"""
            );
            Assert.assertEquals("a root per three rows", 2, countSealedBoundaries("lv"));
            Assert.assertEquals(ts("2026-01-01T09:10:00.000000Z"), instance("lv").getHeadCheckpointMaxTs());

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                hooks(job).setSimulateRepairCleanupFault(0);
                execute("INSERT INTO tx VALUES ('2026-01-01T09:20:00.000000Z', 'acct-1', 256.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                Assert.assertFalse("the injected cleanup fault never fired", hooks(job).isRepairCleanupFaultArmed());
            }

            Assert.assertEquals("the cleanup fault is the one fault", 1, instance("lv").getRefreshFaultCount());
            assertViewRowsMatchRecompute("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:01:00.000000Z\tacct-2\t2.0\t1
                    2026-01-01T09:02:00.000000Z\tacct-1\t5.0\t2
                    2026-01-01T09:05:00.000000Z\tacct-2\t10.0\t2
                    2026-01-01T09:06:00.000000Z\tacct-1\t21.0\t3
                    2026-01-01T09:10:00.000000Z\tacct-1\t53.0\t4
                    2026-01-01T09:10:00.000000Z\tacct-1\t117.0\t5
                    2026-01-01T09:20:00.000000Z\tacct-1\t373.0\t6
                    2026-01-01T09:30:00.000000Z\tacct-1\t501.0\t7
                    """);
            events.assertLoggedAfter(
                    LiveViewEvent.REFRESH_FAILED,
                    "injected repair cleanup fault",
                    LiveViewEvent.RESUME_ANCHOR_REANCHORED,
                    "[view=lv, anchorMaxTs=2026-01-01T09:10:00.000000Z"
            );
            events.assertNotLogged(LiveViewEvent.RESUME_REPLACEMENT_ROW_COUNT_MISMATCH);
        });
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootAfterALateRowInAnAnchoredView() throws Exception {
        assertMemoryLeak(() -> assertRestartRestoresATieAfterALateRowBelowIt(false));
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootAfterALateRowInAnAnchoredViewOverABaseThatLostADay() throws Exception {
        assertMemoryLeak(() -> assertRestartRestoresATieAfterALateRowBelowIt(true));
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootAfterALateRowInAnAnchoredViewWithoutThePerSegmentRepair() throws Exception {
        // Without the decomposition the late row takes the union range directly rather than past
        // the grown-group gate, and the plan localizes behind the end of the table all the same.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_PER_SEGMENT_ENABLED, "false");
        assertMemoryLeak(() -> assertRestartRestoresATieAfterALateRowBelowIt(false));
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootAfterALateRowInAnAnchoredViewWithoutThePerSegmentRepairOverABaseThatLostADay() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_PER_SEGMENT_ENABLED, "false");
        assertMemoryLeak(() -> assertRestartRestoresATieAfterALateRowBelowIt(true));
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootAfterALateRowInARangeFramedView() throws Exception {
        assertMemoryLeak(() -> assertRestartRestoresATieAfterALateRowBelowItInAFramedView(
                SPLICE_RANGE_FRAME,
                SPLICE_SEEDED_ROWS,
                SPLICE_RANGE_ROWS_BELOW_THE_LATE_ROW,
                SPLICE_RANGE_ROWS_FROM_THE_LATE_ROW,
                false
        ));
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootAfterALateRowInARangeFramedViewOverABaseThatLostADay() throws Exception {
        assertMemoryLeak(() -> assertRestartRestoresATieAfterALateRowBelowItInAFramedView(
                SPLICE_RANGE_FRAME,
                SPLICE_SEEDED_ROWS,
                SPLICE_RANGE_ROWS_BELOW_THE_LATE_ROW,
                SPLICE_RANGE_ROWS_FROM_THE_LATE_ROW,
                true
        ));
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootAfterALateRowInARowsFramedView() throws Exception {
        assertMemoryLeak(() -> assertRestartRestoresATieAfterALateRowBelowItInAFramedView(
                SPLICE_ROWS_FRAME,
                SPLICE_ROWS_SEEDED_ROWS,
                SPLICE_ROWS_ROWS_BELOW_THE_LATE_ROW,
                SPLICE_ROWS_ROWS_FROM_THE_LATE_ROW,
                false
        ));
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootAfterALateRowInARowsFramedViewOverABaseThatLostADay() throws Exception {
        assertMemoryLeak(() -> assertRestartRestoresATieAfterALateRowBelowItInAFramedView(
                SPLICE_ROWS_FRAME,
                SPLICE_ROWS_SEEDED_ROWS,
                SPLICE_ROWS_ROWS_BELOW_THE_LATE_ROW,
                SPLICE_ROWS_ROWS_FROM_THE_LATE_ROW,
                true
        ));
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootAfterAKeyedResumeOfTheOpenSegment() throws Exception {
        // One root per flush, so a root sits below the late row inside the open day and the repair
        // resumes from it. A resume following the late row's own key - which the posting index on
        // the key column is what makes available - re-versions the newest root from the old one for
        // every other key, and the tied row's key is one of them.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL INDEX, amount DOUBLE) "
                    + "TIMESTAMP(created_at) PARTITION BY DAY WAL");
            createView();
            insertAndRefresh(
                    "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
                    "('2026-01-01T09:20:00.000000Z', 'acct-1', 2.0)",
                    "('2026-01-01T09:20:00.000000Z', 'acct-2', 4.0)"
            );
            Assert.assertEquals("one root per flush, none on the tie", 2, countSealedBoundaries("lv"));
            final long keyedResumes;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                hooks(job).setForceOpenSegmentKeyedReplay(true);
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                        + "('2026-01-01T09:10:00.000000Z', 'acct-1', 8.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                keyedResumes = job.getStatsForTest().get(OPEN_SEGMENT_KEYED_RESUME_COUNT);
            }
            assertNoRefreshFaults("lv");
            final String viewRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-1\t9.0\t2
                    2026-01-01T09:20:00.000000Z\tacct-1\t11.0\t3
                    2026-01-01T09:20:00.000000Z\tacct-2\t4.0\t1
                    """;
            assertViewRows(viewRows);

            restartAndAssertRestoredOverATie(viewRows, 0);
            insertAndRefresh("('2026-01-01T09:30:00.000000Z', 'acct-2', 16.0)");
            assertViewRows(viewRows + "2026-01-01T09:30:00.000000Z\tacct-2\t20.0\t2\n");
            Assert.assertEquals(
                    "a resume by key would re-version the newest root without the tied row",
                    0,
                    keyedResumes
            );
        });
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootAfterAColdKeyedRepairOfTheOpenSegment() throws Exception {
        // The default cadence seals one root, on the first row, so no root sits below the late row
        // and the repair replays the open day from its start. A replay following the late row's own
        // key re-versions the newest root from the old one for every other key, and the tied row's
        // key is one of them.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_KEYED_SCAN_INDEX_OPEN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_SPARSE_PUBLICATION_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL INDEX, amount DOUBLE) "
                    + "TIMESTAMP(created_at) PARTITION BY DAY WAL");
            createView();
            insertAndRefresh(
                    "('2026-01-01T09:20:00.000000Z', 'acct-1', 2.0)",
                    "('2026-01-01T09:20:00.000000Z', 'acct-2', 4.0)"
            );
            assertSingleRootAt("2026-01-01T09:20:00.000000Z");
            final long coldKeyedReplays;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                hooks(job).setForceOpenSegmentKeyedReplay(true);
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                        + "('2026-01-01T09:10:00.000000Z', 'acct-1', 8.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                coldKeyedReplays = job.getStatsForTest().get(OPEN_SEGMENT_COLD_KEYED_REPLAY_COUNT);
            }
            assertNoRefreshFaults("lv");
            final String viewRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:10:00.000000Z\tacct-1\t8.0\t1
                    2026-01-01T09:20:00.000000Z\tacct-1\t10.0\t2
                    2026-01-01T09:20:00.000000Z\tacct-2\t4.0\t1
                    """;
            assertViewRows(viewRows);

            restartAndAssertRestoredOverATie(viewRows, 0);
            insertAndRefresh("('2026-01-01T09:30:00.000000Z', 'acct-2', 16.0)");
            assertViewRows(viewRows + "2026-01-01T09:30:00.000000Z\tacct-2\t20.0\t2\n");
            Assert.assertEquals(
                    "a cold replay by key would re-version the newest root without the tied row",
                    0,
                    coldKeyedReplays
            );
        });
    }

    @Test
    public void testARestartRestoresATieTheLastRestartReplayedAfterALateRowBelowIt() throws Exception {
        // The first restart replays the tied row onto the root it restores, as a live run would have
        // folded it. Only the batch minimum the restore leaves behind tells the next repair that the
        // root's timestamp group has grown.
        assertMemoryLeak(() -> {
            createBase("");
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + SPLICE_SEEDED_ROWS);
            drainWalQueue();
            createView();
            insertAndRefresh(SPLICE_ROOT_TIE);
            assertSingleRootAt("2026-01-03T09:00:00.000000Z");
            restartAndAssertRestoredOverATie(SPLICE_ROOT_TIE_OUTPUT, 1);

            final long segmentRepairs = landALateRowBelowATieOnTheNewestRoot();
            restartAndAssertRestoredOverATie(SPLICE_LATE_ROW_OUTPUT, 0);
            insertAndRefresh("('2026-01-03T09:10:00.000000Z', 'acct-2', 32.0)");
            assertViewRows(SPLICE_LATE_ROW_OUTPUT + "2026-01-03T09:10:00.000000Z\tacct-2\t40.0\t2\n");
            Assert.assertEquals("closed segments repaired over their own range", 0, segmentRepairs);
        });
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootWhileARepairAcrossTwoDaysIsParked() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> assertRestartRestoresATieWhileARepairAcrossTwoDaysIsParked(false));
    }

    @Test
    public void testARestartRestoresATieOnTheNewestRootWhileARepairAcrossTwoDaysIsParkedOverABaseThatLostADay() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> assertRestartRestoresATieWhileARepairAcrossTwoDaysIsParked(true));
    }

    @Test
    public void testARebuildThatGetsPastAMidDrainFaultEndsTheRetryStreak() throws Exception {
        // A live repair marker declines the restore, so the mid-drain recovery rebuilds the view
        // from the applied base. See failMidDrainIntoARebuildThenIdleThenFailOnce.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        fault.reportReadErrno(ERRNO_EIO);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            insertAndRefresh(FOUR_ROWS);
            writeRepairMarker(instance("lv"));
            failMidDrainIntoARebuildThenIdleThenFailOnce(fault, "2026-01-02", "2026-01-03");
            events.assertLogged(LiveViewEvent.RUNTIME_RESTORE_DECLINED_REBUILDING, "[view=lv, cause=mid-drain refresh failure, reason=prefix preservation repair marker present]");
            assertViewRows(SEVEN_ROWS_OUTPUT + "2026-01-03T09:00:00.000000Z\tacct-1\t128.0\t1\n");
        });
    }

    @Test
    public void testADedupRebuildThatGetsPastAMidDrainFaultEndsTheRetryStreak() throws Exception {
        // No marker this time: the collapsed duplicate makes the restore's replay disagree with the
        // view's durable output, so the restore fails and the mid-drain recovery falls back to the
        // rebuild, as testARestoreThatCannotReproduceTheViewFallsBackToTheRebuild's drift recovery
        // does. See failMidDrainIntoARebuildThenIdleThenFailOnce.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        fault.reportReadErrno(ERRNO_EIO);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(COLLAPSED_DUPLICATE_ROWS);
            failMidDrainIntoARebuildThenIdleThenFailOnce(fault, "2026-01-03", "2026-01-04");
            events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORE_FAILED_REBUILDING, "\\[view=lv, cause=mid-drain refresh failure, .*does not match durable materialization");
            assertViewRows(COLLAPSED_DUPLICATE_OUTPUT
                    + "2026-01-03T09:20:00.000000Z\tacct-2\t16.0\t1\n"
                    + "2026-01-03T09:30:00.000000Z\tacct-1\t48.0\t2\n"
                    + "2026-01-03T09:40:00.000000Z\tacct-2\t80.0\t2\n"
                    + "2026-01-04T09:00:00.000000Z\tacct-1\t128.0\t1\n");
        });
    }

    @Test
    public void testARestoreWhoseRepairGetsPastAMidDrainFaultEndsTheRetryStreak() throws Exception {
        // The restore puts the view back at its applied watermark, in front of the commits the
        // fault stopped, unless its replay meets an out-of-order commit in the gap above the root
        // and hands off to the out-of-order repair. That repair pins the base's applied head rather
        // than the watermark, so it consumes the commits the fault stopped from the applied base,
        // as the rebuild in failMidDrainIntoARebuildThenIdleThenFailOnce does, and no later turn
        // has anything left to get past. The recovery itself therefore has to end the retry
        // streak: one it left standing would still measure from the first fault when a second, on
        // a new commit, arrives a minute later, and that one fault would exhaust the duration
        // budget and invalidate a view that recovered long before.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        fault.reportReadErrno(ERRNO_EIO);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(O3_IN_THE_REPLAY_GAP);
            assertViewRows(O3_GAP_OUTPUT);
            final LiveViewInstance instance = instance("lv");
            final long processedBeforeFault;
            final long baseHeadAtFault;
            final int retryCountAfterRestore;
            final long retryStartAfterRestore;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // As in testAMidDrainRestoreWhoseParkedRepairMeetsAnExhaustedBudgetIsDiscarded, with
                // the repair's turn budget left at its default, so the repair the restore hands off
                // to finishes on the failing turn rather than parking.
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:00:00.000000Z', 'acct-1', 1.0)");
                drainWalQueue();
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:10:00.000000Z', 'acct-1', 2.0)");
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:20:00.000000Z', 'acct-1', 4.0)");
                drainWalQueue();
                runOnePass(job);
                assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_FIRST_ROW_OUTPUT);
                processedBeforeFault = instance.getLastProcessedSeqTxn();
                baseHeadAtFault = engine.getTableSequencerAPI().lastTxn(baseToken);

                fault.arm(1);
                runOnePass(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertEquals(
                        "the repair must have come out of the failing turn's own in-process restore",
                        1,
                        instance.getCheckpointRuntimeRestores()
                );
                Assert.assertNull("the repair must have finished on the failing turn", instance.getSuspendedRepair());
                Assert.assertEquals(
                        "the restore's repair must have consumed every commit the fault stopped",
                        baseHeadAtFault,
                        instance.getLastProcessedSeqTxn()
                );
                assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_OUTPUT);
                retryCountAfterRestore = instance.getFlushRetryCount();
                retryStartAfterRestore = instance.getFlushRetryStartUs();

                // No base commit for longer than the duration budget, so no turn has work to do.
                setCurrentMicros(currentMicros + engine.getConfiguration().getLiveViewFlushRetryMaxDurationMicros());
                driveRefreshToQuiescence(job);

                // One unrelated fault on the first read of a new commit, as in
                // failMidDrainIntoARebuildThenIdleThenFailOnce.
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-05T09:00:00.000000Z', 'acct-1', 256.0)");
                drainWalQueue();
                fault.arm(0);
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                job.run();
                Assert.assertTrue("the new commit's read must have been failed", fault.hasFired());
                Assert.assertFalse("one fault long after the view recovered must not invalidate it", instance.isInvalid());
                Assert.assertEquals("the later fault starts a streak of its own", 1, instance.getFlushRetryCount());
                driveRefreshToQuiescence(job);
            }

            Assert.assertFalse(instance.isInvalid());
            Assert.assertEquals("the two injected faults", 2, instance.getRefreshFaultCount());
            Assert.assertEquals("the turn that drained past the later fault zeroes its streak", 0, instance.getFlushRetryCount());
            Assert.assertEquals(
                    "the view must have materialized the commit the later fault stopped",
                    engine.getTableSequencerAPI().lastTxn(baseToken),
                    instance.getLastProcessedSeqTxn()
            );
            Assert.assertEquals("the restore that got past the first fault ends its streak", 0, retryCountAfterRestore);
            Assert.assertEquals(Numbers.LONG_NULL, retryStartAfterRestore);
            events.assertLoggedRE(LiveViewEvent.O3_REPLAY, "\\[view=lv, .*advanceTo=" + processedBeforeFault
                    + ", pinnedSeqTxn=" + baseHeadAtFault + ", ");
            // The fault the recovery got past, which nothing else reports.
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_RECOVERY_ADVANCED, LogLevel.ERROR, "\\[view=lv, fromSeqTxn=" + processedBeforeFault + ", toSeqTxn=" + baseHeadAtFault + ", " + EIO_READ_ERROR_RE);
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED, LogLevel.CRITICAL, "\\[view=lv, retryCount=1, " + EIO_READ_ERROR_RE);
            events.assertNotLogged(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED);
            events.assertNotLogged(LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_SEED_RESUME, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_REFUSED_RESTORE, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_FAILED_RESTORE);
            assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_OUTPUT + "2026-01-05T09:00:00.000000Z\tacct-1\t256.0\t1\n");
        });
    }

    @Test
    public void testARebuildThatGetsPastAMidDrainFaultEndsTheStreakAnEarlierFaultStarted() throws Exception {
        // In the cases above, the recovery that gets past the fault answers the first fault of its
        // streak, so there is no earlier charge for it to end. Here the first fault meets a base
        // whose apply stands where the view does, as in
        // testARebuildThatCannotGetPastAMidDrainFaultExhaustsTheRetryBudget: its rebuild gets past
        // nothing, and the turn is charged, which starts the streak clock. The base then applies,
        // and the next drain meets a second fault, whose rebuild consumes every commit either fault
        // stopped. That rebuild has to end the streak the first fault started. One it left standing
        // would still measure from the first fault when a third, on a new commit, arrives a minute
        // later, and that one fault would exhaust the duration budget and invalidate a view that
        // recovered long before.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        fault.reportReadErrno(ERRNO_EIO);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final long appliedSeqTxn = instance.getLastProcessedSeqTxn();
            final long firstFaultUs = instance.getLastFlushTimeUs();
            final long baseHeadAtFault;
            final int retryCountAfterAdvance;
            final long retryStartAfterAdvance;
            // Both recoveries rebuild behind a marker. The first rebuild seals a fresh root that the
            // second recovery would restore from instead, so the second drain stamps one again.
            writeRepairMarker(instance);
            execute("ALTER TABLE tx SUSPEND WAL");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The stuck-rebuild case's three commits, level with one another for the same
                // reason, which the suspended apply leaves ahead of the base's applied head.
                setCurrentMicros(firstFaultUs);
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-2', 16.0)");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-1', 32.0)");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 64.0)");
                baseHeadAtFault = engine.getTableSequencerAPI().lastTxn(baseToken);
                fault.arm(2);
                drainJob(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertEquals("the first rebuild stood where the view stood", appliedSeqTxn, instance.getLastProcessedSeqTxn());
                Assert.assertEquals("a rebuild that got past nothing is charged to the duration alone", 0, instance.getFlushRetryCount());
                Assert.assertEquals("a rebuild that got past nothing starts the streak clock", firstFaultUs, instance.getFlushRetryStartUs());

                // The base applies the three commits, and the next commit notification re-drains
                // them into a second fault on the same read.
                execute("ALTER TABLE tx RESUME WAL");
                drainWalQueue();
                writeRepairMarker(instance);
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                fault.arm(2);
                engine.getLiveViewStateStore().notifyBaseTableCommit(baseToken, baseHeadAtFault);
                drainJob(job);
                Assert.assertTrue("the re-drain's segment read must have been failed", fault.hasFired());
                Assert.assertEquals(
                        "the second rebuild must have consumed every commit the faults stopped",
                        baseHeadAtFault,
                        instance.getLastProcessedSeqTxn()
                );
                retryCountAfterAdvance = instance.getFlushRetryCount();
                retryStartAfterAdvance = instance.getFlushRetryStartUs();

                // No base commit for longer than the duration budget, so no turn has work to do.
                setCurrentMicros(currentMicros + engine.getConfiguration().getLiveViewFlushRetryMaxDurationMicros());
                driveRefreshToQuiescence(job);

                // One unrelated fault on the first read of a new commit, as in
                // failMidDrainIntoARebuildThenIdleThenFailOnce.
                execute("INSERT INTO tx VALUES ('2026-01-03T09:00:00.000000Z', 'acct-1', 128.0)");
                drainWalQueue();
                fault.arm(0);
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                job.run();
                Assert.assertTrue("the new commit's read must have been failed", fault.hasFired());
                Assert.assertFalse("one fault long after the view recovered must not invalidate it", instance.isInvalid());
                Assert.assertEquals("the later fault starts a streak of its own", 1, instance.getFlushRetryCount());
                driveRefreshToQuiescence(job);
            }

            Assert.assertFalse(instance.isInvalid());
            Assert.assertEquals("the three injected faults", 3, instance.getRefreshFaultCount());
            Assert.assertEquals("the turn that drained past the later fault zeroes its streak", 0, instance.getFlushRetryCount());
            Assert.assertEquals(
                    "the view must have materialized the commit the later fault stopped",
                    engine.getTableSequencerAPI().lastTxn(baseToken),
                    instance.getLastProcessedSeqTxn()
            );
            Assert.assertEquals("the rebuild that got past the second fault ends the first fault's streak", 0, retryCountAfterAdvance);
            Assert.assertEquals(Numbers.LONG_NULL, retryStartAfterAdvance);
            Assert.assertEquals("every recovery rebuilt", 0, instance.getCheckpointRuntimeRestores());
            events.assertLogged(LiveViewEvent.RUNTIME_RESTORE_DECLINED_REBUILDING, "[view=lv, cause=mid-drain refresh failure, reason=prefix preservation repair marker present]");
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, LogLevel.ERROR, "\\[view=lv, retryCount=0, elapsedUs=0, " + EIO_READ_ERROR_RE);
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_RECOVERY_ADVANCED, LogLevel.ERROR, "\\[view=lv, fromSeqTxn=" + appliedSeqTxn + ", toSeqTxn=" + baseHeadAtFault + ", " + EIO_READ_ERROR_RE);
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED, LogLevel.CRITICAL, "\\[view=lv, retryCount=1, " + EIO_READ_ERROR_RE);
            events.assertNotLogged(LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_SEED_RESUME, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_REFUSED_RESTORE, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_FAILED_RESTORE);
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-2\t16.0\t1
                    2026-01-02T09:20:00.000000Z\tacct-1\t44.0\t3
                    2026-01-02T09:20:00.000000Z\tacct-3\t64.0\t1
                    2026-01-03T09:00:00.000000Z\tacct-1\t128.0\t1
                    """);
        });
    }

    @Test
    public void testARebuildThatCannotGetPastAMidDrainFaultExhaustsTheRetryBudget() throws Exception {
        // The rebuild pins the base's applied head, not the head the drain read from raw WAL. Here
        // the base's own apply stands where the view does - an operator's SUSPEND WAL, or in the
        // wild a segment the apply cannot read either - so the rebuild recomputes the view where it
        // already stood and leaves the commit the fault stopped ahead of it. Every later drain meets
        // the fault again. A rebuild like that got past nothing and must be charged like a restore,
        // to the duration budget, or a fault that does not clear would rebuild the whole view on
        // every commit notification, forever, with neither budget able to run out.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, STUCK_REBUILD_RETRY_MAX);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS, STUCK_REBUILD_RETRY_MAX_DURATION_MICROS);
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        fault.reportReadErrno(ERRNO_EIO);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final long appliedSeqTxn = instance.getLastProcessedSeqTxn();
            // Every recovery rebuilds behind a marker. Each rebuild seals a fresh root that the
            // next recovery would restore from instead, so every drain below stamps one again.
            writeRepairMarker(instance);
            execute("ALTER TABLE tx SUSPEND WAL");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // As in insertThreeAndFailMidDrain, but the three rows share one timestamp. A
                // rebuild leaves the frontier the failed turn fed the view up to, and the next
                // drain re-feeds the same commits from below it: rows strictly under it would read
                // as out of order, and the drain would wait for the base's apply rather than meet
                // the fault again. Rows level with it are an ordinary forward append.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-2', 16.0)");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-1', 32.0)");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 64.0)");
                fault.arm(2);
                drainJob(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                // The fallback scan drives a view only as far as the base has applied, so what
                // re-drains the three commits is the next commit notification.
                for (int i = 0; i < STUCK_REBUILD_MAX_DRIVES && !instance.isInvalid(); i++) {
                    writeRepairMarker(instance);
                    advanceClockToNextRefreshPass();
                    fault.arm(2);
                    engine.getLiveViewStateStore().notifyBaseTableCommit(baseToken, appliedSeqTxn + 3);
                    drainJob(job);
                    Assert.assertTrue("every drain must meet the fault again", fault.hasFired());
                }
            }

            Assert.assertTrue("a fault the rebuild cannot get past must exhaust the retry budget", instance.isInvalid());
            Assert.assertEquals("flush retry budget exhausted", instance.getStateReader().getInvalidationReason());
            Assert.assertEquals(
                    "one fault per charged turn, until the duration budget runs out",
                    STUCK_REBUILD_CHARGED_TURNS,
                    instance.getRefreshFaultCount()
            );
            Assert.assertEquals("every rebuild stood where the view stood", appliedSeqTxn, instance.getLastProcessedSeqTxn());
            Assert.assertEquals("every recovery rebuilt", 0, instance.getCheckpointRuntimeRestores());
            events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=mid-drain refresh failure]");
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, LogLevel.ERROR, "\\[view=lv, retryCount=0, elapsedUs=" + refreshRetryStreakMicros(STUCK_REBUILD_CHARGED_TURNS - 1)
                    + ", " + EIO_READ_ERROR_RE);
            events.assertLoggedRE(LiveViewEvent.REFRESH_BUDGET_EXHAUSTED, LogLevel.CRITICAL, "\\[view=lv, retryCount=0, elapsedUs=" + refreshRetryStreakMicros(STUCK_REBUILD_CHARGED_TURNS) + ", " + EIO_READ_ERROR_RE);
            events.assertNotLogged(LiveViewEvent.REFRESH_FAILED_RECOVERY_ADVANCED);
            // Nothing past the base's applied head reached the output.
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    """);
        });
    }

    @Test
    public void testARebuildThatStopsBelowAMidDrainFaultExhaustsTheRetryBudget() throws Exception {
        // Between the case above and the ones whose rebuild gets past the fault: the base has
        // applied part of what the view has not, but not the commit the fault stops. The first
        // rebuild moves the view up to the base's applied head, below the fault, and its turn goes
        // uncharged. Every drain after it meets the fault again, and every rebuild after it stands
        // where the view stands, so each of those turns is charged and the duration budget runs
        // out. A rule that let the one move forward excuse the rebuilds after it would rebuild the
        // whole view on every commit notification, forever.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, STUCK_REBUILD_RETRY_MAX);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS, STUCK_REBUILD_RETRY_MAX_DURATION_MICROS);
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        fault.reportReadErrno(ERRNO_EIO);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final long appliedSeqTxn = instance.getLastProcessedSeqTxn();
            final long baseAppliedAtFault;
            int turns = 0;
            // Every recovery rebuilds behind a marker, which every drain below stamps again.
            writeRepairMarker(instance);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Four commits level with one another, for the reason the case above gives. The base
                // applies the first two and not the last two, and the first drain feeds the first
                // three and fails the read of the fourth.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-2', 16.0)");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-1', 32.0)");
                drainWalQueue();
                execute("ALTER TABLE tx SUSPEND WAL");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 64.0)");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-4', 128.0)");
                baseAppliedAtFault = engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn();
                final long baseHead = engine.getTableSequencerAPI().lastTxn(baseToken);
                Assert.assertEquals("the base applied the first two commits", appliedSeqTxn + 2, baseAppliedAtFault);
                Assert.assertEquals(appliedSeqTxn + 4, baseHead);
                fault.arm(3);
                drainJob(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertEquals(
                        "the first rebuild must have moved the view up to the base's applied head",
                        baseAppliedAtFault,
                        instance.getLastProcessedSeqTxn()
                );
                Assert.assertEquals("a rebuild that moved the view forward is not charged", 0, instance.getFlushRetryCount());
                // As in the case above, what re-drains the stopped commits is the next commit
                // notification. Each drain feeds the third commit and fails the read of the fourth.
                for (; turns < STUCK_REBUILD_MAX_DRIVES && !instance.isInvalid(); turns++) {
                    writeRepairMarker(instance);
                    advanceClockToNextRefreshPass();
                    fault.arm(1);
                    engine.getLiveViewStateStore().notifyBaseTableCommit(baseToken, baseHead);
                    drainJob(job);
                    Assert.assertTrue("every drain must meet the fault again", fault.hasFired());
                }
            }

            Assert.assertTrue("a fault the view keeps standing below must exhaust the retry budget", instance.isInvalid());
            Assert.assertEquals("flush retry budget exhausted", instance.getStateReader().getInvalidationReason());
            Assert.assertEquals("charged turns until the duration budget runs out", STUCK_REBUILD_CHARGED_TURNS, turns);
            Assert.assertEquals("the uncharged fault and one per charged turn", 1 + STUCK_REBUILD_CHARGED_TURNS, instance.getRefreshFaultCount());
            Assert.assertEquals("every later rebuild stood where the view stood", baseAppliedAtFault, instance.getLastProcessedSeqTxn());
            Assert.assertEquals("every recovery rebuilt", 0, instance.getCheckpointRuntimeRestores());
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_RECOVERY_ADVANCED, LogLevel.ERROR, "\\[view=lv, fromSeqTxn=" + appliedSeqTxn + ", toSeqTxn=" + baseAppliedAtFault + ", " + EIO_READ_ERROR_RE);
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, LogLevel.ERROR, "\\[view=lv, retryCount=0, elapsedUs=" + refreshRetryStreakMicros(STUCK_REBUILD_CHARGED_TURNS - 1)
                    + ", " + EIO_READ_ERROR_RE);
            events.assertLoggedRE(LiveViewEvent.REFRESH_BUDGET_EXHAUSTED, LogLevel.CRITICAL, "\\[view=lv, retryCount=0, elapsedUs=" + refreshRetryStreakMicros(STUCK_REBUILD_CHARGED_TURNS) + ", " + EIO_READ_ERROR_RE);
            // Nothing past the base's applied head reached the output.
            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-2\t16.0\t1
                    2026-01-02T09:20:00.000000Z\tacct-1\t44.0\t3
                    """);
        });
    }

    @Test
    public void testARestoreRepairThatGotPastAFaultDoesNotExcuseALaterFaultThatDoesNotClear() throws Exception {
        // The restore's route to the case above. The first fault's restore hands off to the
        // out-of-order repair, as in testARestoreWhoseRepairGetsPastAMidDrainFaultEndsTheRetryStreak,
        // which consumes the commits the fault stopped, and the turn goes uncharged. Once that
        // repair has resolved the out-of-order commit, a later restore's replay does not hand off
        // again: it puts the view back at its applied watermark, in front of the commit a fault
        // that does not clear stops. Each of those turns is charged until the duration budget runs
        // out.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, STUCK_REBUILD_RETRY_MAX);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS, STUCK_REBUILD_RETRY_MAX_DURATION_MICROS);
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        fault.reportReadErrno(ERRNO_EIO);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(O3_IN_THE_REPLAY_GAP);
            final LiveViewInstance instance = instance("lv");
            final long processedBeforeFault;
            final long baseHeadAtFault;
            final long stuckAt;
            int turns = 0;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Day four as in testARestoreWhoseRepairGetsPastAMidDrainFaultEndsTheRetryStreak.
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:00:00.000000Z', 'acct-1', 1.0)");
                drainWalQueue();
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:10:00.000000Z', 'acct-1', 2.0)");
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:20:00.000000Z', 'acct-1', 4.0)");
                drainWalQueue();
                runOnePass(job);
                processedBeforeFault = instance.getLastProcessedSeqTxn();
                baseHeadAtFault = engine.getTableSequencerAPI().lastTxn(baseToken);
                fault.arm(1);
                runOnePass(job);
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertEquals(
                        "the repair must have come out of the failing turn's own in-process restore",
                        1,
                        instance.getCheckpointRuntimeRestores()
                );
                Assert.assertEquals(
                        "the restore's repair must have consumed every commit the fault stopped",
                        baseHeadAtFault,
                        instance.getLastProcessedSeqTxn()
                );
                Assert.assertEquals("a restore whose repair moved the view forward is not charged", 0, instance.getFlushRetryCount());

                // Day five: one commit the view drains clean, then day four's shape again, one
                // commit with a task of its own and two coalesced behind it.
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-05T09:00:00.000000Z', 'acct-1', 256.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-05T09:10:00.000000Z', 'acct-1', 512.0)");
                drainWalQueue();
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-05T09:20:00.000000Z', 'acct-1', 1024.0)");
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-05T09:30:00.000000Z', 'acct-1', 2048.0)");
                drainWalQueue();
                runOnePass(job);
                stuckAt = instance.getLastProcessedSeqTxn();
                final long baseHead = engine.getTableSequencerAPI().lastTxn(baseToken);
                Assert.assertEquals("the two coalesced commits wait for the next turn", baseHead - 2, stuckAt);
                // Each turn feeds the first coalesced commit and fails the read of the second.
                for (; turns < STUCK_REBUILD_MAX_DRIVES && !instance.isInvalid(); turns++) {
                    fault.arm(1);
                    engine.getLiveViewStateStore().notifyBaseTableCommit(baseToken, baseHead);
                    runOnePass(job);
                    Assert.assertTrue("every turn must meet the fault again", fault.hasFired());
                }
            }

            Assert.assertTrue("a fault that does not clear must exhaust the retry budget", instance.isInvalid());
            Assert.assertEquals("flush retry budget exhausted", instance.getStateReader().getInvalidationReason());
            Assert.assertEquals("charged turns until the duration budget runs out", STUCK_REBUILD_CHARGED_TURNS, turns);
            Assert.assertEquals("the uncharged fault and one per charged turn", 1 + STUCK_REBUILD_CHARGED_TURNS, instance.getRefreshFaultCount());
            Assert.assertEquals("every later restore put the view back where it stood", stuckAt, instance.getLastProcessedSeqTxn());
            Assert.assertEquals("every recovery restored", 1 + STUCK_REBUILD_CHARGED_TURNS, instance.getCheckpointRuntimeRestores());
            events.assertLoggedRE(LiveViewEvent.O3_REPLAY, "\\[view=lv, .*advanceTo=" + processedBeforeFault
                    + ", pinnedSeqTxn=" + baseHeadAtFault + ", ");
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_RECOVERY_ADVANCED, LogLevel.ERROR, "\\[view=lv, fromSeqTxn=" + processedBeforeFault + ", toSeqTxn=" + baseHeadAtFault + ", " + EIO_READ_ERROR_RE);
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, LogLevel.ERROR, "\\[view=lv, retryCount=0, elapsedUs=" + refreshRetryStreakMicros(STUCK_REBUILD_CHARGED_TURNS - 1)
                    + ", " + EIO_READ_ERROR_RE);
            events.assertLoggedRE(LiveViewEvent.REFRESH_BUDGET_EXHAUSTED, LogLevel.CRITICAL, "\\[view=lv, retryCount=0, elapsedUs=" + refreshRetryStreakMicros(STUCK_REBUILD_CHARGED_TURNS) + ", " + EIO_READ_ERROR_RE);
            // Nothing past the commit the view stood on reached the output.
            assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_OUTPUT
                    + "2026-01-05T09:00:00.000000Z\tacct-1\t256.0\t1\n"
                    + "2026-01-05T09:10:00.000000Z\tacct-1\t768.0\t2\n");
        });
    }

    @Test
    public void testAMidDrainBreachARebuildGetsPastStillInvalidatesTheView() throws Exception {
        // A rebuild that moves the view forward ends the retry streak and charges nothing, but
        // not for a breach of the view's own refresh memory limit. The view's working set does not
        // fit the limit its operator set, and a rebuild answers nothing about that, so the breach
        // invalidates the view on its first turn with the tracker's own message, as it does
        // behind a restore.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        // Fits everything the view does here; the fault supplies the breach.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 67_108_864);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            writeRepairMarker(instance);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // As in insertThreeAndFailMidDrain, with the read of the third commit breaching
                // the limit instead of failing its open.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-2', 16.0)");
                drainWalQueue();
                execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-1', 32.0)");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-2', 64.0)");
                drainWalQueue();
                fault.armBreach(2, instance.getMemoryTracker());
                drainJob(job);
                Assert.assertTrue("the mid-drain segment read must have breached the limit", fault.hasFired());
            }

            Assert.assertEquals(
                    "the rebuild must have moved the view past the commits the breach stopped",
                    engine.getTableSequencerAPI().lastTxn(baseToken),
                    instance.getLastProcessedSeqTxn()
            );
            Assert.assertEquals("the breach is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertTrue("a breach of the view's own limit must invalidate it", instance.isInvalid());
            TestUtils.assertContains(instance.getInvalidationReason(), "query memory limit exceeded [workload=LIVE_VIEW_REFRESH");
            events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=mid-drain refresh failure]");
            events.assertLogged(LiveViewEvent.REFRESH_MEMORY_LIMIT_EXCEEDED, "[view=lv");
            events.assertNotLogged(LiveViewEvent.REFRESH_FAILED_RECOVERY_ADVANCED);
        });
    }

    @Test
    public void testAMidDrainFaultThatOutlastsTheRetryCountThenClearsLetsTheViewConverge() throws Exception {
        // A mid-drain fault whose restore puts the view back in front of the commits it stopped is
        // charged to the duration budget alone, so a transient one - a disk freeing up, a burst of
        // open files, a read error on network storage - gets the whole duration budget to clear, and
        // the retry backoff paces the turns meanwhile. Here the fault outlasts the count budget twice
        // over, well inside the duration budget, and then clears: the view must ride it out.
        // A different fault in the same streak, one that strikes before the turn feeds a row and is
        // counted, must then find the count budget as the recovered faults before it left it.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        fault.reportReadErrno(ERRNO_EIO);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            Assert.assertTrue(
                    "the fault must outlast the count budget",
                    TRANSIENT_FAULT_TURNS > engine.getConfiguration().getLiveViewFlushRetryMax()
            );
            final long maxDurationMicros = engine.getConfiguration().getLiveViewFlushRetryMaxDurationMicros();
            Assert.assertTrue(
                    "the fault must clear inside the duration budget",
                    refreshRetryStreakMicros(TRANSIENT_FAULT_TURNS + 2) < maxDurationMicros
            );
            final LiveViewInstance instance = instance("lv");
            final long durableSeqTxn = instance.getLastProcessedSeqTxn();
            final long firstFaultUs = instance.getLastFlushTimeUs();
            final int retryCountWhileFaulting;
            final long retryStartWhileFaulting;
            int turns = 0;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // As in insertThreeAndFailMidDrain, with one job pass rather than a drain: the pass
                // after the failing one would derive the three commits into the lead again, and the
                // next flush would commit them with no fault left to meet.
                setCurrentMicros(firstFaultUs);
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-2', 16.0)");
                drainWalQueue();
                execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-1', 32.0)");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-2', 64.0)");
                drainWalQueue();
                fault.arm(2);
                job.run();
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertEquals("the recovery must have restored the runtime", 1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("the restore puts the view back where it stood", durableSeqTxn, instance.getLastProcessedSeqTxn());
                // Every turn after it re-drains the three commits from the durable output, feeds
                // the first and fails the read of the second.
                for (; turns < TRANSIENT_FAULT_TURNS && !instance.isInvalid(); turns++) {
                    fault.arm(1);
                    runOnePass(job);
                    Assert.assertTrue("every turn must meet the fault again", fault.hasFired());
                }
                Assert.assertFalse(
                        "a mid-drain fault that clears inside the duration budget must not invalidate the view",
                        instance.isInvalid()
                );
                Assert.assertEquals(TRANSIENT_FAULT_TURNS, turns);
                Assert.assertEquals(
                        "every turn's fault struck mid-drain, and its recovery restored",
                        TRANSIENT_FAULT_TURNS + 1,
                        instance.getCheckpointRuntimeRestores()
                );
                Assert.assertEquals("no restore got past the fault", durableSeqTxn, instance.getLastProcessedSeqTxn());
                retryCountWhileFaulting = instance.getFlushRetryCount();
                retryStartWhileFaulting = instance.getFlushRetryStartUs();

                // A different fault in the same streak: the first read of the next turn, before the
                // turn feeds a row, so no recovery runs and the turn is counted.
                fault.arm(0);
                runOnePass(job);
                Assert.assertTrue("the next turn's first read must have been failed", fault.hasFired());
                Assert.assertFalse("the recovered faults must not have spent the count budget", instance.isInvalid());
                Assert.assertEquals("the counted fault is the streak's first", 1, instance.getFlushRetryCount());
                Assert.assertEquals("the streak still measures from the first fault", firstFaultUs, instance.getFlushRetryStartUs());

                // The fault has cleared.
                driveRefreshToQuiescence(job);
            }

            Assert.assertFalse(instance.isInvalid());
            Assert.assertEquals("the recovered faults leave the count alone", 0, retryCountWhileFaulting);
            Assert.assertEquals("the first recovered fault starts the duration clock", firstFaultUs, retryStartWhileFaulting);
            Assert.assertEquals("the turn that got past the fault zeroes the streak", 0, instance.getFlushRetryCount());
            Assert.assertEquals(Numbers.LONG_NULL, instance.getFlushRetryStartUs());
            Assert.assertEquals("the mid-drain faults and the counted one", TRANSIENT_FAULT_TURNS + 2, instance.getRefreshFaultCount());
            Assert.assertEquals(engine.getTableSequencerAPI().lastTxn(baseToken), instance.getLastProcessedSeqTxn());
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, LogLevel.ERROR, "\\[view=lv, retryCount=0, elapsedUs=" + refreshRetryStreakMicros(TRANSIENT_FAULT_TURNS + 1) + ", " + EIO_READ_ERROR_RE);
            events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED, LogLevel.CRITICAL, "\\[view=lv, retryCount=1, " + EIO_READ_ERROR_RE);
            events.assertNotLogged(LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_SEED_RESUME, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_REFUSED_RESTORE, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_FAILED_RESTORE);
            assertViewRows(SEVEN_ROWS_OUTPUT);
        });
    }

    @Test
    public void testAGateRecoveryThatGetsPastAFailedRecoveryEndsTheRetryStreakBeforeAFirstReadFault() throws Exception {
        failARecoveryThenGetPastItAtTheGateBeforeAFault(false);
    }

    @Test
    public void testAGateRecoveryThatGetsPastAFailedRecoveryEndsTheRetryStreakBeforeAMidDrainFault() throws Exception {
        failARecoveryThenGetPastItAtTheGateBeforeAFault(true);
    }

    /**
     * The values of the {@code k}-th of a run of one-row base commits on 2026-01-04, ten minutes
     * apart from 09:00 and alternating between acct-1 (even {@code k}) and acct-2, with an amount
     * of {@code 10 * (k + 1)}. Every account the run names is one the view's table has committed.
     */
    private static String alternatingAccountCommit(int k) {
        return "('2026-01-04T" + alternatingAccountTime(k) + "', 'acct-" + (k % 2 + 1) + "', " + 10 * (k + 1) + ".0)";
    }

    /**
     * The view's row for {@link #alternatingAccountCommit}{@code (k)}: the day's running sum and
     * count of the account's amounts, both anchored at midnight. The amounts acct-1 has taken by
     * its {@code m}-th row are 10, 30, ..., which sum to {@code 10 * m * m}; acct-2's are 20, 40,
     * ..., which sum to {@code 10 * m * (m + 1)}.
     */
    private static String alternatingAccountRow(int k) {
        final int m = k / 2 + 1;
        final int sum = k % 2 == 0 ? 10 * m * m : 10 * m * (m + 1);
        return "2026-01-04T" + alternatingAccountTime(k) + "\tacct-" + (k % 2 + 1) + '\t' + sum + ".0\t" + m + '\n';
    }

    private static String alternatingAccountTime(int k) {
        final int hour = 9 + k / 6;
        return (hour < 10 ? "0" : "") + hour + ':' + (k % 6) + "0:00.000000Z";
    }

    /**
     * Asserts the view's accumulators came back from its own timeline while it was refreshing,
     * rather than from a rebuild: the runtime restores counted, no timeline retired, no restart
     * rebuild started, and no debt left over.
     */
    private static void assertRestoredInProcess(LiveViewInstance instance, long expectedRestores) {
        Assert.assertEquals(
                "the view must have restored its runtime from the timeline while refreshing",
                expectedRestores,
                instance.getCheckpointRuntimeRestores()
        );
        Assert.assertEquals("a restore retires no timeline", 0, instance.getCheckpointTimelineResets());
        Assert.assertEquals("a restore starts no rebuild", 0, instance.getCheckpointRebuildAttempts());
        Assert.assertFalse("a restore settles the window-state debt", instance.isWindowStateDirty());
        Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
    }

    /**
     * Asserts what a disk-subset publish leaves behind when its apply did not land the turn's
     * block: a tier marked stale and a published slot without a stamp, which the fence of no
     * read passes.
     */
    // Waits for latch to open, bounded so that a thread that never reaches it fails the test
    // instead of hanging it.
    private static void awaitLatch(CountDownLatch latch) {
        try {
            Assert.assertTrue("a latch the test waits on never opened", latch.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private static void assertTierStandsDownForAnUnappliedBlock(LiveViewInstance instance) {
        Assert.assertTrue("the publish must mark the tier stale", instance.isTierStale());
        final LiveViewInMemoryTier tier = instance.getInMemoryTier();
        Assert.assertEquals(
                "the publish must leave the slot without a stamp",
                Numbers.LONG_NULL,
                tier.getSlot(tier.getPublishedIdx()).lvSeqTxn()
        );
    }

    /**
     * What a read of the view returns, under the header of {@link #VIEW_ROWS_QUERY}, once it holds
     * the rows {@link #FOUR_ROWS} derive and the rows of the first {@code count} commits
     * {@link #alternatingAccountCommit} names.
     */
    private static String fourRowsThenAlternatingAccountRows(int count) {
        final StringBuilder rows = new StringBuilder("""
                created_at\taccount_id\tcumulative_sum\tcumulative_count
                2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                """);
        for (int k = 0; k < count; k++) {
            rows.append(alternatingAccountRow(k));
        }
        return rows.toString();
    }

    /**
     * Forty ten-second groups on 2026-01-02 from midnight, each with one row for each of eight
     * accounts, as VALUES tuples.
     */
    private static String indexedAccountSeed() {
        final StringBuilder seed = new StringBuilder();
        for (int group = 0; group < 40; group++) {
            final int seconds = group * 10;
            for (int account = 1; account <= 8; account++) {
                if (!seed.isEmpty()) {
                    seed.append(", ");
                }
                seed.append(String.format(
                        "('2026-01-02T00:%02d:%02d.000000Z', 'acct-%d', %d.0)",
                        seconds / 60,
                        seconds % 60,
                        account,
                        group * 10 + account
                ));
            }
        }
        return seed.toString();
    }

    /**
     * Whether {@code name} is the base's amount column in its fourth day, outside the WAL, while
     * {@code isArmed}, which the first such open disarms and records in {@code hasFired}. The drain
     * of a deduplicating base reads the applied base, and reaches that file only after it fed every
     * row of the third day.
     */
    private static boolean isFailedDayFourAmountRead(LPSZ name, AtomicReference<String> baseDir, AtomicBoolean isArmed, AtomicBoolean hasFired) {
        final String dir = baseDir.get();
        if (isArmed.get()
                && dir != null
                && Utf8s.containsAscii(name, dir)
                && !Utf8s.containsAscii(name, "wal")
                && Utf8s.containsAscii(name, "2026-01-04")
                && Utf8s.endsWithAscii(name, Files.SEPARATOR + "amount.d")
                && isArmed.compareAndSet(true, false)) {
            hasFired.set(true);
            return true;
        }
        return false;
    }

    // Whether the refresh job's method named methodName is on the calling thread's stack.
    private static boolean isOnStack(String methodName) {
        return StackWalker.getInstance().walk(frames -> frames.anyMatch(
                frame -> LiveViewRefreshJob.class.getName().equals(frame.getClassName())
                        && methodName.equals(frame.getMethodName())
        ));
    }

    /**
     * Fails the restart restore's first open of the timeline once {@code isRestartFaultArmed} is
     * set, reporting EMFILE, then the first open under the view's checkpoint directory that a
     * running restore's anchor restore makes once {@code isAnchorFaultArmed} is set, reporting
     * {@code anchorErrno}.
     */
    private static FilesFacade newRestartThenGateAnchorRestoreFault(
            AtomicBoolean isRestartFaultArmed,
            AtomicBoolean hasRestartFaultFired,
            AtomicBoolean isAnchorFaultArmed,
            AtomicBoolean hasAnchorFaultFired,
            int anchorErrno
    ) {
        // The errno the next errno() read reports, set by the open that failed; 0 when none.
        final AtomicInteger pendingErrno = new AtomicInteger();
        return new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                final int errno = pendingErrno.getAndSet(0);
                return errno != 0 ? errno : super.errno();
            }

            @Override
            public long openRO(LPSZ name) {
                return isFailed(name) ? -1 : super.openRO(name);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                return isFailed(name) ? -1 : super.openRW(name, opts);
            }

            private boolean isFailed(LPSZ name) {
                if (isRestartFaultArmed.get()
                        && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TIMELINE_FILE_NAME)
                        && isOnStack("tryRestoreFromTimeline")
                        && isRestartFaultArmed.compareAndSet(true, false)) {
                    hasRestartFaultFired.set(true);
                    pendingErrno.set(ERRNO_EMFILE);
                    return true;
                }
                if (isAnchorFaultArmed.get()
                        && Utf8s.containsAscii(name, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME)
                        && isOnStack("restoreAnchorRoot")
                        && isOnStack("tryRestoreRuntimeFromTimeline")
                        && isAnchorFaultArmed.compareAndSet(true, false)) {
                    hasAnchorFaultFired.set(true);
                    pendingErrno.set(anchorErrno);
                    return true;
                }
                return false;
            }
        };
    }

    /**
     * Fails the first open for writing of the view's own {@code cumulative_sum} column in the
     * 2026-01-03 partition once {@code isArmed} is set: the apply of a block that opens that day
     * in the view's table.
     */
    private static FilesFacade newViewPartitionOpenFault(AtomicReference<String> viewDir, AtomicBoolean isArmed, AtomicBoolean hasFired) {
        return new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                final String dir = viewDir.get();
                if (isArmed.get()
                        && dir != null
                        && Utf8s.containsAscii(name, dir)
                        && Utf8s.containsAscii(name, "2026-01-03")
                        && Utf8s.endsWithAscii(name, "cumulative_sum.d")
                        && isArmed.compareAndSet(true, false)) {
                    hasFired.set(true);
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
    }

    /**
     * Fails the next {@code opensToFail} opens for writing of a live view's state file. A lead
     * flush opens that file first to persist the consumed watermark its apply earned, and again
     * to persist the rest of its state when that fails. One failure leaves the flush without a
     * persisted watermark and lets it finish; two fail the flush itself, behind its commit and
     * its apply.
     */
    private static FilesFacade newViewStateOpenFault(AtomicInteger opensToFail) {
        return new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, LiveViewState.LIVE_VIEW_STATE_FILE_NAME) && opensToFail.get() > 0) {
                    opensToFail.decrementAndGet();
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
    }

    /**
     * Asserts the view counts its SYMBOL key exactly as the base does.
     *
     * @param accountCounts one {@code account\tcount} line per account, in account order
     */
    private void assertAccountCountsMatchTheBase(String accountCounts) throws Exception {
        for (int i = 0; i < 2; i++) {
            final String table = i == 0 ? "tx" : "lv";
            assertQuery("SELECT account_id, count() FROM " + table + " ORDER BY account_id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("account_id\tcount\n" + accountCounts);
        }
    }

    /**
     * Asserts where the view's account ids stand: the accounts the view's table has committed,
     * and the exclusive bound of the ids the tier's symbol cache holds. The cache stands past
     * the table by the ids of an un-flushed lead, of a block the table has yet to apply, or of
     * a turn a recovery discarded, until a rewind takes the last of those back.
     */
    private void assertAccountIdsStandAt(LiveViewInstance instance, int committedCount, int cachedIdBound) {
        try (TableReader reader = getReader("lv")) {
            final int accountCol = reader.getMetadata().getColumnIndex("account_id");
            Assert.assertEquals(
                    "the accounts the view's table has committed",
                    committedCount,
                    reader.getSymbolMapReader(accountCol).getSymbolCount()
            );
            Assert.assertEquals(
                    "the bound of the account ids the tier's symbol cache holds",
                    cachedIdBound,
                    instance.getInMemoryTier().getSymbolCache().newSymbolMaxIdExclusive(accountCol)
            );
        }
    }

    /**
     * Asserts the view filters {@code account} by its SYMBOL key exactly as the base does: the
     * filter resolves the value to a raw id through the table's own symbol table, so a row the
     * view stores under an id its table committed to another account matches as that account.
     */
    private void assertAccountRowsMatchTheBase(String account, String expectedRows) throws Exception {
        for (int i = 0; i < 2; i++) {
            final String table = i == 0 ? "tx" : "lv";
            assertQuery("SELECT created_at, account_id FROM " + table + " WHERE account_id = '" + account + "'")
                    .noLeakCheck()
                    .timestamp("created_at")
                    .returns("created_at\taccount_id\n" + expectedRows);
        }
    }

    /**
     * Leaves the window-state debt for a turn of its own, as testAGateRestoreWhoseParkedRepairEndsTheTurn
     * does, and has the gate's recovery fail right after it committed output of day four's two rows
     * at 09:10: the reader pool of the view's table is full for the read that follows the commit.
     * Then asserts the failed recovery left the debt standing, and that the view converges on its
     * recompute.
     *
     * @param isGateRestoreFailed true fails the gate's restore on the missing timeline file, so the
     *                            rebuild behind it commits and fails; false has the restore hand
     *                            off to the out-of-order repair, which commits and fails
     */
    private void assertAGateRecoveryThatFailsAfterItsCommitRecoversBeforeTheDrain(boolean isGateRestoreFailed) throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(O3_IN_THE_REPLAY_GAP);
            assertViewRows(O3_GAP_OUTPUT);
            final LiveViewInstance instance = instance("lv");

            final boolean isDebtLeftByTheGate;
            final String failedRecovery = isGateRestoreFailed ? "rebuildActiveWindowStateFromAppliedBase" : "tryRestoreRuntimeFromTimeline";
            try (ViewReaderRefusal refusal = new ViewReaderRefusal(instance.getLiveViewToken(), failedRecovery)) {
                engine.setPoolListener(refusal);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    job.setHooksForTest(refusal);
                    // The first commit drains on its own turn, and the next two coalesce behind it
                    // so the fault strikes after the failing turn fed a row.
                    commitDayFourBehindATie();
                    runOnePass(job);
                    assertViewRows(O3_GAP_OUTPUT + DAY_FOUR_FIRST_ROW_OUTPUT);

                    // Both recoveries of the failing turn fail, which leaves the debt for a turn
                    // of its own.
                    fault.arm(1);
                    fault.armTimelineOpen();
                    fault.armAppliedScan();
                    runOnePass(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                    Assert.assertFalse("the recovery's restore must have been failed", fault.isTimelineOpenArmed());
                    Assert.assertTrue("the recovery's rebuild must have been failed", fault.hasAppliedScanFired());
                    Assert.assertTrue(
                            "the failed recovery must leave the window-state debt for the next turn",
                            instance.isWindowStateDirty()
                    );
                    final long watermarkBeforeTheGate = instance.getLastProcessedSeqTxn();

                    // The gate turn. Its recovery commits and then finds the pool full.
                    if (isGateRestoreFailed) {
                        fault.armTimelineOpen();
                    }
                    refusal.arm();
                    runOnePass(job);
                    Assert.assertFalse("the gate's restore must have been failed", fault.isTimelineOpenArmed());
                    Assert.assertEquals("the full pool must have refused one read", 1, refusal.getRefusals());
                    Assert.assertTrue(
                            "the pool must have refused the gate's recovery, after its commit",
                            refusal.isRefusedAfterTheCommit()
                    );
                    Assert.assertEquals(
                            "the failed recovery must not have moved the view's watermark",
                            watermarkBeforeTheGate,
                            instance.getLastProcessedSeqTxn()
                    );
                    isDebtLeftByTheGate = instance.isWindowStateDirty();

                    driveRefreshToQuiescence(job);
                } finally {
                    engine.setPoolListener(null);
                }
            }

            assertViewRowsMatchRecompute(O3_GAP_OUTPUT + DAY_FOUR_TIE_OUTPUT);
            Assert.assertTrue("the gate's failed recovery must leave the window-state debt standing", isDebtLeftByTheGate);
            Assert.assertFalse(instance.isInvalid());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse(instance.isWindowStateDirty());
            Assert.assertEquals("the mid-drain read and the refusal are the two faults", 2, instance.getRefreshFaultCount());
            events.assertLogged(isGateRestoreFailed ? REBUILD_REFUSED_BY_A_FULL_VIEW_READER_POOL : RESTORE_REFUSED_BY_A_FULL_VIEW_READER_POOL);
            events.assertNotLogged(LiveViewEvent.ROW_COUNT_MISMATCH_TIMELINE_RETIRED);

            shutdown();
            restart();
            Assert.assertFalse(instance("lv").isInvalid());
            assertNoRefreshFaults("lv");
            assertViewRowsMatchRecompute(O3_GAP_OUTPUT + DAY_FOUR_TIE_OUTPUT);
        });
    }

    /**
     * A deduplicating base whose range the dedup signal cannot vouch for drains the applied base,
     * appending each output row to the view's WAL writer as it goes. A fault after the drain
     * appended a row with an account new to the view's table fails the turn, and the restore
     * discards it - but the rolled-back writer goes back to the pool still holding that account
     * in its symbol map, so the next commit through it assigns that account the first new id,
     * whatever order the retry meets the new accounts in. A later commit with another new
     * account that sorts below the discarded row makes the retry meet it first, and intern it at
     * that first new id. The ids the tier serves would then swap the two accounts' labels, at
     * an unchanged symbol count, so the publish has to compare the values themselves and rebuild
     * the slot from disk.
     *
     * @param isLaterAccountBelow whether the later account's row sorts below the discarded row,
     *                            which reorders the new accounts against the writer's
     */
    private void assertAppliedScanRestoreKeepsAccountsOnTheirIds(boolean isLaterAccountBelow) throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            final long rawWalCleanCycles = instance("lv").getDedupRawWalCleanCycles();
            final String laterTs = isLaterAccountBelow ? "2026-01-02T09:20:00.000000Z" : "2026-01-02T09:40:00.000000Z";
            final String laterRow = laterTs + "\tacct-Y\t8.0\t1\n";
            final String accountXRow = "2026-01-02T09:30:00.000000Z\tacct-X\t2.0\t1\n";
            final String expectedRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    """
                    + (isLaterAccountBelow ? laterRow + accountXRow : accountXRow + laterRow)
                    + "2026-01-03T09:00:00.000000Z\tacct-1\t4.0\t1\n";
            final String accounts = """
                    acct-1\t4
                    acct-2\t1
                    acct-X\t1
                    acct-Y\t1
                    """;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The first commit brings acct-X twice on one key, which the base collapses, so
                // the dedup signal cannot vouch for the range and the turn drains the applied
                // base. The second opens a new day, whose first column open the fault fails.
                execute("""
                        INSERT INTO tx VALUES
                            ('2026-01-02T09:30:00.000000Z', 'acct-X', 1.0),
                            ('2026-01-02T09:30:00.000000Z', 'acct-X', 2.0)
                        """);
                execute("INSERT INTO tx VALUES ('2026-01-03T09:00:00.000000Z', 'acct-1', 4.0)");
                drainWalQueue();
                fault.armAppliedScan("2026-01-03");
                runOnePass(job);
                Assert.assertTrue("the applied scan's open of the new day must have been failed", fault.hasAppliedScanFired());
                events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");

                // acct-Y lands before the retry, above the frontier the restore went back to.
                execute("INSERT INTO tx VALUES ('" + laterTs + "', 'acct-Y', 8.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            assertViewRows(expectedRows);
            assertAccountCountsMatchTheBase(accounts);
            assertAccountRowsMatchTheBase("acct-X", "2026-01-02T09:30:00.000000Z\tacct-X\n");
            assertAccountRowsMatchTheBase("acct-Y", laterTs + "\tacct-Y\n");

            final LiveViewInstance instance = instance("lv");
            Assert.assertEquals("the turns must have drained the applied base", rawWalCleanCycles, instance.getDedupRawWalCleanCycles());
            assertRestoredInProcess(instance, 1);
            Assert.assertEquals("the applied scan fault is the one fault", 1, instance.getRefreshFaultCount());
            // No reader pinned the tier, so the restore's rebuild took back the id the discarded
            // turn interned acct-X at.
            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            if (isLaterAccountBelow) {
                events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_REBUILDING_TIER, SYMBOL_IDS_OUT_OF_STEP_REBUILT);
            } else {
                events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_REBUILDING_TIER);
            }
            assertSlotStampedAtTheViewTable(instance);

            // One more new account: the writer no longer holds anything the turn did not append,
            // so the drain and the apply agree on its id and the publish keeps the slot.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO tx VALUES ('2026-01-03T10:00:00.000000Z', 'acct-Z', 16.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            assertViewRows(expectedRows + "2026-01-03T10:00:00.000000Z\tacct-Z\t16.0\t1\n");
            assertAccountCountsMatchTheBase(accounts + "acct-Z\t1\n");
            assertAccountRowsMatchTheBase("acct-X", "2026-01-02T09:30:00.000000Z\tacct-X\n");
            assertAccountRowsMatchTheBase("acct-Z", "2026-01-03T10:00:00.000000Z\tacct-Z\n");
            if (isLaterAccountBelow) {
                events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_REBUILDING_TIER, SYMBOL_IDS_OUT_OF_STEP_REBUILT);
            } else {
                events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_REBUILDING_TIER);
            }
            Assert.assertEquals("the applied scan fault is the one fault", 1, instance("lv").getRefreshFaultCount());
            assertSlotStampedAtTheViewTable(instance("lv"));
        });
    }

    // The ROWS view's rows against its own query recomputed over the base.
    private void assertBoundedRowsViewMatchesRecompute() throws Exception {
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(SELECT created_at, account_id, amount, " + BOUNDED_ROWS_WINDOW + " AS s FROM tx) ORDER BY 2, 1",
                "(SELECT created_at, account_id, amount, s FROM lv) ORDER BY 2, 1",
                LOG,
                true
        );
    }

    /**
     * Asserts the framed splice-tie case's view returns {@code expected}: the rows from
     * {@link #SPLICE_LATE_ROW} up when {@code isFromTheLateRow}, or else every row.
     */
    private void assertFramedViewRows(boolean isFromTheLateRow, String expected) throws Exception {
        final String query = isFromTheLateRow
                ? "SELECT * FROM lv WHERE created_at >= '2026-01-02T10:00:00.000000Z'"
                : "SELECT * FROM lv";
        assertQuery(query)
                .noLeakCheck()
                .timestamp("created_at")
                .expectSize(!isFromTheLateRow)
                .returns(expected);
    }

    /**
     * Runs a recovery whose restore meets {@link #COLLAPSED_DUPLICATE_ROWS}'s collapsed duplicate
     * over a base that lost day one - the restart's when {@code isRestart}, else the base schema
     * change's in place - and then, on the same refresh job, a second recovery whose restore is
     * declined behind a live repair marker, over a base that has also lost day two. The first
     * rebuild runs without the guard and follows the base. The second never replays anything, so
     * its rebuild has to compare again and refuse to drop day two: the stand-down belongs to the
     * rebuild behind the restore that failed, not to the job that ran it.
     */
    private void assertGuardStandsDownForTheMismatchedRestoresOwnRebuildOnly(boolean isRestart) throws Exception {
        assertMemoryLeak(() -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(COLLAPSED_DUPLICATE_ROWS);
            dropPartitionAndRefresh("2026-01-01", COLLAPSED_DUPLICATE_OUTPUT);
            if (isRestart) {
                shutdown();
                engine.buildViewGraphs();
            }
            final String restatedRows;
            final LiveViewRebuildRestatementGuard guard;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                if (isRestart) {
                    driveRefreshToQuiescence(job);
                    restatedRows = COLLAPSED_DUPLICATE_RESTATED_OUTPUT;
                } else {
                    execute("ALTER TABLE tx ADD COLUMN note INT");
                    execute("""
                            INSERT INTO tx (created_at, account_id, amount) VALUES
                                ('2026-01-03T10:00:00.000000Z', 'acct-1', 30.0),
                                ('2026-01-03T10:00:00.000000Z', 'acct-1', 32.0)
                            """);
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    restatedRows = COLLAPSED_DUPLICATE_RESTATED_OUTPUT + "2026-01-03T10:00:00.000000Z\tacct-1\t48.0\t2\n";
                }
                Assert.assertEquals(
                        LiveViewRebuildRestatementGuard.ABSTAIN_DEDUP_RESTORE_MISMATCH,
                        job.rebuildRestatementGuardForTest().getAbstention()
                );
                Assert.assertFalse(instance("lv").isCheckpointRecoveryBlocked());
                assertViewRows(restatedRows);

                execute("ALTER TABLE tx DROP PARTITION LIST '2026-01-02'");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertViewRows(restatedRows);
                writeRepairMarker(instance("lv"));
                execute("ALTER TABLE tx ADD COLUMN note2 INT");
                execute("""
                        INSERT INTO tx (created_at, account_id, amount) VALUES
                            ('2026-01-03T11:00:00.000000Z', 'acct-1', 1.0),
                            ('2026-01-03T11:00:00.000000Z', 'acct-1', 2.0)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                guard = job.rebuildRestatementGuardForTest();
            }

            Assert.assertTrue("the guard must refuse the second rebuild", instance("lv").isCheckpointRecoveryBlocked());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_NONE, guard.getAbstention());
            Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_HISTORY_FLOOR, guard.getVerdict());
            events.assertLogged(LiveViewEvent.RUNTIME_RESTORE_DECLINED_REBUILDING, "[view=lv, cause=base table metadata change, reason=prefix preservation repair marker present]");
            events.assertLogged(LiveViewEvent.REBUILD_REFUSED, "[view=lv, cause=base table metadata change, ");
            assertViewRows(restatedRows);
        });
    }

    /**
     * Asserts the view's last recovery fell back from a restore whose replay of the raw base WAL did
     * not reproduce the view's durable output - what a duplicate a deduplicating base collapsed in
     * the replay gap makes it do - and that the whole-view rebuild behind it ran without the
     * restatement guard, so the view follows its base and keeps refreshing.
     *
     * @param restoreFailed   the event the recovery's caller logs the failed restore with
     * @param restoreFailedRE how that event's line reports the failed restore, as a regex
     */
    private void assertGuardStoodDownBehindADedupRestoreMismatch(
            LiveViewRebuildRestatementGuard guard,
            LiveViewEvent restoreFailed,
            String restoreFailedRE
    ) {
        final LiveViewInstance instance = instance("lv");
        Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
        Assert.assertFalse(instance.isInvalid());
        Assert.assertEquals(LiveViewRebuildRestatementGuard.ABSTAIN_DEDUP_RESTORE_MISMATCH, guard.getAbstention());
        Assert.assertEquals(LiveViewRebuildRestatementGuard.VERDICT_NONE, guard.getVerdict());
        events.assertLoggedRE(restoreFailed, restoreFailedRE + ".*" + Pattern.quote(LiveViewRefreshJob.RESTORE_MISMATCH_MESSAGE));
        events.assertLogged(DEDUP_RESTORE_MISMATCH_STAND_DOWN);
        events.assertNotLogged(LiveViewEvent.REBUILD_REFUSED);
    }

    /**
     * Asserts that a turn which failed behind the commit of its lead flush failed as any refresh
     * fault does: counted, charged to the flush-retry budget, paced by the refresh-retry backoff
     * and logged.
     *
     * @param faultedTurns how many turns in a row have ended that way
     * @param cause        a log line that names what failed the last of them
     */
    private void assertLeadFlushFaultedItsTurn(LiveViewInstance instance, int faultedTurns, String cause) {
        Assert.assertEquals("a failure behind the flush's commit must still fault the turn", faultedTurns, instance.getRefreshFaultCount());
        Assert.assertEquals("the faulting turn must be charged to the flush-retry budget", faultedTurns, instance.getFlushRetryCount());
        Assert.assertNotEquals(
                "the faulting turn must arm the refresh-retry backoff",
                Numbers.LONG_NULL,
                instance.getRefreshRetryNotBeforeUs()
        );
        events.assertLogged(cause);
        events.assertLogged(LiveViewEvent.REFRESH_FAILED, "[view=lv, retryCount=" + faultedTurns + ", ");
    }

    /**
     * A lead flush whose apply landed anything but its own block alone takes the published slot
     * out of the read path: it marks the tier for a rebuild and un-stamps the slot. The un-stamp
     * releases the slot's writer sentinel, and that release can fail while it prunes the symbol
     * cache's reverse index. By then the lead is committed to the view's WAL, so the flush must
     * already have stopped counting those rows as un-flushed, and must have marked the tier
     * ahead of the un-stamp. A flush that left by exception with the lead still counted and the
     * tier unmarked would have the next turn publish its row on top of the same lead, and the
     * flush after it commit the lead's rows a second time. With the lead dropped and the tier
     * unmarked, the next turn would still publish onto the slot as it stands: behind a landed
     * backlog, whose rows sit in the table under the slot's rows, a read through that slot drops
     * the backlog's rows and shows the rows under them twice.
     *
     * @param isBacklogLanded whether the flush's apply lands two older blocks with its own,
     *                        instead of landing nothing under a held writer
     */
    private void assertLeadFlushWhoseSlotUnstampFailsIsNotFlushedAgain(boolean isBacklogLanded) throws Exception {
        assertMemoryLeak(() -> {
            createBase("");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken viewToken = instance.getLiveViewToken();
            final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            // One base commit each, every one with an account new to the view.
            final String[] commits = {
                    "('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)",
                    "('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)",
                    "('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)",
                    "('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)"
            };
            // The commit whose row is the lead of the flush that fails.
            final int leadCommit = isBacklogLanded ? 2 : 0;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                if (isBacklogLanded) {
                    // Two flushes under a held writer leave two blocks behind. The first takes the
                    // tier out of the read path; the second finds it so, restages the slot from
                    // the table as it stands, without either block, and puts it back. The lock
                    // reason is the WAL apply's own, which the inline apply takes for a concurrent
                    // holder and returns from without suspending the table.
                    try (TableWriter ignore = engine.getWriterUnsafe(viewToken, TableUtils.WAL_2_TABLE_WRITE_REASON)) {
                        for (int i = 0; i < leadCommit; i++) {
                            execute("INSERT INTO tx VALUES " + commits[i]);
                            drainWalQueue();
                            driveRefreshToQuiescence(job);
                        }
                    }
                    Assert.assertEquals(
                            "the two held flushes must leave two blocks committed but unapplied",
                            2,
                            viewTracker.getSeqTxn() - viewTracker.getWriterTxn()
                    );
                    Assert.assertFalse("the second held flush must have restaged the slot from the table", instance.isTierStale());
                }
                // No flush is due, so the turn publishes its row as a lead.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES " + commits[leadCommit]);
                drainWalQueue();
                drainJob(job);
                Assert.assertEquals("the turn must publish its row as a lead", 1, instance.getLeadRowCount());
                assertNoRefreshFaults("lv");

                // The base is quiet, so the flush's un-stamp is its turn's first release of the
                // slot's writer sentinel.
                final long durableSeqTxn = instance.getLastProcessedSeqTxn();
                tier.setFailNextSymbolHorizonStamp(new RuntimeException("injected reverse-index prune failure"));
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                if (isBacklogLanded) {
                    drainJob(job);
                    Assert.assertEquals(
                            "the flush's own apply must have landed the two blocks with its own",
                            viewTracker.getSeqTxn(),
                            viewTracker.getWriterTxn()
                    );
                } else {
                    try (TableWriter ignore = engine.getWriterUnsafe(viewToken, TableUtils.WAL_2_TABLE_WRITE_REASON)) {
                        drainJob(job);
                    }
                    Assert.assertEquals(
                            "the held writer must leave the flush's block committed but unapplied",
                            1,
                            viewTracker.getSeqTxn() - viewTracker.getWriterTxn()
                    );
                }
                Assert.assertEquals("the flush must have committed the lead's one base commit", durableSeqTxn + 1, instance.getLastProcessedSeqTxn());
                Assert.assertEquals("the failed un-stamp must fault the flush's turn", 1, instance.getRefreshFaultCount());
                events.assertLogged(LiveViewEvent.REFRESH_FAILED, "[view=lv, retryCount=1, ");
                events.assertLogged("injected reverse-index prune failure");
                Assert.assertEquals("the flush must have stopped counting the committed lead as un-flushed", 0, instance.getLeadRowCount());
                Assert.assertTrue("the flush must have marked the tier for a rebuild ahead of the un-stamp", instance.isTierStale());

                // The writer is free. Whatever the failed flush left pending lands with the next
                // commit's row.
                for (int i = leadCommit + 1; i < commits.length; i++) {
                    execute("INSERT INTO tx VALUES " + commits[i]);
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                }
                Assert.assertEquals(
                        "every block must have landed",
                        viewTracker.getSeqTxn(),
                        viewTracker.getWriterTxn()
                );
            }

            assertViewRows("""
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1
                    """);
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    acct-6\t1
                    """);
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            assertAccountRowsMatchTheBase("acct-4", "2026-01-02T09:30:00.000000Z\tacct-4\n");
            assertAccountRowsMatchTheBase("acct-5", "2026-01-02T09:40:00.000000Z\tacct-5\n");
            assertAccountRowsMatchTheBase("acct-6", "2026-01-02T09:50:00.000000Z\tacct-6\n");
            Assert.assertEquals("no later turn faults", 1, instance.getRefreshFaultCount());
            assertSlotStampedAtTheViewTable(instance);
        });
    }

    /**
     * A late row hands its turn off to the out-of-order repair before the drain has fed a row,
     * and the hand-off zeroes the view's lead count ahead of the repair's first step, which pins
     * an applied reader of the base. With every pooled reader of the base in use that step
     * throws, and nothing has recorded a window-state debt by then: no recovery runs and nothing
     * rebuilds the tier, so the published slot keeps the un-flushed lead, whose new account sits
     * at the first id past the committed ones. The retry's drain therefore starts with a zero
     * lead count over a slot that still holds a lead. A symbol-id rewind there takes that id
     * back, and every read the fence still serves from the slot then resolves the lead's account
     * to NULL, on a full scan, a grouped count and an equality filter alike, until a repair
     * completes and rebuilds the tier.
     * <p>
     * The lead also holds a row that names no account. That row has to read as NULL all along,
     * and to be the only one that does.
     *
     * @param isRetryParked whether the base's readers come back after the first failed hand-off
     *                      and the retry's repair parks on its turn budget, so the reads run
     *                      while that repair is in progress, instead of the retry's hand-off
     *                      failing as well, so they run between two failed turns
     */
    private void assertLeadKeepsItsNewAccountLabelBehindALateRowHandOffThatFindsNoBaseReader(boolean isRetryParked) throws Exception {
        createBase("");
        if (isRetryParked) {
            // The columns createView() gives the view, over an hour-wide frame in place of the
            // daily anchor. A repair over a bounded frame localizes, so it runs under the turn
            // budget and can park; an anchored one resumes from its root within one turn. No
            // account has two rows more than an hour apart on one day, so both views hold the
            // same rows.
            execute("""
                    CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS
                    SELECT created_at, account_id, sum(amount) OVER w AS cumulative_sum,
                        count(account_id) OVER w AS cumulative_count
                    FROM tx
                    WINDOW w AS (PARTITION BY account_id ORDER BY created_at RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW)
                    """);
        } else {
            createView();
        }
        insertAndRefresh(FOUR_ROWS);
        final LiveViewInstance instance = instance("lv");
        final LiveViewInMemoryTier tier = instance.getInMemoryTier();
        final int failedHandOffs = isRetryParked ? 1 : 2;
        final ObjList<TableReader> baseReaders = new ObjList<>();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            // Two rows drain on a turn of their own into the un-flushed lead: acct-3's, at the
            // first id past the two committed accounts, and one that names no account, which
            // has to read as NULL throughout and be the only row that does. The clock stays on
            // the last flush, so nothing flushes.
            setCurrentMicros(instance.getLastFlushTimeUs());
            execute("""
                    INSERT INTO tx VALUES
                        ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0),
                        ('2026-01-02T09:25:00.000000Z', NULL, 2.0)
                    """);
            drainWalQueue();
            drainJob(job);
            Assert.assertEquals(2, instance.getLeadRowCount());
            assertViewServesTheLeadUnderItsAccounts();

            // The late row is the next turn's first commit, and the base applies it before that
            // turn runs, so the hand-off gets as far as pinning a reader of the applied base.
            execute(CORRECTION_COMMIT);
            drainWalQueue();
            try {
                borrowEveryBaseReader(baseReaders);
                for (int handOff = 1; handOff <= failedHandOffs; handOff++) {
                    if (handOff > 1) {
                        // The retry runs at the deadline the failed turn armed.
                        Assert.assertNotEquals("the failed hand-off must arm a retry", Numbers.LONG_NULL, nextRefreshRetryMicros());
                        advanceClockToNextRefreshPass();
                    }
                    drainJob(job);
                    Assert.assertEquals("the hand-off must fault its turn", handOff, instance.getRefreshFaultCount());
                    Assert.assertFalse("the hand-off must fail before anything records a window-state debt", instance.isWindowStateDirty());
                    Assert.assertFalse("nothing may mark the tier for a rebuild", instance.isTierStale());
                    Assert.assertEquals(
                            "the published slot must still hold the lead",
                            2,
                            tier.getSlot(tier.getPublishedIdx()).leadRowCount()
                    );
                    events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED, "\\[view=lv, retryCount=" + handOff
                            + ", error=.*table busy \\[reason=pool size exceeded]");
                    events.assertNotLogged(LiveViewEvent.O3_REPLAY);
                    assertViewServesTheLeadUnderItsAccounts();
                }
            } finally {
                Misc.freeObjList(baseReaders);
            }

            if (isRetryParked) {
                // The retry finds a reader, and its repair replays one row and parks.
                Assert.assertNotEquals("the failed hand-off must arm a retry", Numbers.LONG_NULL, nextRefreshRetryMicros());
                advanceClockToNextRefreshPass();
                job.run();
                Assert.assertNotNull("the retry's repair must park on its turn budget", instance.getSuspendedRepair());
                assertViewServesTheLeadUnderItsAccounts();
            }
            // The slot holds the lead through all of it, so nothing may take its ids back.
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);

            driveRefreshToQuiescence(job);

            // One more account after the repair: the next id past the committed ones goes to it.
            execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
            drainWalQueue();
            driveRefreshToQuiescence(job);
        }

        Assert.assertNull(instance.getSuspendedRepair());
        Assert.assertFalse(instance.isInvalid());
        Assert.assertEquals("only the hand-offs that found no base reader fault", failedHandOffs, instance.getRefreshFaultCount());
        assertSlotStampedAtTheViewTable(instance);
        assertViewRows("""
                created_at\taccount_id\tcumulative_sum\tcumulative_count
                2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                2026-01-02T09:05:00.000000Z\tacct-1\t68.0\t2
                2026-01-02T09:10:00.000000Z\tacct-1\t76.0\t3
                2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                2026-01-02T09:25:00.000000Z\t\t2.0\t0
                2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                """);
        assertAccountCountsMatchTheBase("""
                \t1
                acct-1\t4
                acct-2\t1
                acct-3\t1
                acct-4\t1
                """);
        assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
        assertAccountRowsMatchTheBase("acct-4", "2026-01-02T09:30:00.000000Z\tacct-4\n");
        events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
    }

    /**
     * Asserts that the view keeps its un-flushed lead of {@code leadRowCount} rows from readers:
     * the published slot holds the lead unstamped, which no disk snapshot matches, so a read
     * runs disk-only and resolves its accounts through the table's own symbol table. The slot's
     * account horizon stops at the {@code committedCount} accounts the table has committed, so a
     * reader pinning the slot holds no symbol-id rewind up.
     */
    private void assertLeadKeptFromReaders(LiveViewInstance instance, long leadRowCount, int committedCount) throws Exception {
        Assert.assertFalse("the tier must not be stale", instance.isTierStale());
        Assert.assertEquals("the view must count the lead", leadRowCount, instance.getLeadRowCount());
        final LiveViewInMemoryTier tier = instance.getInMemoryTier();
        final LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
        Assert.assertEquals("the published slot must hold the lead", leadRowCount, slot.leadRowCount());
        Assert.assertEquals("the published slot must be unstamped", Numbers.LONG_NULL, slot.lvSeqTxn());
        try (TableReader reader = getReader("lv")) {
            Assert.assertEquals(
                    "the published slot's account horizon must stop at the committed accounts",
                    committedCount,
                    slot.newSymbolMaxId(reader.getMetadata().getColumnIndex("account_id"))
            );
        }
        try (
                RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            Assert.assertFalse(
                    "a read must not resolve accounts through the tier",
                    cursor.getSymbolTable(1) instanceof LiveViewSymbolTable
            );
        }
    }

    /**
     * A lead flush whose inline apply lands an older backlog with its own block must take the
     * published slot out of the read path: the slot was staged from the table as it stood before
     * the backlog, so the backlog's rows sit in the table under the slot's rows and the slot lacks
     * them. That holds whether or not the flush then persists its consumed watermark. A flush
     * that left the slot as it was would have the next lead publish stamp it as the table's tail,
     * and the flush after that re-stamp it as a subset of the table: a read through it drops the
     * backlog's rows and shows the rows under them twice, at an unchanged row count, for as long
     * as the slot keeps the rows on either side of the gap.
     *
     * @param isStateFileUnwritable whether both of the flush's writes of the view's state file
     *                              fail, which fails the flush behind its commit and its apply,
     *                              instead of the first alone, which lets the flush finish
     */
    private void assertNoGapBehindALeadFlushThatLandedABacklogAndPersistedNoWatermark(boolean isStateFileUnwritable) throws Exception {
        final AtomicInteger opensToFail = new AtomicInteger();
        assertMemoryLeak(newViewStateOpenFault(opensToFail), () -> {
            createBase("");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken viewToken = instance.getLiveViewToken();
            final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            final String sevenRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    """;
            final String fiveAccounts = """
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    """;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Two flushes under a held writer leave two blocks behind. The first takes the
                // tier out of the read path; the second finds it so, restages the slot from the
                // table as it stands, four rows, and puts it back. The lock reason is the WAL
                // apply's own, which the inline apply takes for a concurrent holder.
                try (TableWriter ignore = engine.getWriterUnsafe(viewToken, TableUtils.WAL_2_TABLE_WRITE_REASON)) {
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                }
                Assert.assertEquals(
                        "the two held flushes must leave two blocks committed but unapplied",
                        2,
                        viewTracker.getSeqTxn() - viewTracker.getWriterTxn()
                );
                Assert.assertFalse("the second held flush must have restaged the slot from the table", instance.isTierStale());
                assertNoRefreshFaults("lv");

                // The writer is free, and a base commit is queued before the job runs again, so
                // the turn's own flush lands the two blocks with its own.
                advanceClockToNextRefreshPass();
                execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                drainWalQueue();
                opensToFail.set(isStateFileUnwritable ? 2 : 1);
                Assert.assertTrue("the queued base commit must give the job work", job.run());
                Assert.assertEquals("the flush's writes of the view's state file must have been failed", 0, opensToFail.get());
                events.assertLogged(LiveViewEvent.CONSUMED_SEQTXN_ADVANCE_AFTER_FLUSH_FAILED, "[view=lv, ");
                Assert.assertEquals(
                        "the flush's own apply must have landed the two blocks with its own",
                        viewTracker.getSeqTxn(),
                        viewTracker.getWriterTxn()
                );
                Assert.assertEquals(
                        "only a flush that cannot write its state at all faults its turn",
                        isStateFileUnwritable ? 1 : 0,
                        instance.getRefreshFaultCount()
                );
                Assert.assertEquals(0, instance.getLeadRowCount());
                // The table holds every row.
                assertViewRows(sevenRows);
                assertAccountCountsMatchTheBase(fiveAccounts);

                execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(sevenRows + "2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1\n");
            assertAccountCountsMatchTheBase(fiveAccounts + "acct-6\t1\n");
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            assertAccountRowsMatchTheBase("acct-4", "2026-01-02T09:30:00.000000Z\tacct-4\n");
            assertAccountRowsMatchTheBase("acct-6", "2026-01-02T09:50:00.000000Z\tacct-6\n");
            Assert.assertEquals(
                    "no later turn faults",
                    isStateFileUnwritable ? 1 : 0,
                    instance.getRefreshFaultCount()
            );
        });
    }

    /**
     * A forward append over a deduplicating base lands its block and then cannot persist the
     * consumed watermark, so the turn skips its head seal. The rows are in the view's table all the
     * same, and the next seal must find the view's lifetime row counter level with it: a counter
     * that the skipped seal left short made the next seal retire the timeline, and a restart then
     * rebuilt the view from the applied base, which the restatement guard refuses over a base that
     * lost rows the view keeps.
     *
     * @param isDedupedCommit whether the turn's commit collapses two rows under one key, which
     *                        sends it through the dedup forward append, rather than one the
     *                        incremental apply drains from the raw WAL
     * @param isBaseLossy     whether the base dropped a day the view keeps before the fault
     */
    private void assertForwardAppendThatCannotPersistItsWatermarkKeepsItsTimeline(
            boolean isDedupedCommit,
            boolean isBaseLossy
    ) throws Exception {
        // Every turn that lands rows seals, so the turn after the fault reaches the row check.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final String fourRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    """;
            if (isBaseLossy) {
                // Freeze-and-continue: the view keeps day one's rows.
                dropPartitionAndRefresh("2026-01-01", fourRows);
            }
            final String sixRows = fourRows + """
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    """;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute(isDedupedCommit
                        ? "INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 30.0), ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)"
                        : "INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                fault.armViewStateOpen();
                driveRefreshToQuiescence(job);
                Assert.assertTrue("the turn's first write of the view's state file must have been failed", fault.hasViewStateOpenFired());
                events.assertLogged(isDedupedCommit
                        ? "could not advance live view consumed seqTxn after dedup forward append [view=lv, "
                        : "could not advance live view consumed seqTxn after apply [view=lv, ");
                assertNoRefreshFaults("lv");

                execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            assertNoRefreshFaults("lv");
            assertViewRows(sixRows);
            assertTimelineSurvivesARestart(sixRows);
            if (!isBaseLossy) {
                assertViewRowsMatchRecompute(sixRows);
            }
        });
    }

    /**
     * A reader that pins the tier across a mid-drain restore keeps the restore, and the drain
     * behind it, from taking back the ids the discarded turns interned. That drain interns its
     * accounts above them and the flush commits them below, so the lead's ids are out of step
     * with the view's table. The flush has to take the published slot out of the read path and
     * mark the tier, so that a rebuild replaces the slot before anything stamps it again. And
     * nothing may take the stranded ids back ahead of that rebuild, since the slot's rows still
     * sit at them.
     * <p>
     * Such a drain now sends its rows straight to disk instead of publishing them as a lead, so
     * the job here simulates the lead it used to publish
     * ({@link LiveViewTestRefreshHooks#setSimulateStrandedIdLead}): the flush's in-step check
     * and the rewind gate it marks the tier for stay as the backstop for a lead whose ids the
     * view's pooled WAL writer put out of step.
     * <p>
     * The view flushes every 200ms, twice the refresh-retry backoff, so the restored turn's
     * retry drains at its deadline with no flush due, and the flush gets a turn of its own.
     * That is still inside the step the drive helpers move the clock by, so each of their passes
     * crosses a flush deadline as before.
     * <p>
     * When the flush does not fault its turn, a drain comes next that starts over the marked
     * slot and fails before its first row. It rebuilds nothing, so it is the one drain that
     * could take the ids back while the slot still holds its rows. No read tells whether it
     * did: the slot carries no stamp, so no read's fence passes. The case therefore asserts the
     * ids the cache still holds behind that drain, and that nothing logged a rewind.
     *
     * @param isIdCheckFailed whether the reader the flush opens to check its ids against the
     *                        view's table cannot reload, which leaves the flush nothing to
     *                        compare and has to read as out of step
     * @param isUnstampFailed whether the flush's un-stamp of the slot throws while it releases
     *                        the slot's writer sentinel, which fails the flush's turn behind
     *                        its commit and its apply
     */
    private void assertOutOfStepLeadFlushKeepsAccountsOnTheirIds(boolean isIdCheckFailed, boolean isUnstampFailed) throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            // The columns createView() gives the view, on the longer flush interval.
            execute("""
                    CREATE LIVE VIEW lv FLUSH EVERY 200ms START FROM BEGINNING AS
                    SELECT created_at, account_id, sum(amount) OVER w AS cumulative_sum,
                        count(account_id) OVER w AS cumulative_count
                    FROM tx
                    WINDOW w AS (PARTITION BY account_id ORDER BY created_at ANCHOR DAILY '00:00')
                    """);
            fault.of(engine.verifyTableName("tx").getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            final long durableSeqTxn = instance.getLastProcessedSeqTxn();
            final String injectedUnstampFailure = "injected reverse-index prune failure";
            final String sixAccountRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1
                    """;
            final String sixAccounts = """
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    acct-6\t1
                    """;
            final String acctSevenRow = "2026-01-02T10:00:00.000000Z\tacct-7\t256.0\t1\n";
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The retry below publishes its rows as a lead over the stranded ids, which a
                // lead drain whose rewind a pin refuses no longer does: this is the backstop's
                // case, as in testALeadFlushThatCannotPersistItsWatermarkKeepsOutOfStepSymbolIdsOutOfTheTier.
                hooks(job).setSimulateStrandedIdLead(true);
                // acct-3 drains on a turn of its own into the un-flushed lead, at the first id
                // past the two committed accounts. The clock stays on the last flush, so nothing
                // flushes.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                drainWalQueue();
                drainJob(job);
                Assert.assertEquals(1, instance.getLeadRowCount());

                // A reader pins the slot that holds that lead, and keeps it through the flush.
                // Every publish from here on goes to the other slot, which nothing pins.
                final int pin = tier.acquireRead();
                try {
                    // As insertThreeAndFailMidDrain: acct-4 drains on a turn of its own, the
                    // next two coalesce behind it, and the fault fails the read of the last one
                    // after acct-5 fed. The restore discards three interned accounts, and the
                    // pin keeps its tier rebuild from taking their ids back.
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                    drainWalQueue();
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)");
                    drainWalQueue();
                    fault.arm(2);
                    drainJob(job);
                    Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());

                    // The retry runs at the deadline the failed turn armed, short of the next
                    // flush. The pin holds its drain's rewind back as well, so it derives the
                    // four accounts again above the three stranded ids.
                    Assert.assertNotEquals("the failed turn must arm a retry", Numbers.LONG_NULL, nextRefreshRetryMicros());
                    advanceClockToNextRefreshPass();
                    drainJob(job);
                    Assert.assertEquals("the retry must derive the four accounts again as a lead", 4, instance.getLeadRowCount());
                    Assert.assertEquals("no flush is due at the retry's deadline", durableSeqTxn, instance.getLastProcessedSeqTxn());
                    events.assertLoggedRE(LiveViewEvent.RUNTIME_RESTORED, RESTORED + " \\[view=lv, cause=mid-drain refresh failure, ");
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    assertAccountIdsStandAt(instance, 2, 9);

                    // The flush, on a turn of its own. The base is quiet, so the turn opens no
                    // reader of the view's table ahead of the flush, and its un-stamp is the
                    // turn's first release of a writer sentinel.
                    if (isIdCheckFailed) {
                        fault.armViewSymbolKeyOpen(instance.getLiveViewToken().getDirName());
                    }
                    if (isUnstampFailed) {
                        tier.setFailNextSymbolHorizonStamp(new RuntimeException(injectedUnstampFailure));
                    }
                    setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                    drainJob(job);
                    if (isIdCheckFailed) {
                        Assert.assertTrue(
                                "the reload of the reader behind the flush's apply must have been failed",
                                fault.hasViewSymbolKeyOpenFired()
                        );
                        events.assertLoggedRE(LiveViewEvent.SYMBOL_ID_CHECK_FAILED, "\\[view=lv, error=[^\\n]*account_id\\.k");
                    }
                    if (isUnstampFailed) {
                        Assert.assertEquals("the failed un-stamp must fault the flush's turn", 2, instance.getRefreshFaultCount());
                        events.assertLogged(LiveViewEvent.REFRESH_FAILED, "[view=lv, retryCount=1, ");
                        events.assertLogged(injectedUnstampFailure);
                    } else {
                        Assert.assertEquals("the flush must fault no turn of its own", 1, instance.getRefreshFaultCount());
                    }
                    Assert.assertEquals("the flush must have landed the four commits", durableSeqTxn + 4, instance.getLastProcessedSeqTxn());
                    Assert.assertEquals("the flush must have stopped counting the committed lead as un-flushed", 0, instance.getLeadRowCount());
                    // The view's table committed the four accounts right behind the first two,
                    // below the ids the slot's rows carry.
                    assertAccountIdsStandAt(instance, 6, 9);

                    // Reads behind that flush name every row's own account. Through a slot the
                    // flush had stamped as a subset of the table, acct-3's row would read as
                    // acct-6, the account the table committed at the id that row carries.
                    assertViewRows(sixAccountRows);
                    assertAccountCountsMatchTheBase(sixAccounts);
                    assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
                    assertAccountRowsMatchTheBase("acct-6", "2026-01-02T09:50:00.000000Z\tacct-6\n");
                    events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK, SYMBOL_IDS_OUT_OF_STEP);
                    Assert.assertEquals(
                            "the out-of-step flush must un-stamp the published slot",
                            Numbers.LONG_NULL,
                            tier.getSlot(tier.getPublishedIdx()).lvSeqTxn()
                    );
                    // A flush whose un-stamp failed leaves its marking to the reads behind
                    // acct-7 below: they are what a flush that marked nothing would get wrong.
                    if (!isUnstampFailed) {
                        Assert.assertTrue("the out-of-step flush must mark the tier stale", instance.isTierStale());
                    }
                } finally {
                    tier.releaseRead(pin);
                }

                execute("INSERT INTO tx VALUES ('2026-01-02T10:00:00.000000Z', 'acct-7', 256.0)");
                drainWalQueue();
                if (!isUnstampFailed) {
                    // With the pin gone, the drain of acct-7 starts over the marked slot and
                    // fails on its first segment read, before it feeds a row: no recovery runs
                    // and nothing rebuilds the slot, so its rows' ids have to stay bound.
                    fault.arm(0);
                    advanceClockToNextRefreshPass();
                    drainJob(job);
                    Assert.assertTrue("the drain's first segment read must have been failed", fault.hasFired());
                    Assert.assertEquals("the drain that fed no row must fault its turn", 2, instance.getRefreshFaultCount());
                    Assert.assertFalse("a drain that fed no row owes no recovery", instance.isWindowStateDirty());
                    Assert.assertTrue("nothing has rebuilt the slot yet", instance.isTierStale());
                    assertAccountIdsStandAt(instance, 6, 9);
                    events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
                    assertViewRows(sixAccountRows);
                    assertViewAccountCounts(sixAccounts);
                }
                // acct-7 drains with the pin gone. A tier the flush had not marked would take it
                // as a lead on top of the four flushed rows and stamp the slot at the table's
                // seqTxn, and reads would then resolve those rows' ids through the table's
                // symbols, which give them to other accounts. A flush whose un-stamp failed
                // shows only here whether it marked the tier first: its slot carries no stamp
                // either way, so the reads above could not tell. The marked tier routes acct-7
                // straight to disk instead and rebuilds the slot behind it, and the rebuild
                // takes the stranded ids back.
                driveRefreshToQuiescence(job);
                assertViewRows(sixAccountRows + acctSevenRow);
                assertAccountCountsMatchTheBase(sixAccounts + "acct-7\t1\n");
                assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
                assertAccountRowsMatchTheBase("acct-6", "2026-01-02T09:50:00.000000Z\tacct-6\n");
                events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
                Assert.assertFalse("the rebuild must clear the stale marking", instance.isTierStale());
                assertAccountIdsStandAt(instance, 7, 7);

                // From here on the drain interns at the committed ids again, so a lead flush
                // finds them in step and re-stamps the slot as a subset of disk.
                execute("INSERT INTO tx VALUES ('2026-01-02T10:10:00.000000Z', 'acct-8', 512.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_REWOUND, SYMBOL_IDS_REWOUND);
            events.assertOnlyOnce(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK, SYMBOL_IDS_OUT_OF_STEP);
            Assert.assertEquals("no later turn faults", 2, instance.getRefreshFaultCount());
            assertAccountIdsStandAt(instance, 8, 8);
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(sixAccountRows + acctSevenRow + "2026-01-02T10:10:00.000000Z\tacct-8\t512.0\t1\n");
            assertAccountCountsMatchTheBase(sixAccounts + "acct-7\t1\nacct-8\t1\n");
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            // The flushes that skipped their seal, or failed ahead of it, counted their rows at the
            // commit, so no later seal finds the counter short of the table.
            assertTimelineSurvivesARestart(sixAccountRows + acctSevenRow + "2026-01-02T10:10:00.000000Z\tacct-8\t512.0\t1\n");
        });
    }

    /**
     * A lead flush commits the lead to the view's WAL and then depends on two steps that can each
     * fail without failing the flush: the inline apply that lands the block in the view's table,
     * and the write of the consumed watermark. With both failing in one flush - the apply does
     * nothing under a held writer, and the first write of the view's state file fails - the
     * flushed rows sit in the published slot and in the WAL, and the table lacks them. The flush
     * has to take that slot out of the read path all the same. A base commit that arrives before
     * anything lands the block would otherwise publish its rows as a lead on top of the flushed
     * ones and stamp the slot as the table's tail, and a read through it would cut the flushed
     * rows off the end of the table: over a tier that holds the whole table the cut has nothing
     * left to cut from and the read fails, and under a table larger than the tier it drops
     * applied rows and shows the unapplied ones in their place.
     * <p>
     * The writer stays held across two more base commits. The first finds the tier out of the
     * read path, so its turn flushes its row to the view's WAL behind the pending block and
     * restages the slot from the table as it stands, and a read then returns the applied table.
     * The second publishes a lead onto that slot. Each brings an account new to the table, whose
     * id sits above the ids the pending blocks own. Once the writer is free the lead's flush
     * lands every block with its own.
     *
     * @param isTableLargerThanTier whether every publish compacts the tier down to its 100ms IN
     *                              MEMORY window, which leaves it the lead alone against the
     *                              table's four rows
     */
    private void assertReadsTrailALeadFlushThatLandedNothingAndPersistedNoWatermark(boolean isTableLargerThanTier) throws Exception {
        if (isTableLargerThanTier) {
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);
        }
        final AtomicInteger opensToFail = new AtomicInteger();
        assertMemoryLeak(newViewStateOpenFault(opensToFail), () -> {
            createBase("");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken viewToken = instance.getLiveViewToken();
            final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            final String eightRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    2026-01-02T09:40:00.000000Z\tacct-5\t64.0\t1
                    2026-01-02T09:50:00.000000Z\tacct-6\t128.0\t1
                    """;
            final String sixAccounts = """
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    acct-5\t1
                    acct-6\t1
                    """;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // No flush is due, so the turn publishes its two rows as a lead. Both bring an
                // account new to the view's table.
                setCurrentMicros(instance.getLastFlushTimeUs());
                execute("""
                        INSERT INTO tx VALUES
                            ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0),
                            ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)
                        """);
                drainWalQueue();
                drainJob(job);
                Assert.assertEquals("the turn must publish its rows as a lead", 2, instance.getLeadRowCount());
                // A lead published on top of the two flushed rows would count every row the slot
                // holds now as the table's tail, and the table holds four.
                final long tierRows = tier.getSlot(tier.getPublishedIdx()).rowCount();
                if (isTableLargerThanTier) {
                    Assert.assertTrue("the tier with the lead must fit under the table [tierRows=" + tierRows + ']', tierRows <= 4);
                } else {
                    Assert.assertTrue("the tier with the lead must outgrow the table [tierRows=" + tierRows + ']', tierRows > 4);
                }

                // The lock reason is the WAL apply's own, which the inline apply takes for a
                // concurrent holder and returns from without suspending the table.
                try (TableWriter ignore = engine.getWriterUnsafe(viewToken, TableUtils.WAL_2_TABLE_WRITE_REASON)) {
                    // The flush opens the view's state file twice: to persist the consumed
                    // watermark, which the fault fails, and to persist the rest of its state
                    // instead, which goes through.
                    final long durableSeqTxn = instance.getLastProcessedSeqTxn();
                    final long consumedSeqTxn = instance.getStateReader().getLvConsumedSeqTxn();
                    opensToFail.set(1);
                    setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                    drainJob(job);
                    Assert.assertEquals("the flush's first write of the view's state file must have been failed", 0, opensToFail.get());
                    events.assertLogged(LiveViewEvent.CONSUMED_SEQTXN_ADVANCE_AFTER_FLUSH_FAILED, "[view=lv, ");
                    Assert.assertEquals("the flush must have committed the lead's one base commit", durableSeqTxn + 1, instance.getLastProcessedSeqTxn());
                    Assert.assertEquals(
                            "the flush must have left the consumed watermark where the failed write found it",
                            consumedSeqTxn,
                            instance.getStateReader().getLvConsumedSeqTxn()
                    );
                    Assert.assertEquals(
                            "the held writer must leave the flush's block committed but unapplied",
                            1,
                            viewTracker.getSeqTxn() - viewTracker.getWriterTxn()
                    );
                    assertNoRefreshFaults("lv");
                    Assert.assertEquals(0, instance.getLeadRowCount());

                    // A base commit arrives before anything lands the block, and no flush is due.
                    setCurrentMicros(instance.getLastFlushTimeUs());
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-5', 64.0)");
                    drainWalQueue();
                    drainJob(job);
                    assertViewTrailsAtTheFourAppliedRows();
                    Assert.assertEquals(
                            "the turn must have flushed its row behind the pending block",
                            2,
                            viewTracker.getSeqTxn() - viewTracker.getWriterTxn()
                    );

                    // Another one, onto the slot that turn restaged from the four applied rows.
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-6', 128.0)");
                    drainWalQueue();
                    drainJob(job);
                    Assert.assertEquals("the turn must publish its row as a lead", 1, instance.getLeadRowCount());
                }
                Assert.assertFalse(
                        "a busy writer must not suspend the view's table",
                        engine.getTableSequencerAPI().isSuspended(viewToken)
                );

                // The writer is free: the lead's flush lands the two pending blocks with its own.
                driveRefreshToQuiescence(job);
                Assert.assertEquals(
                        "every block must have landed",
                        viewTracker.getSeqTxn(),
                        viewTracker.getWriterTxn()
                );
                assertNoRefreshFaults("lv");
                assertViewRows(eightRows);
                assertAccountCountsMatchTheBase(sixAccounts);
                assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
                assertAccountRowsMatchTheBase("acct-4", "2026-01-02T09:30:00.000000Z\tacct-4\n");
                assertAccountRowsMatchTheBase("acct-5", "2026-01-02T09:40:00.000000Z\tacct-5\n");
                assertAccountRowsMatchTheBase("acct-6", "2026-01-02T09:50:00.000000Z\tacct-6\n");

                // That flush landed a backlog, so the turn after it rebuilds the tier from the
                // table, and the one after that publishes a lead onto the rebuilt slot and
                // flushes it.
                execute("INSERT INTO tx VALUES ('2026-01-02T10:00:00.000000Z', 'acct-7', 256.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                execute("INSERT INTO tx VALUES ('2026-01-02T10:10:00.000000Z', 'acct-8', 512.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            assertNoRefreshFaults("lv");
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(eightRows
                    + "2026-01-02T10:00:00.000000Z\tacct-7\t256.0\t1\n"
                    + "2026-01-02T10:10:00.000000Z\tacct-8\t512.0\t1\n");
            assertAccountCountsMatchTheBase(sixAccounts + "acct-7\t1\nacct-8\t1\n");
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            assertAccountRowsMatchTheBase("acct-6", "2026-01-02T09:50:00.000000Z\tacct-6\n");
            assertAccountRowsMatchTheBase("acct-8", "2026-01-02T10:10:00.000000Z\tacct-8\n");
            // No turn discarded a pass, so every id above the table's symbol count belonged to a
            // block on its way to the table, and the last flush found its ids in step.
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_SERVING_FROM_DISK);
        });
    }

    /**
     * A view over a deduplicating base commits each turn's rows to its own WAL, applies them
     * inline and publishes them into the tier as rows the table already holds. While something
     * else holds the view's table writer the apply does nothing, so the block stays in the WAL
     * and the table lacks its rows. The publish must then keep them out of the tier: a slot that
     * held them under the table's own seqTxn would pass the read fence, and the read would cut
     * that many rows off the end of the table to make room for them. Over a tier that holds the
     * whole table the cut has nothing left to cut from, and the read fails. Under a table larger
     * than the tier it drops applied rows and shows the unapplied ones in their place, at an
     * unchanged row count.
     * <p>
     * Until the block lands a read returns the applied table. The base stays quiet here, so the
     * fallback scan's retry of the pending apply lands the block and rebuilds the tier from the
     * table, and the turn after that publishes onto it again.
     *
     * @param isTableLargerThanTier whether every publish compacts the tier down to its 100ms IN
     *                              MEMORY window, which leaves it one row against the table's four
     * @param isAppliedBaseDrain    whether the held turn's commit collapses a duplicate on the
     *                              base's dedup keys, which routes its drain through the applied
     *                              base instead of the raw base WAL
     */
    private void assertReadsTrailAnUnappliedViewBlock(boolean isTableLargerThanTier, boolean isAppliedBaseDrain) throws Exception {
        if (isTableLargerThanTier) {
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);
        }
        assertMemoryLeak(() -> {
            createBase("DEDUP UPSERT KEYS(created_at, account_id)");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken viewToken = instance.getLiveViewToken();
            final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            final long rawWalCleanCycles = instance.getDedupRawWalCleanCycles();
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            final long tierRows = tier.getSlot(tier.getPublishedIdx()).rowCount();
            // The held turn brings two rows, and the table holds four.
            if (isTableLargerThanTier) {
                Assert.assertTrue("the tier with the held turn's rows must fit under the table [tierRows=" + tierRows + ']', tierRows + 2 <= 4);
            } else {
                Assert.assertTrue("the tier with the held turn's rows must outgrow the table [tierRows=" + tierRows + ']', tierRows + 2 > 4);
            }
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The lock reason is the WAL apply's own, which the inline apply takes for a
                // concurrent holder and returns from without suspending the table.
                try (TableWriter ignore = engine.getWriterUnsafe(viewToken, TableUtils.WAL_2_TABLE_WRITE_REASON)) {
                    if (isAppliedBaseDrain) {
                        execute("""
                                INSERT INTO tx VALUES
                                    ('2026-01-02T09:20:00.000000Z', 'acct-3', 1.0),
                                    ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0),
                                    ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)
                                """);
                    } else {
                        execute("""
                                INSERT INTO tx VALUES
                                    ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0),
                                    ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)
                                """);
                    }
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(
                            "the held writer must leave the turn's block committed but unapplied",
                            1,
                            viewTracker.getSeqTxn() - viewTracker.getWriterTxn()
                    );
                    assertViewTrailsAtTheFourAppliedRows();
                    assertTierStandsDownForAnUnappliedBlock(instance);
                }
                Assert.assertFalse(
                        "a busy writer must not suspend the view's table",
                        engine.getTableSequencerAPI().isSuspended(viewToken)
                );

                // No base commit follows, so only the retry of the pending apply can land the block.
                driveRefreshToQuiescence(job);
                Assert.assertEquals(
                        "the retry must have landed the block",
                        viewTracker.getSeqTxn(),
                        viewTracker.getWriterTxn()
                );
            }

            assertNoRefreshFaults("lv");
            Assert.assertEquals(
                    isAppliedBaseDrain ? "the held turn must have drained the applied base" : "the held turn must have drained the raw base WAL",
                    isAppliedBaseDrain ? rawWalCleanCycles : rawWalCleanCycles + 1,
                    instance.getDedupRawWalCleanCycles()
            );
            assertSlotStampedAtTheViewTable(instance);
            final String sixRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    """;
            assertViewRows(sixRows);
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t1
                    """);
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            assertAccountRowsMatchTheBase("acct-4", "2026-01-02T09:30:00.000000Z\tacct-4\n");

            // The turn after the rebuild publishes onto the slot again.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-4', 64.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            assertNoRefreshFaults("lv");
            assertSlotStampedAtTheViewTable(instance);
            assertViewRows(sixRows + "2026-01-02T09:40:00.000000Z\tacct-4\t96.0\t2\n");
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t2
                    """);
            assertAccountRowsMatchTheBase("acct-4", """
                    2026-01-02T09:30:00.000000Z\tacct-4
                    2026-01-02T09:40:00.000000Z\tacct-4
                    """);
            // The held turn took the tier out of the read path, the retry rebuilt it, and the
            // turn after that found the slot stamped where its apply started from.
            events.assertOnlyOnce(LiveViewEvent.OWN_WAL_PENDING_SERVING_FROM_DISK, VIEW_BLOCK_PENDING);
            events.assertNotLogged(LiveViewEvent.IN_MEM_TIER_TRAILS_TABLE);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_REWOUND);
            events.assertNotLogged(LiveViewEvent.SYMBOL_IDS_OUT_OF_STEP_REBUILDING_TIER);
        });
    }

    /**
     * Seeds the view over {@link #SPLICE_SEEDED_ROWS}, which seals its root on the third day's row,
     * commits {@link #SPLICE_ROOT_TIE} on that root's timestamp, drops the base's first day when
     * {@code isDayLost}, and lands {@link #SPLICE_LATE_ROW} in the second day. A restart then has to
     * restore from the timeline, and the next row has to carry the tied row's amount forward.
     * <p>
     * The second day is a closed segment below the frontier, so a repair quoted the runtime
     * frontier would converge at that day's end, below the newest root, and keep the primary
     * runtime. Such a repair published a splice stamped at the late commit and kept the newest
     * root as it was, without the tied row whose commit sits below that stamp, so no restore could
     * replay it: the row count failed and the rebuild took over, which the guard refuses over a
     * base without dedup keys that lost a day. The refresh withholds the frontier while the
     * newest root's timestamp group has grown, so the closed-segment loop does not run and the
     * union range's anchor arm localizes behind the end of the table, which re-versions the
     * newest root from the pinned snapshot, tie included.
     */
    private void assertRestartRestoresATieAfterALateRowBelowIt(boolean isDayLost) throws Exception {
        createBase("");
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + SPLICE_SEEDED_ROWS);
        drainWalQueue();
        createView();
        insertAndRefresh(SPLICE_ROOT_TIE);
        assertSingleRootAt("2026-01-03T09:00:00.000000Z");
        if (isDayLost) {
            dropPartitionAndRefresh("2026-01-01", SPLICE_ROOT_TIE_OUTPUT);
        }
        final long segmentRepairs = landALateRowBelowATieOnTheNewestRoot();

        restartAndAssertRestoredOverATie(SPLICE_LATE_ROW_OUTPUT, 0);
        // A runtime that missed the tied row would answer 32.0 over one row.
        insertAndRefresh("('2026-01-03T09:10:00.000000Z', 'acct-2', 32.0)");
        assertViewRows(SPLICE_LATE_ROW_OUTPUT + "2026-01-03T09:10:00.000000Z\tacct-2\t40.0\t2\n");
        Assert.assertEquals("closed segments repaired over their own range", 0, segmentRepairs);
    }

    /**
     * {@link #assertRestartRestoresATieAfterALateRowBelowIt} over a view whose bounded
     * {@code frame} carries no anchor, so the late row's repair has no closed segment to take on
     * its own. The seeded rows let the frame converge below the tie, where a repair quoted the
     * runtime frontier would keep the primary runtime and publish a splice that keeps the newest
     * root as it was, without the tied row. No restore could replay that row, so the restart
     * would fall back to the rebuild, which the guard refuses over a base without dedup keys
     * that lost a day. The refresh withholds the frontier while the newest root's timestamp
     * group has grown, so the RANGE arm localizes behind the end of the table and the ROWS arm
     * does not localize at all.
     * <p>
     * Over a base that lost a day the ROWS arm's boundary rebuild recomputes a retained row
     * below the late row without the lost day, so those cases assert the view from the late row
     * up: the restart route and the next row are what the tie decides.
     *
     * @param seededRows          the base the view is created over, in one commit; the seed sweep
     *                            seals its root on the third day's row
     * @param rowsBelowTheLateRow the view's rows below {@link #SPLICE_LATE_ROW}
     * @param rowsFromTheLateRow  the view's rows from {@link #SPLICE_LATE_ROW} up, the tie included
     */
    private void assertRestartRestoresATieAfterALateRowBelowItInAFramedView(
            String frame,
            String seededRows,
            String rowsBelowTheLateRow,
            String rowsFromTheLateRow,
            boolean isDayLost
    ) throws Exception {
        createBase("");
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + seededRows);
        drainWalQueue();
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS "
                + "SELECT created_at, account_id, sum(amount) OVER (PARTITION BY account_id ORDER BY created_at "
                + frame + ") AS windowed_sum FROM tx");
        insertAndRefresh(SPLICE_ROOT_TIE);
        assertSingleRootAt("2026-01-03T09:00:00.000000Z");
        if (isDayLost) {
            execute("ALTER TABLE tx DROP PARTITION LIST '2026-01-01'");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
        }
        insertAndRefresh(SPLICE_LATE_ROW);
        final String expectedRows = "created_at\taccount_id\twindowed_sum\n"
                + (isDayLost ? "" : rowsBelowTheLateRow)
                + rowsFromTheLateRow;
        assertFramedViewRows(isDayLost, expectedRows);

        shutdown();
        restart();
        assertRestoredFromTimeline("lv");
        Assert.assertFalse("the view must keep refreshing", instance("lv").isCheckpointRecoveryBlocked());
        assertNoRefreshFaults("lv");
        assertFramedViewRows(isDayLost, expectedRows);
        // A runtime that missed the tied row would answer 32.0 over one row.
        insertAndRefresh("('2026-01-03T09:10:00.000000Z', 'acct-2', 32.0)");
        assertFramedViewRows(isDayLost, expectedRows + "2026-01-03T09:10:00.000000Z\tacct-2\t40.0\n");
    }

    /**
     * Seeds the view over {@link #SEEDED_ROWS}, which seals its root on the last of them, and then
     * commits {@link #SEED_ROOT_TIE} on that root's timestamp. Drops the base's first day when
     * {@code isDayLost}, and restarts. The restart has to restore from the seed root with the tied
     * row replayed, and the next row has to carry the tied row's amount forward.
     */
    private void assertRestartRestoresATieOnTheSeedRoot(boolean isDayLost) throws Exception {
        createBase("");
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + SEEDED_ROWS);
        drainWalQueue();
        createView();
        insertAndRefresh(SEED_ROOT_TIE);
        assertSingleRootAt("2026-01-02T09:10:00.000000Z");
        assertViewRows(SEED_ROOT_TIE_OUTPUT);
        if (isDayLost) {
            dropPartitionAndRefresh("2026-01-01", SEED_ROOT_TIE_OUTPUT);
        }

        restartAndAssertRestoredOverATie(SEED_ROOT_TIE_OUTPUT, 1);
        // A runtime that missed the tied row would answer 44.0 over three rows.
        insertAndRefresh("('2026-01-02T09:20:00.000000Z', 'acct-1', 32.0)");
        assertViewRows(SEED_ROOT_TIE_OUTPUT + "2026-01-02T09:20:00.000000Z\tacct-1\t60.0\t4\n");
    }

    /**
     * Seeds the view as {@link #assertRestartRestoresATieAfterALateRowBelowIt} does, then lands
     * {@link #SPLICE_LATE_ROW} in the second day and a row above the tie in the third in one
     * commit, and restarts while the repair that commit triggers is parked on its turn budget.
     * The restart has to restore from the timeline, and the next row has to carry the tied row's
     * amount forward.
     * <p>
     * The repair spans a closed segment and the open one. Taken per segment, it would publish
     * the second day's splice first, stamped at the watermark the tie's commit already sits
     * under, and keep the newest root as it was, without the tied row. Until the open segment's
     * own repair published, a restore would replay nothing above that stamp, fail its row count
     * and fall back to the rebuild, which the guard refuses over a base without dedup keys that
     * lost a day. The refresh takes the union range instead while the newest root's timestamp
     * group has grown. The helper drives one pass at a time until a repair outside any segment
     * loop parks - the union range, or a decomposition's residual - and restarts there.
     */
    private void assertRestartRestoresATieWhileARepairAcrossTwoDaysIsParked(boolean isDayLost) throws Exception {
        createBase("");
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + SPLICE_SEEDED_ROWS);
        drainWalQueue();
        createView();
        insertAndRefresh(SPLICE_ROOT_TIE);
        assertSingleRootAt("2026-01-03T09:00:00.000000Z");
        if (isDayLost) {
            dropPartitionAndRefresh("2026-01-01", SPLICE_ROOT_TIE_OUTPUT);
        }
        final LiveViewInstance instance = instance("lv");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES "
                    + SPLICE_LATE_ROW + ", ('2026-01-03T10:00:00.000000Z', 'acct-2', 32.0)");
            drainWalQueue();
            boolean isParkedOutsideASegmentLoop = false;
            for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES && !isParkedOutsideASegmentLoop; pass++) {
                runOnePass(job);
                final LiveViewCheckpointRepairSession parked = instance.getSuspendedRepair();
                isParkedOutsideASegmentLoop = parked != null && !parked.getSegmentLoop().isOpen();
            }
            Assert.assertTrue(
                    "the union range, or a decomposition's residual, must park on its turn budget",
                    isParkedOutsideASegmentLoop
            );
        }

        final String viewRows = SPLICE_LATE_ROW_OUTPUT + "2026-01-03T10:00:00.000000Z\tacct-2\t40.0\t2\n";
        restartAndAssertRestoredOverATie(viewRows, 1);
        // A runtime that missed the tied row would answer 96.0 over two rows.
        insertAndRefresh("('2026-01-03T11:00:00.000000Z', 'acct-2', 64.0)");
        assertViewRows(viewRows + "2026-01-03T11:00:00.000000Z\tacct-2\t104.0\t3\n");
    }

    /**
     * Asserts the view's timeline holds a single root, on {@code timestamp}, and that the head
     * mirrors it: the root a tie case's restore stands on.
     */
    private void assertSingleRootAt(String timestamp) {
        Assert.assertEquals("the default cadence seals one boundary", 1, countSealedBoundaries("lv"));
        Assert.assertEquals(ts(timestamp), instance("lv").getHeadCheckpointMaxTs());
    }

    /**
     * Asserts that the published slot is a subset of the view's table staged from it, whose
     * account symbol horizon stops at the {@code committedCount} accounts the table committed:
     * a read through the slot sees no id the symbol cache holds above them, which is where the
     * ids of a turn a recovery discarded stay while a reader's pin defers their rewind. The
     * slot carries no lead and the table's applied seqTxn as its stamp, so reads pass its fence
     * and are served from it. The refresh job is closed, or idle, so nothing writes the slot.
     */
    private void assertSlotStagedBelowStrandedIds(LiveViewInstance instance, int committedCount) {
        final LiveViewInMemoryTier tier = instance.getInMemoryTier();
        final LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
        Assert.assertEquals("the published slot must carry no lead", 0, slot.leadRowCount());
        try (TableReader reader = getReader("lv")) {
            Assert.assertEquals("the published slot must carry the table's applied seqTxn", reader.getSeqTxn(), slot.lvSeqTxn());
            Assert.assertEquals(
                    "the published slot's account horizon must stop at the committed accounts",
                    committedCount,
                    slot.newSymbolMaxId(reader.getMetadata().getColumnIndex("account_id"))
            );
        }
    }

    /**
     * Asserts that the last flush re-stamped the published slot as a subset of the view's table:
     * no stale marking, no lead, and the table's applied seqTxn as its stamp - the fence a read
     * passes to be served from the slot. The refresh job is closed, so nothing writes the slot.
     */
    private void assertSlotStampedAtTheViewTable(LiveViewInstance instance) {
        Assert.assertFalse("the tier must not be stale", instance.isTierStale());
        final LiveViewInMemoryTier tier = instance.getInMemoryTier();
        final LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
        Assert.assertEquals("the published slot must carry no lead", 0, slot.leadRowCount());
        try (TableReader reader = getReader("lv")) {
            Assert.assertEquals("the published slot must carry the table's applied seqTxn", reader.getSeqTxn(), slot.lvSeqTxn());
        }
    }

    /**
     * Lands a correction whose repair publishes a checkpoint timeline splice, and fails the
     * repair's next write of the view's state file: the one that persists the consumed watermark
     * once the splice is published. The repair then writes the rest of its state instead, so the
     * file still records the repair's own commit as applied.
     * <p>
     * The splice moved the generation's base coordinate up to that commit, and the newest root
     * it keeps sits below the durable frontier: the correction's own commit carries a row above
     * it on the resume, and a head miss under the default cadence keeps the only root, the one
     * on the first row. A restart replays the base WAL only above that coordinate, so the
     * generation covers the frontier only through the head root the repair seals there. A
     * repair that cleared its marker on the splice alone and skipped that seal would leave a
     * restore that falls short of the frontier and sends the restart to the rebuild from the
     * applied base - which the restatement guard refuses over a base that has lost rows the view
     * keeps. Each case therefore restarts and requires the restore, the rows a recompute over
     * the base derives, and a forward commit folded onto the restored accumulators.
     *
     * @param isResume                 a resume from a root inside the open day when true, which
     *                                 needs a root per flush; a head miss below the open day
     *                                 under the default cadence otherwise
     * @param isForwardCommitInProcess whether the process that ran the repair drains one more
     *                                 in-order commit before the restart, which is the next turn
     *                                 the repair's in-memory watermark hands the drain
     */
    private void assertSpliceThatCannotPersistItsWatermarkRestartsFromTheTimeline(
            boolean isResume,
            boolean isForwardCommitInProcess
    ) throws Exception {
        if (isResume) {
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        }
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            final String correction;
            final String correctedRows;
            final String inProcessCommit;
            final String inProcessRow;
            final String restartedCommit;
            final String restartedRow;
            if (isResume) {
                // A root per flush, so day two holds roots at 09:00 and 09:20 and the late row
                // between them resumes from the first. The row at 09:30 runs the frontier past
                // the second, which is the newest root the splice keeps.
                insertAndRefresh(
                        "('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0)",
                        "('2026-01-02T09:00:00.000000Z', 'acct-1', 2.0)",
                        "('2026-01-02T09:20:00.000000Z', 'acct-2', 4.0)"
                );
                correction = """
                        INSERT INTO tx (created_at, account_id, amount) VALUES
                        ('2026-01-02T09:10:00.000000Z', 'acct-1', 8.0),
                        ('2026-01-02T09:30:00.000000Z', 'acct-1', 16.0)
                        """;
                correctedRows = """
                        created_at\taccount_id\tcumulative_sum\tcumulative_count
                        2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                        2026-01-02T09:00:00.000000Z\tacct-1\t2.0\t1
                        2026-01-02T09:10:00.000000Z\tacct-1\t10.0\t2
                        2026-01-02T09:20:00.000000Z\tacct-2\t4.0\t1
                        2026-01-02T09:30:00.000000Z\tacct-1\t26.0\t3
                        """;
                inProcessCommit = "('2026-01-02T09:40:00.000000Z', 'acct-2', 32.0)";
                inProcessRow = "2026-01-02T09:40:00.000000Z\tacct-2\t36.0\t2\n";
                restartedCommit = "('2026-01-02T09:50:00.000000Z', 'acct-1', 64.0)";
                restartedRow = "2026-01-02T09:50:00.000000Z\tacct-1\t90.0\t4\n";
            } else {
                insertAndRefresh(SIX_ROWS);
                Assert.assertEquals("the default cadence seals the first boundary only", 1, countSealedBoundaries("lv"));
                correction = CORRECTION_COMMIT;
                correctedRows = CORRECTED_OUTPUT;
                inProcessCommit = "('2026-01-03T09:20:00.000000Z', 'acct-2', 64.0)";
                inProcessRow = "2026-01-03T09:20:00.000000Z\tacct-2\t96.0\t2\n";
                restartedCommit = "('2026-01-03T09:30:00.000000Z', 'acct-1', 128.0)";
                restartedRow = "2026-01-03T09:30:00.000000Z\tacct-1\t144.0\t2\n";
            }

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute(correction);
                drainWalQueue();
                fault.armViewStateOpen();
                driveRefreshToQuiescence(job);
            }
            Assert.assertTrue("the repair's write of the view's state file must have been failed", fault.hasViewStateOpenFired());
            // The failed write is the one behind the published splice, on the route under test.
            events.assertLoggedAfter(
                    LiveViewEvent.TIMELINE_REPAIR_PUBLISHED,
                    "[view=lv, ",
                    isResume
                            ? LiveViewEvent.CONSUMED_SEQTXN_ADVANCE_AFTER_O3_RESUME_FAILED
                            : LiveViewEvent.CONSUMED_SEQTXN_ADVANCE_AFTER_O3_REPLAY_FAILED,
                    "[view=lv, "
            );
            final LiveViewInstance instance = instance("lv");
            assertNoRefreshFaults("lv");
            Assert.assertEquals(
                    "the repair must leave the generation valid against its own commit",
                    instance.getLastProcessedSeqTxn(),
                    normalizedBaseSeqTxn(instance)
            );
            try (Path dir = checkpointsDir(instance)) {
                Assert.assertFalse(
                        "the published splice resolves the repair marker",
                        LiveViewCheckpointRepairMarker.exists(engine.getConfiguration().getFilesFacade(), dir)
                );
            }
            assertViewRowsMatchRecompute(correctedRows);
            String expectedRows = correctedRows;
            if (isForwardCommitInProcess) {
                insertAndRefresh(inProcessCommit);
                expectedRows += inProcessRow;
                assertViewRowsMatchRecompute(expectedRows);
            }

            shutdown();
            restart();
            assertRestoredFromTimeline("lv");
            final LiveViewInstance restarted = instance("lv");
            Assert.assertFalse("the view must keep refreshing", restarted.isCheckpointRecoveryBlocked());
            Assert.assertFalse(restarted.isInvalid());
            assertNoRefreshFaults("lv");
            assertViewRowsMatchRecompute(expectedRows);
            // The restore stands on the head root the repair sealed at its frontier, so it
            // replays only what came after the repair: nothing, unless the default cadence left
            // the in-process commit above that root.
            events.assertLoggedRE(LiveViewEvent.TIMELINE_RESTORED, "\\[view=lv, .*replayedRows="
                    + (!isResume && isForwardCommitInProcess ? 1 : 0) + "]");

            insertAndRefresh(restartedCommit);
            assertViewRowsMatchRecompute(expectedRows + restartedRow);
        });
    }

    /**
     * A turn that finds the tier marked for a rebuild publishes no lead: it flushes its rows
     * straight to the view's table, restages the slot from the table, and moves the refresh
     * cursor over the base commit it drained once both return. A turn that fails behind the
     * flush's commit leaves by exception instead: in the flush, which cannot write the view's
     * state file at all, or in the rebuild behind a flush that went through. The cursor has to
     * cover the drained commit all the same: left under it, the next turn drains that commit
     * again and appends its row a second time, carrying window values that counted the row
     * twice.
     * <p>
     * A flush under a held writer marks the tier here: its apply lands nothing, so it takes the
     * published slot out of the read path.
     *
     * @param isStateFileUnwritableThroughout whether that first flush cannot write the view's
     *                                        state file either and fails its own turn, which
     *                                        makes the turn over the marked tier the second in
     *                                        a row to fail
     * @param isRebuildFailed                 whether the turn over the marked tier fails in the
     *                                        rebuild, behind a flush that wrote its state,
     *                                        instead of in the flush's writes of the state file
     */
    private void assertStaleTierLeadFlushIsNotDrainedAgain(boolean isStateFileUnwritableThroughout, boolean isRebuildFailed) throws Exception {
        final AtomicInteger opensToFail = new AtomicInteger();
        assertMemoryLeak(newViewStateOpenFault(opensToFail), () -> {
            createBase("");
            createView();
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final TableToken viewToken = instance.getLiveViewToken();
            final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            final int heldFlushFaults = isStateFileUnwritableThroughout ? 1 : 0;
            final String sixRows = """
                    created_at\taccount_id\tcumulative_sum\tcumulative_count
                    2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                    2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                    2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                    2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                    2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                    2026-01-02T09:30:00.000000Z\tacct-4\t32.0\t1
                    """;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The lock reason is the WAL apply's own, which the inline apply takes for a
                // concurrent holder and returns from without suspending the table.
                try (TableWriter ignore = engine.getWriterUnsafe(viewToken, TableUtils.WAL_2_TABLE_WRITE_REASON)) {
                    execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-3', 16.0)");
                    drainWalQueue();
                    // A flush opens the view's state file twice: to persist the consumed
                    // watermark, and to persist the rest of its state when that fails.
                    if (isStateFileUnwritableThroughout) {
                        opensToFail.set(2);
                    }
                    driveRefreshToQuiescence(job);
                    if (isStateFileUnwritableThroughout) {
                        Assert.assertEquals("the held flush's writes of the view's state file must have been failed", 0, opensToFail.get());
                    }
                    Assert.assertEquals(
                            "the held writer must leave the flush's block committed but unapplied",
                            1,
                            viewTracker.getSeqTxn() - viewTracker.getWriterTxn()
                    );
                    Assert.assertTrue("a flush whose apply landed nothing must mark the tier for a rebuild", instance.isTierStale());
                }
                if (isStateFileUnwritableThroughout) {
                    assertLeadFlushFaultedItsTurn(instance, 1, STATE_FILE_WRITE_FAILED);
                } else {
                    assertNoRefreshFaults("lv");
                }

                // The writer is free, and a base commit is queued before the job runs again, so
                // the job drains it ahead of the fallback scan's retry of the pending apply, which
                // would rebuild the tier.
                advanceClockToNextRefreshPass();
                execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-4', 32.0)");
                drainWalQueue();
                final String injectedRebuildFailure = "injected reverse-index prune failure";
                final long consumedSeqTxn = instance.getStateReader().getLvConsumedSeqTxn();
                if (isRebuildFailed) {
                    // A flush over a marked tier leaves the slot alone, so the turn's first
                    // release of a writer sentinel is the rebuild's, of the slot it restaged.
                    instance.getInMemoryTier().setFailNextSymbolHorizonStamp(new RuntimeException(injectedRebuildFailure));
                } else {
                    opensToFail.set(2);
                }
                Assert.assertTrue("the queued base commit must give the job work", job.run());
                Assert.assertEquals(
                        "the flush's own apply must have landed the pending block with its own",
                        viewTracker.getSeqTxn(),
                        viewTracker.getWriterTxn()
                );
                Assert.assertTrue("the turn must have flushed over a tier still marked for a rebuild", instance.isTierStale());
                if (isRebuildFailed) {
                    Assert.assertEquals(
                            "the flush ahead of the failed rebuild must have written its consumed watermark",
                            instance.getLastProcessedSeqTxn(),
                            instance.getStateReader().getLvConsumedSeqTxn()
                    );
                    assertLeadFlushFaultedItsTurn(instance, 1, injectedRebuildFailure);
                } else {
                    Assert.assertEquals("both of the flush's writes of the view's state file must have been failed", 0, opensToFail.get());
                    Assert.assertEquals(
                            "the flush must have left the consumed watermark where its failed write found it",
                            consumedSeqTxn,
                            instance.getStateReader().getLvConsumedSeqTxn()
                    );
                    assertLeadFlushFaultedItsTurn(instance, heldFlushFaults + 1, STATE_FILE_WRITE_FAILED);
                }
                // The table holds every row.
                assertViewRows(sixRows);
                assertAccountCountsMatchTheBase("""
                        acct-1\t3
                        acct-2\t1
                        acct-3\t1
                        acct-4\t1
                        """);

                // The next commit brings the failed turn's account another row, whose window
                // values continue from that turn's row, and an account new to the view.
                execute("""
                        INSERT INTO tx VALUES
                            ('2026-01-02T09:40:00.000000Z', 'acct-4', 64.0),
                            ('2026-01-02T09:50:00.000000Z', 'acct-5', 128.0)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            assertViewRows(sixRows + """
                    2026-01-02T09:40:00.000000Z\tacct-4\t96.0\t2
                    2026-01-02T09:50:00.000000Z\tacct-5\t128.0\t1
                    """);
            assertAccountCountsMatchTheBase("""
                    acct-1\t3
                    acct-2\t1
                    acct-3\t1
                    acct-4\t2
                    acct-5\t1
                    """);
            assertAccountRowsMatchTheBase("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
            assertAccountRowsMatchTheBase("acct-4", """
                    2026-01-02T09:30:00.000000Z\tacct-4
                    2026-01-02T09:40:00.000000Z\tacct-4
                    """);
            assertAccountRowsMatchTheBase("acct-5", "2026-01-02T09:50:00.000000Z\tacct-5\n");
            Assert.assertEquals("no later turn faults", heldFlushFaults + 1, instance.getRefreshFaultCount());
            Assert.assertEquals("the turn that got past the fault must end the retry streak", 0, instance.getFlushRetryCount());
            assertSlotStampedAtTheViewTable(instance);
        });
    }

    /**
     * Asserts the view's own count of its SYMBOL key, where the base no longer holds every row
     * the view keeps and {@link #assertAccountCountsMatchTheBase} has nothing to compare against.
     *
     * @param accountCounts one {@code account\tcount} line per account, in account order
     */
    private void assertViewAccountCounts(String accountCounts) throws Exception {
        assertQuery("SELECT account_id, count() FROM lv ORDER BY account_id")
                .noLeakCheck()
                .expectSize()
                .returns("account_id\tcount\n" + accountCounts);
    }

    /**
     * Asserts the view's own equality filter on its SYMBOL key, for an account whose rows the
     * base no longer holds. As in {@link #assertAccountRowsMatchTheBase}, the filter resolves
     * the value to a raw id through the view's own symbol table.
     */
    private void assertViewAccountRows(String account, String expectedRows) throws Exception {
        assertQuery("SELECT created_at, account_id FROM lv WHERE account_id = '" + account + "'")
                .noLeakCheck()
                .timestamp("created_at")
                .returns("created_at\taccount_id\n" + expectedRows);
    }

    private void assertViewRows(String expected) throws Exception {
        assertQuery(VIEW_ROWS_QUERY)
                .noLeakCheck()
                .timestamp("created_at")
                .expectSize()
                .returns(expected);
    }

    /**
     * Asserts the view returns {@code expected}, and that {@code expected} is what the view's own
     * query recomputes over the base: the daily anchor is the window's partition by the day each
     * row falls in.
     */
    private void assertViewRowsMatchRecompute(String expected) throws Exception {
        assertViewRows(expected);
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                """
                        (
                            SELECT created_at, account_id,
                                sum(amount) OVER w AS cumulative_sum,
                                count(account_id) OVER w AS cumulative_count
                            FROM (SELECT created_at, account_id, amount, timestamp_floor('1d', created_at) AS day FROM tx)
                            WINDOW w AS (PARTITION BY account_id, day ORDER BY created_at ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
                        ) ORDER BY 2, 1
                        """,
                "(" + VIEW_ROWS_QUERY + ") ORDER BY 2, 1",
                LOG,
                true
        );
    }

    /**
     * Asserts that the symbol table a read of the view exposes for its account column lists
     * {@code accountCount} accounts, each under exactly one key: every key resolves to an
     * account whose own key is that key. Two keys naming one account would fail the check on
     * one of them, because {@code keyOf} can answer only one. The read routes through the
     * in-memory tier, so the table is the overlay of the slot's symbol band on the disk table.
     */
    private void assertViewSymbolTableHoldsEachAccountOnce(int accountCount) throws Exception {
        try (
                RecordCursorFactory factory = select("SELECT created_at, account_id FROM lv");
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final SymbolTable symbolTable = cursor.getSymbolTable(1);
            Assert.assertTrue("the read must resolve accounts through the tier's overlay", symbolTable instanceof LiveViewSymbolTable);
            final LiveViewSymbolTable overlay = (LiveViewSymbolTable) symbolTable;
            Assert.assertEquals("the view's symbol table must list each account once", accountCount, overlay.getSymbolCount());
            for (int key = 0, n = overlay.getSymbolCount(); key < n; key++) {
                final CharSequence account = overlay.valueOf(key);
                Assert.assertNotNull("key " + key + " must name an account", account);
                Assert.assertEquals("key " + key + " must be the only key of " + account, key, overlay.keyOf(account));
            }
        }
    }

    /**
     * Asserts a keyed WINDOW JOIN from the view onto the base, on the sync and the parallel
     * plan, each with the JIT filter on and off. The join maps each base account to the view's
     * key for it through the view's symbol table, so a table that lists one account under two
     * keys leaves the rows under one of them without a match.
     */
    private void assertViewWindowJoin(String expectedRows) throws Exception {
        final String query = """
                SELECT t.created_at, t.account_id, sum(p.amount) AS base_sum
                FROM lv t
                WINDOW JOIN tx p ON t.account_id = p.account_id
                RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                WHERE t.cumulative_sum > 0
                """;
        final boolean wasParallel = sqlExecutionContext.isParallelWindowJoinEnabled();
        final int jitMode = sqlExecutionContext.getJitMode();
        try {
            for (int mode = 0; mode < 4; mode++) {
                final boolean isParallel = (mode & 1) != 0;
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                sqlExecutionContext.setJitMode((mode & 2) != 0 ? SqlJitMode.JIT_MODE_DISABLED : SqlJitMode.JIT_MODE_ENABLED);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("created_at")
                        .noRandomAccess()
                        .withPlanContaining(isParallel ? "Async Window Fast Join" : "Window Fast Join")
                        .withBatchPlanContaining("Window Join", "in memory: true", "filter: cumulative_sum > 0")
                        .returns("created_at\taccount_id\tbase_sum\n" + expectedRows);
            }
        } finally {
            sqlExecutionContext.setParallelWindowJoinEnabled(wasParallel);
            sqlExecutionContext.setJitMode(jitMode);
        }
    }

    /**
     * Asserts what a read of the view returns while two rows are an un-flushed lead on top of
     * {@link #FOUR_ROWS}, acct-3's and one that names no account: each under its own account,
     * and the second one alone as NULL, on a full scan, a grouped count and a filter alike. The
     * base's readers may all be in use, so none of these reads it.
     */
    private void assertViewServesTheLeadUnderItsAccounts() throws Exception {
        assertViewRows("""
                created_at\taccount_id\tcumulative_sum\tcumulative_count
                2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                2026-01-02T09:20:00.000000Z\tacct-3\t16.0\t1
                2026-01-02T09:25:00.000000Z\t\t2.0\t0
                """);
        assertViewAccountCounts("""
                \t1
                acct-1\t3
                acct-2\t1
                acct-3\t1
                """);
        assertViewAccountRows("acct-3", "2026-01-02T09:20:00.000000Z\tacct-3\n");
        assertQuery("SELECT created_at, account_id FROM lv WHERE account_id IS NULL")
                .noLeakCheck()
                .timestamp("created_at")
                .returns("""
                        created_at\taccount_id
                        2026-01-02T09:25:00.000000Z\t
                        """);
    }

    /**
     * Asserts what a read of the view returns while blocks of its own WAL are still unapplied
     * on top of {@link #FOUR_ROWS}: the applied table, on a full scan, a grouped count and an
     * equality filter alike. The base is ahead by the pending rows, so none of these compares
     * against it.
     */
    private void assertViewTrailsAtTheFourAppliedRows() throws Exception {
        assertViewRows("""
                created_at\taccount_id\tcumulative_sum\tcumulative_count
                2026-01-01T09:00:00.000000Z\tacct-1\t1.0\t1
                2026-01-01T09:10:00.000000Z\tacct-2\t2.0\t1
                2026-01-02T09:00:00.000000Z\tacct-1\t4.0\t1
                2026-01-02T09:10:00.000000Z\tacct-1\t12.0\t2
                """);
        assertQuery("SELECT account_id, count() FROM lv ORDER BY account_id")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        account_id\tcount
                        acct-1\t3
                        acct-2\t1
                        """);
        assertQuery("SELECT created_at, account_id FROM lv WHERE account_id = 'acct-1'")
                .noLeakCheck()
                .timestamp("created_at")
                .returns("""
                        created_at\taccount_id
                        2026-01-01T09:00:00.000000Z\tacct-1
                        2026-01-02T09:00:00.000000Z\tacct-1
                        2026-01-02T09:10:00.000000Z\tacct-1
                        """);
    }

    private int baseAccountSymbolCapacity() {
        try (TableReader reader = getReader("tx")) {
            return reader.getSymbolMapReader(reader.getMetadata().getColumnIndex("account_id")).getSymbolCapacity();
        }
    }

    private int baseColumnStructureVersion() {
        try (TableReader reader = getReader("tx")) {
            return reader.getTxFile().getColumnStructureVersion();
        }
    }

    /**
     * Takes every reader the pool hands out for the base table, through the engine's public API,
     * so the next borrow of one throws {@link EntryUnavailableException}: the state a burst of
     * long-running queries of the base leaves the pool in. The caller frees {@code readers} to
     * give them back.
     */
    private void borrowEveryBaseReader(ObjList<TableReader> readers) {
        final TableToken baseToken = engine.verifyTableName("tx");
        final int poolSize = engine.getConfiguration().getReaderPoolMaxSegments() * engine.getConfiguration().getPoolSegmentSize();
        for (int i = 0; i < poolSize; i++) {
            readers.add(engine.getReader(baseToken));
        }
        try (TableReader reader = engine.getReader(baseToken)) {
            Assert.fail("the pool must have no reader of the base left [seqTxn=" + reader.getSeqTxn() + ']');
        } catch (EntryUnavailableException expected) {
            // The state the caller asked for.
        }
    }

    /**
     * Commits day four's first row, then one row per account on the next timestamp, each in a
     * commit of its own, and has the base apply them. The first row gets a refresh task of its own,
     * and the next two coalesce behind it, so a turn that drains them in one pass can fail after it
     * fed the first of them. See {@link #DAY_FOUR_TIE_OUTPUT}.
     */
    private void commitDayFourBehindATie() throws Exception {
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:00:00.000000Z', 'acct-1', 1.0)");
        drainWalQueue();
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:10:00.000000Z', 'acct-1', 2.0)");
        execute("INSERT INTO tx (created_at, account_id, amount) VALUES ('2026-01-04T09:10:00.000000Z', 'acct-2', 4.0)");
        drainWalQueue();
    }

    /**
     * Commits {@link #O3_IN_THE_REPLAY_GAP} over a deduplicating base and refreshes the view after
     * each commit, restarting it after the second: the restored head's first flush seals the root
     * that an out-of-order repair resumes from. The last commit is out of order within itself,
     * wholly above the frontier and collapsing on the dedup keys. The drain reads the applied base,
     * which yields rows in timestamp order, so it consumes the commit with no repair and seals no
     * root over it. A restore from the timeline then replays that commit from the raw WAL and
     * hands off to the out-of-order repair, which resumes from the anchor root.
     */
    private void commitOutOfOrderAboveTheAnchorRoot() throws Exception {
        createBase("DEDUP UPSERT KEYS(created_at, account_id)");
        createView();
        insertAndRefresh(O3_IN_THE_REPLAY_GAP[0], O3_IN_THE_REPLAY_GAP[1]);
        shutdown();
        restart();
        assertRestoredFromTimeline("lv");
        insertAndRefresh(O3_IN_THE_REPLAY_GAP[2]);
        final int boundaries = countSealedBoundaries("lv");
        insertAndRefresh(O3_IN_THE_REPLAY_GAP[3]);
        Assert.assertEquals("the unsorted commit must seal no root", boundaries, countSealedBoundaries("lv"));
    }

    private void createBase(String dedupClause) throws Exception {
        createBase(dedupClause, "TIMESTAMP");
    }

    // As above, with created_at of timestampType.
    private void createBase(String dedupClause, String timestampType) throws Exception {
        execute("CREATE TABLE tx (created_at " + timestampType + ", account_id SYMBOL, amount DOUBLE) "
                + "TIMESTAMP(created_at) PARTITION BY DAY WAL " + dedupClause);
    }

    // A deduplicating base, so the drain reads the applied base through the compiled factory.
    private void createBaseWithAccountCapacity(int capacity) throws Exception {
        execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL CAPACITY " + capacity + ", amount DOUBLE) "
                + "TIMESTAMP(created_at) PARTITION BY DAY WAL DEDUP UPSERT KEYS(created_at, account_id)");
    }

    private void createView() throws Exception {
        createView("100ms");
    }

    private void createView(String flushEvery) throws Exception {
        execute("CREATE LIVE VIEW lv FLUSH EVERY " + flushEvery + " START FROM BEGINNING AS "
                + "SELECT created_at, account_id, sum(amount) OVER w AS cumulative_sum, "
                + "count(account_id) OVER w AS cumulative_count "
                + "FROM tx WINDOW w AS (PARTITION BY account_id ORDER BY created_at ANCHOR DAILY '00:00')");
    }

    /**
     * Drops one base partition the view has already derived rows from and lets the view walk past
     * the DROP PARTITION, which keeps those rows: a rebuild from the applied base would drop them,
     * and the restatement guard would refuse it. Over a base with dedup keys the guard stands
     * down instead when the rebuild follows a restore whose replay of the raw base WAL does not
     * reproduce the view, and that rebuild drops those rows.
     */
    private void dropPartitionAndRefresh(String day, String expectedViewRows) throws Exception {
        execute("ALTER TABLE tx DROP PARTITION LIST '" + day + "'");
        drainWalQueue();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
        }
        assertViewRows(expectedViewRows);
        assertNoRefreshFaults("lv");
    }

    /**
     * Fails a mid-drain turn's recovery outright, so the view carries the window-state debt and a
     * charged streak into a later turn, and has that turn's gate - the recovery a turn runs first
     * when an earlier one left the debt - get past the commits the fault stopped. A fault later in
     * the same turn then arrives a whole duration budget after the first one. The gate's recovery
     * has to end the streak, as the recovery a fault asks for does when it moves the view forward:
     * one it left standing would still measure from the first fault, and that one later fault
     * would exhaust the duration budget and invalidate a view that had just caught up.
     * <p>
     * The base's apply is suspended while the first turn fails, so nothing drives the view while
     * it idles. It then applies the three commits the fault stopped, and a new commit it has not
     * applied yet drives the gate turn. A live repair marker declines the gate's restore, so its
     * rebuild from the applied base consumes the three commits. {@code isMidDrain} decides where
     * the gate turn's own fault strikes: on the new commit's first read, before the turn feeds a
     * row, or on the read of a second new commit after the turn fed the first, where the fault's
     * own recovery puts the view back at the gate's watermark.
     */
    private void failARecoveryThenGetPastItAtTheGateBeforeAFault(boolean isMidDrain) throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault();
        fault.reportReadErrno(ERRNO_EIO);
        assertMemoryLeak(fault.facade(), () -> {
            createBase("");
            createView();
            final TableToken baseToken = engine.verifyTableName("tx");
            fault.of(baseToken.getDirName());
            insertAndRefresh(FOUR_ROWS);
            final LiveViewInstance instance = instance("lv");
            final long durableSeqTxn = instance.getLastProcessedSeqTxn();
            final long firstFaultUs = instance.getLastFlushTimeUs();
            final long appliedAtGate;
            final long gateTurnUs;
            execute("ALTER TABLE tx SUSPEND WAL");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The three commits of insertThreeAndFailMidDrain, left unapplied and failed in one
                // job pass. The fault fails the read of the third after the turn fed the second,
                // and both recoveries behind it fail too.
                setCurrentMicros(firstFaultUs);
                execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-2', 16.0)");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-1', 32.0)");
                execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-2', 64.0)");
                fault.arm(2);
                fault.armTimelineOpen();
                fault.armAppliedScan();
                job.run();
                Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
                Assert.assertFalse("the recovery's restore must have been failed", fault.isTimelineOpenArmed());
                Assert.assertTrue("the recovery's rebuild must have been failed", fault.hasAppliedScanFired());
                Assert.assertTrue("the failed recovery must leave the window-state debt", instance.isWindowStateDirty());
                Assert.assertEquals(durableSeqTxn, instance.getLastProcessedSeqTxn());
                Assert.assertEquals("the failed recovery is charged", 1, instance.getFlushRetryCount());
                Assert.assertEquals(firstFaultUs, instance.getFlushRetryStartUs());

                // Nothing applies for the whole duration budget, so the fallback scan has nothing to
                // drive, and the debt and the streak stand.
                setCurrentMicros(currentMicros + engine.getConfiguration().getLiveViewFlushRetryMaxDurationMicros());
                driveRefreshToQuiescence(job);
                Assert.assertTrue(instance.isWindowStateDirty());
                Assert.assertEquals(1, instance.getFlushRetryCount());

                execute("ALTER TABLE tx RESUME WAL");
                drainWalQueue();
                execute("ALTER TABLE tx SUSPEND WAL");
                appliedAtGate = engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn();
                Assert.assertEquals("the base applied the three commits", durableSeqTxn + 3, appliedAtGate);
                writeRepairMarker(instance);
                execute("INSERT INTO tx VALUES ('2026-01-02T09:50:00.000000Z', 'acct-1', 128.0)");
                if (isMidDrain) {
                    // A checkpoint freeze skips the turn this commit's notification drives, so the
                    // next commit's notification drains both.
                    Assert.assertTrue(instance.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
                    try {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        job.run();
                    } finally {
                        instance.endCheckpoint();
                    }
                    Assert.assertTrue("the frozen turn must leave the debt to the gate", instance.isWindowStateDirty());
                    execute("INSERT INTO tx VALUES ('2026-01-02T10:00:00.000000Z', 'acct-2', 256.0)");
                }
                fault.arm(isMidDrain ? 1 : 0);
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                gateTurnUs = currentMicros;
                job.run();
                Assert.assertTrue("the gate turn's drain must have met the fault", fault.hasFired());
                Assert.assertEquals(
                        "the gate's rebuild must have consumed the commits the first fault stopped",
                        appliedAtGate,
                        instance.getLastProcessedSeqTxn()
                );
                Assert.assertFalse(
                        "one fault a whole duration budget after the first must not invalidate a view the gate moved past it",
                        instance.isInvalid()
                );
                Assert.assertEquals(
                        "the gate turn's fault starts a streak of its own",
                        isMidDrain ? 0 : 1,
                        instance.getFlushRetryCount()
                );
                Assert.assertEquals(gateTurnUs, instance.getFlushRetryStartUs());

                execute("ALTER TABLE tx RESUME WAL");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            Assert.assertFalse(instance.isInvalid());
            Assert.assertEquals("the turn that got past the later fault zeroes its streak", 0, instance.getFlushRetryCount());
            Assert.assertEquals(Numbers.LONG_NULL, instance.getFlushRetryStartUs());
            Assert.assertEquals("the two injected faults", 2, instance.getRefreshFaultCount());
            Assert.assertEquals(engine.getTableSequencerAPI().lastTxn(baseToken), instance.getLastProcessedSeqTxn());
            events.assertLogged(LiveViewEvent.RUNTIME_RESTORE_DECLINED_REBUILDING, "[view=lv, cause=mid-drain refresh failure, reason=prefix preservation repair marker present]");
            events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=mid-drain refresh failure]");
            events.assertNotLogged(LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_SEED_RESUME, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_REFUSED_RESTORE, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_FAILED_RESTORE);
            final String gateOutput = SEVEN_ROWS_OUTPUT + "2026-01-02T09:50:00.000000Z\tacct-1\t172.0\t4\n";
            assertViewRows(isMidDrain ? gateOutput + "2026-01-02T10:00:00.000000Z\tacct-2\t336.0\t3\n" : gateOutput);
        });
    }

    /**
     * Fails a turn mid-drain on a view whose restore from the timeline cannot run, leaves the view
     * idle for longer than the flush-retry duration budget, then fails one turn more, and asserts
     * the view rides out the second fault. The caller creates the view, sets up why its restore
     * cannot run, and asserts the rows.
     * <p>
     * The base applies the three commits on {@code day} before the view drains them, and the fault
     * fails the read of the third after the turn has fed the second. So the mid-drain recovery's
     * rebuild from the applied base consumes all three, the one the fault stopped included, and no
     * later turn has anything left to get past. The recovery therefore has to end the retry
     * streak. One it left standing would still measure from the first fault when the second, on a
     * new commit on {@code nextDay}, arrives a minute later: that one fault would exhaust the
     * duration budget and invalidate a view that recovered long before.
     */
    private void failMidDrainIntoARebuildThenIdleThenFailOnce(LiveViewMidDrainFault fault, String day, String nextDay) throws Exception {
        final TableToken baseToken = engine.verifyTableName("tx");
        fault.of(baseToken.getDirName());
        final LiveViewInstance instance = instance("lv");
        final int retryCountAfterRebuild;
        final long retryStartAfterRebuild;
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            // As in insertThreeAndFailMidDrain: the first commit drains on a turn of its own, and
            // the next two coalesce behind it.
            setCurrentMicros(instance.getLastFlushTimeUs());
            execute("INSERT INTO tx VALUES ('" + day + "T09:20:00.000000Z', 'acct-2', 16.0)");
            drainWalQueue();
            execute("INSERT INTO tx VALUES ('" + day + "T09:30:00.000000Z', 'acct-1', 32.0)");
            execute("INSERT INTO tx VALUES ('" + day + "T09:40:00.000000Z', 'acct-2', 64.0)");
            drainWalQueue();
            fault.arm(2);
            drainJob(job);
            driveRefreshToQuiescence(job);
            Assert.assertTrue("the mid-drain segment read must have been failed", fault.hasFired());
            Assert.assertEquals(
                    "the rebuild must have consumed every commit the fault stopped",
                    engine.getTableSequencerAPI().lastTxn(baseToken),
                    instance.getLastProcessedSeqTxn()
            );
            retryCountAfterRebuild = instance.getFlushRetryCount();
            retryStartAfterRebuild = instance.getFlushRetryStartUs();

            // No base commit for longer than the duration budget, so no turn has work to do.
            setCurrentMicros(currentMicros + engine.getConfiguration().getLiveViewFlushRetryMaxDurationMicros());
            driveRefreshToQuiescence(job);

            // One unrelated fault: the first read of a new commit, before the turn feeds a row,
            // so no recovery runs and the turn is charged as it stands. The base applies the
            // commit before the fault is armed, so the view's read is the one it fails.
            execute("INSERT INTO tx VALUES ('" + nextDay + "T09:00:00.000000Z', 'acct-1', 128.0)");
            drainWalQueue();
            fault.arm(0);
            setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
            job.run();
            Assert.assertTrue("the new commit's read must have been failed", fault.hasFired());
            Assert.assertFalse("one fault long after the view recovered must not invalidate it", instance.isInvalid());
            Assert.assertEquals("the later fault starts a streak of its own", 1, instance.getFlushRetryCount());
            driveRefreshToQuiescence(job);
        }

        Assert.assertFalse(instance.isInvalid());
        Assert.assertEquals("the two injected faults", 2, instance.getRefreshFaultCount());
        Assert.assertEquals("the turn that drained past the later fault zeroes its streak", 0, instance.getFlushRetryCount());
        Assert.assertEquals(
                "the view must have materialized the commit the later fault stopped",
                engine.getTableSequencerAPI().lastTxn(baseToken),
                instance.getLastProcessedSeqTxn()
        );
        Assert.assertEquals("the rebuild that got past the first fault ends its streak", 0, retryCountAfterRebuild);
        Assert.assertEquals(Numbers.LONG_NULL, retryStartAfterRebuild);
        Assert.assertEquals("the recovery rebuilt rather than restored", 0, instance.getCheckpointRuntimeRestores());
        events.assertLogged(LiveViewEvent.WINDOW_STATE_RECOMPUTED, "[view=lv, cause=mid-drain refresh failure]");
        // The fault the rebuild got past, which nothing else reports.
        events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_RECOVERY_ADVANCED, LogLevel.ERROR, "\\[view=lv, fromSeqTxn=\\d+, toSeqTxn=\\d+, " + EIO_READ_ERROR_RE);
        events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED, LogLevel.CRITICAL, "\\[view=lv, retryCount=1, " + EIO_READ_ERROR_RE);
        events.assertNotLogged(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED);
        events.assertNotLogged(LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_SEED_RESUME, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_REFUSED_RESTORE, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_FAILED_RESTORE);
    }

    /**
     * Commits one row to the base, lets the base apply it, and returns the commit's seqTxn. The
     * commit's notification stays queued for the caller's refresh job.
     */
    // Commits a REPLACE_RANGE that empties the base's 2026-01-03 and has the apply job apply it.
    private long emptyBaseDay3AndDrainWalQueue() {
        final TableToken baseToken = engine.verifyTableName("tx");
        try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
            walWriter.commitWithParams(
                    ts("2026-01-03T00:00:00.000000Z"),
                    ts("2026-01-04T00:00:00.000000Z"),
                    WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
            );
        }
        drainWalQueue();
        return engine.getTableSequencerAPI().lastTxn(baseToken);
    }

    private long insertAndDrainWalQueue(String values) throws Exception {
        execute("INSERT INTO tx VALUES " + values);
        drainWalQueue();
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("tx"));
    }

    /**
     * One commit per argument, each refreshed before the next, so the view's watermark sits on
     * the last commit and its first root on the first.
     */
    private void insertAndRefresh(String... commits) throws Exception {
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveSeedToCompletion(job, "lv");
            for (String values : commits) {
                execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + values);
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
        }
        assertNoRefreshFaults("lv");
    }

    /**
     * Commits three rows and has the refresh fail between feeding the second and reading the
     * third: the first gets a refresh task of its own, the next two coalesce behind it and drain
     * in one pass, and the fault fails that pass's read of the third commit's timestamp column.
     * <p>
     * The clock stays on the view's last flush throughout, so the first commit is an un-flushed
     * lead when the fault lands - the lead the recovery has to drop - and whatever the recovery
     * leaves is still unflushed when this returns. The caller drives the flush.
     */
    private void insertThreeAndFailMidDrain(LiveViewRefreshJob job, LiveViewMidDrainFault fault) throws Exception {
        setCurrentMicros(instance("lv").getLastFlushTimeUs());
        execute("INSERT INTO tx VALUES ('2026-01-02T09:20:00.000000Z', 'acct-2', 16.0)");
        drainWalQueue();
        execute("INSERT INTO tx VALUES ('2026-01-02T09:30:00.000000Z', 'acct-1', 32.0)");
        execute("INSERT INTO tx VALUES ('2026-01-02T09:40:00.000000Z', 'acct-2', 64.0)");
        drainWalQueue();
        fault.arm(2);
        drainJob(job);
        Assert.assertTrue("the mid-drain segment read must have been failed exactly once", fault.hasFired());
    }

    /**
     * Commits {@link #SPLICE_LATE_ROW} into the second day, below the tie on the newest root, and
     * drives the repair it triggers.
     *
     * @return the closed segments the repair took over their own range
     */
    private long landALateRowBelowATieOnTheNewestRoot() throws Exception {
        final long segmentRepairs;
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO tx (created_at, account_id, amount) VALUES " + SPLICE_LATE_ROW);
            drainWalQueue();
            driveRefreshToQuiescence(job);
            segmentRepairs = job.getStatsForTest().get(SEGMENT_REPAIR_COUNT);
        }
        assertNoRefreshFaults("lv");
        assertViewRows(SPLICE_LATE_ROW_OUTPUT);
        return segmentRepairs;
    }

    private long newestGeneration(LiveViewInstance instance) {
        try (
                LiveViewCheckpointMetaStore store = openStore(instance);
                LiveViewCheckpointGenerationPin pin = store.pin()
        ) {
            return pin.getGeneration();
        }
    }

    // The base-table coordinate the whole published generation is valid against, and the floor a
    // restart's replay of the raw base WAL starts above.
    private long normalizedBaseSeqTxn(LiveViewInstance instance) {
        try (LiveViewCheckpointMetaStore store = openStore(instance)) {
            return store.getSuperblock().normalizedBaseSeqTxn;
        }
    }

    /**
     * Registers the views again and drives the restart's recovery to quiescence.
     *
     * @return the restatement guard of the job that ran the recovery, holding the last whole-view
     * rebuild's evidence
     */
    private LiveViewRebuildRestatementGuard restart() {
        engine.buildViewGraphs();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
            return job.rebuildRestatementGuardForTest();
        }
    }

    /**
     * Restarts the view and asserts the restart restored it from the timeline, replaying
     * {@code replayedRows} base rows above the root, with nothing rebuilt or blocked, and that the
     * view still holds {@code expectedRows}. The tied row comes back one of two ways: among the
     * replayed rows over a root sealed before it, or inside a root a repair re-versioned from a
     * snapshot that holds it, which leaves the restore no tie to replay. The callers that pass
     * zero replay nothing at all. A replay floored above the root would also have dropped a
     * replayed tied row as one below the view's START FROM.
     */
    private void restartAndAssertRestoredOverATie(String expectedRows, int replayedRows) throws Exception {
        shutdown();
        restart();
        assertRestoredFromTimeline("lv");
        final LiveViewInstance instance = instance("lv");
        Assert.assertFalse("the view must keep refreshing", instance.isCheckpointRecoveryBlocked());
        Assert.assertFalse(instance.isInvalid());
        assertNoRefreshFaults("lv");
        assertViewRows(expectedRows);
        events.assertLoggedRE(LiveViewEvent.TIMELINE_RESTORED, "\\[view=lv, .*replayedRows=" + replayedRows + "]");
        events.assertNotLogged(LiveViewEvent.ROWS_BELOW_START_FROM_DROPPED);
    }

    /**
     * Asserts that no seal so far found the view's lifetime row counter out of step with its
     * table, and that a restart then restores the view from its timeline, with nothing rebuilt or
     * blocked, over {@code expectedRows}.
     */
    private void assertTimelineSurvivesARestart(String expectedRows) throws Exception {
        events.assertNotLogged(LiveViewEvent.ROW_COUNT_MISMATCH_TIMELINE_RETIRED);
        shutdown();
        restart();
        assertRestoredFromTimeline("lv");
        final LiveViewInstance restored = instance("lv");
        Assert.assertFalse("the view must keep refreshing", restored.isCheckpointRecoveryBlocked());
        Assert.assertFalse(restored.isInvalid());
        assertNoRefreshFaults("lv");
        assertViewRows(expectedRows);
    }

    /**
     * Runs one job pass under a checkpoint freeze, which skips the turns the queued base-commit
     * notifications drive and so takes them off the queue without draining a commit. The next
     * drive then comes from a later commit's notification, or from the fallback scan, which
     * drives the view to the base's applied head.
     */
    private void runFrozenTurn(LiveViewRefreshJob job, LiveViewInstance instance) {
        Assert.assertTrue(instance.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
        try {
            job.run();
        } finally {
            instance.endCheckpoint();
        }
    }

    /**
     * Advances the clock and runs exactly one refresh turn, so a caller can read the state that
     * turn left rather than the state the turns after it converged on. A view backing off after a
     * faulting turn gets the pass at its retry deadline ({@link #advanceClockToNextRefreshPass}).
     */
    private void runOnePass(LiveViewRefreshJob job) {
        advanceClockToNextRefreshPass();
        drainWalQueue();
        job.run();
        drainWalQueue();
    }

    private void shutdown() {
        engine.getLiveViewRegistry().clear();
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        engine.releaseInactive();
    }

    /**
     * Stamps a live repair marker over the generation on disk. The seqTxn it records sits one
     * below the view's newest commit, as a repair whose replacement committed leaves it.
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
     * Once armed, fills the reader pool of one live view's table right after a running recovery
     * committed a replacement of the view's output, so the recovery's next read of the view's
     * table finds the pool full. The recovery is the method the constructor names: the restore,
     * whose out-of-order repair commits, or the rebuild. It hooks the apply of that replacement
     * ({@link LiveViewRefreshHooks#isRepairApplySkipped}), which it never skips.
     * Installed as the engine's pool listener as well, it gives every reader back the moment the
     * pool refuses a read, the way busy readers come back on their own. {@link #close()} gives
     * back whatever it still holds.
     */
    private static final class ViewReaderRefusal implements LiveViewRefreshHooks, PoolListener, QuietCloseable {
        private final ObjList<TableReader> heldReaders = new ObjList<>();
        // The refresh job's method that runs the recovery whose read the pool refuses.
        private final String recovery;
        private final TableToken token;
        private boolean isArmed;
        private boolean isFull;
        private boolean isRefusedAfterTheCommit;
        private int refusals;

        ViewReaderRefusal(TableToken token, String recovery) {
            this.token = token;
            this.recovery = recovery;
        }

        @Override
        public void close() {
            isFull = false;
            Misc.freeObjListAndClear(heldReaders);
        }

        @Override
        public boolean isRepairApplySkipped() {
            if (isArmed && isOnStack(recovery) && isOnStack("o3HeadMissReplay")) {
                isArmed = false;
                try {
                    while (true) {
                        heldReaders.add(engine.getReader(token));
                    }
                } catch (EntryUnavailableException full) {
                    TestUtils.assertContains(full.getFlyweightMessage(), AbstractMultiTenantPool.POOL_SIZE);
                }
                Assert.assertTrue("the pool must have had readers to give", heldReaders.size() > 0);
                isFull = true;
            }
            return false;
        }

        @Override
        public void onEvent(byte factoryType, long thread, TableToken tableToken, short event, short segment, short position) {
            if (isFull
                    && factoryType == PoolListener.SRC_READER
                    && event == PoolListener.EV_FULL
                    && token.equals(tableToken)) {
                refusals++;
                isRefusedAfterTheCommit = isOnStack(recovery)
                        && isOnStack("o3HeadMissReplay")
                        && !isOnStack("reconcileLiveViewReplacement");
                close();
            }
        }

        void arm() {
            isArmed = true;
        }

        int getRefusals() {
            return refusals;
        }

        boolean isRefusedAfterTheCommit() {
            return isRefusedAfterTheCommit;
        }
    }
}
