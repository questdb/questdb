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

package io.questdb.cairo.lv;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.RecordToRowCopier;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.datetime.microtime.Micros;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runtime representation of a live view.
 * <p>
 * Replaces the prototype's merge-buffer / cold-path state with the disk-backed
 * surface:
 * <ul>
 *     <li>Lifecycle is derived from registry visibility + {@link #stateReader}.invalid;
 *         see {@link LiveViewLifecycleState}.</li>
 *     <li>Reads route through the LV's own WAL-backed table via the standard
 *         {@code TableReader} machinery. A seam_ts in-memory tier for sub-FLUSH-cycle
 *         freshness is deferred to a later phase.</li>
 *     <li>{@link LiveViewStateReader} mirrors the durable contents of {@code _lv.s} —
 *         {@code invalid}, {@code subscribeFromSeqTxn}, {@code lastProcessedSeqTxn},
 *         {@code appliedWatermark}, {@code lvConsumedSeqTxn}. The instance exposes the
 *         reader; refresh / lifecycle code rewrites the file via
 *         {@link io.questdb.cairo.lv.LiveViewState#append}.</li>
 *     <li>{@code dependencyColumnIndexes} captures base-table writer indexes the
 *         compiled SELECT depends on. {@code ApplyWal2TableJob}'s schema-change hook
 *         consults this set to decide whether a base-table column change forces
 *         {@code markInvalid}. Populated at CREATE.</li>
 * </ul>
 * <p>
 * The {@code WalWriter} for live-view-internal apply is acquired from the engine's
 * WAL writer pool per FLUSH cycle rather than being owned by the instance.
 */
public class LiveViewInstance implements QuietCloseable {
    public static final int CHECKPOINT_REPAIR_CORRECTION_TS = 1;
    public static final int CHECKPOINT_REPAIR_HIGH_TS = 3;
    public static final int CHECKPOINT_REPAIR_IN_PROGRESS = 0;
    public static final int CHECKPOINT_REPAIR_LOW_TS = 2;
    public static final int CHECKPOINT_TIMELINE_ENTRIES = 1;
    public static final int CHECKPOINT_TIMELINE_GENERATION = 0;
    public static final int CHECKPOINT_TIMELINE_LAST_WRITE_NEW_BYTES = 7;
    public static final int CHECKPOINT_TIMELINE_LOGICAL_BYTES = 3;
    public static final int CHECKPOINT_TIMELINE_NORMALIZED_BASE_SEQ_TXN = 2;
    public static final int CHECKPOINT_TIMELINE_OLDEST_RETAINED_GENERATION = 6;
    public static final int CHECKPOINT_TIMELINE_PHYSICAL_BYTES = 4;
    public static final int CHECKPOINT_TIMELINE_ROW_POSITION_DELTA_BYTES = 5;
    // Bit flags of checkpointRepairDependencyPlans, not indexes into the repair
    // tuple above. A view whose mask is REPAIR_PLAN_NONE takes no localized repair
    // at all; REPAIR_PLAN_UNKNOWN says the view has not compiled its SELECT yet,
    // which is a different statement from "no plan covers it".
    public static final int REPAIR_PLAN_ANCHOR = 4;
    public static final int REPAIR_PLAN_NONE = 0;
    public static final int REPAIR_PLAN_RANGE = 1;
    public static final int REPAIR_PLAN_ROWS = 2;
    public static final int REPAIR_PLAN_UNKNOWN = -1;
    // The shortest duration cadence an eligible view may learn from a correction,
    // whatever its FLUSH EVERY. A seal keeps a checkpoint root for the life of the
    // history epoch, so the floor bounds the retained roots a shallow late row can
    // cause to one per minute at most. See recordAdaptiveCheckpointCorrection.
    static final long ADAPTIVE_CHECKPOINT_MIN_DURATION_MICROS = Micros.MINUTE_MICROS;
    private static final int HEAD_CHECKPOINT_BASE_SEQ_TXN = 3;
    private static final int HEAD_CHECKPOINT_LV_SEQ_TXN = 0;
    private static final int HEAD_CHECKPOINT_MAX_TS = 1;
    private static final int HEAD_CHECKPOINT_STATE_BYTES = 2;
    // Spins before the refresh-latch wait starts sleeping. Short, because the wait
    // is either over almost immediately or lasts a whole refresh turn.
    private static final int LATCH_SPINS_BEFORE_SLEEP = 64;
    private static final Log LOG = LogFactory.getLog(LiveViewInstance.class);
    private static final long[] EMPTY_CHECKPOINT_REPAIR = {
            0L, Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL
    };
    private static final long[] EMPTY_CHECKPOINT_TIMELINE = {
            Numbers.LONG_NULL, 0L, Numbers.LONG_NULL, 0L, 0L, 0L, Numbers.LONG_NULL, 0L
    };
    private static final long[] EMPTY_HEAD_CHECKPOINT = {Numbers.LONG_NULL, Numbers.LONG_NULL, 0L, Numbers.LONG_NULL};

    /**
     * @return the {@code LiveViewCheckpointRepairPlan.DENIAL_*} half of a packed repair
     * outcome word. See {@link #checkpointRepairOutcome}
     */
    public static int repairDenialReasonOf(long outcome) {
        return (int) outcome;
    }

    /**
     * @return the {@code LiveViewCheckpointRepairPlan.DISPOSITION_*} half of a packed
     * repair outcome word. See {@link #checkpointRepairOutcome}
     */
    public static int repairDispositionOf(long outcome) {
        return (int) (outcome >>> 32);
    }

    private final LiveViewDefinition definition;
    private final long lifecycleIdentity;
    // Whether this view's own table carries dedup keys - (designated timestamp, projected
    // partition key), the identity a sparse repair publication upserts on. Resolved where
    // the instance is built, off the table's own metadata, because that is where the flags
    // live: the sequencer metadata a WalWriter reads does not carry them, and the current
    // configuration cannot answer it either - a view CREATEd with the identity keeps it
    // however the switch moves afterwards. False for every view created without it, which
    // is every view today.
    private final boolean isDedupKeyed;
    // The non-timestamp half of that identity: the output column the table deduplicates
    // on, or LiveViewCheckpointOutputUniqueness.NO_KEY_COLUMN. A sparse publication has to
    // upsert on the same pair a repair proves unique, and "the table deduplicates" alone
    // does not name the column it deduplicates by.
    private final int dedupKeyColumnIndex;
    // Cancellation flag the refresh worker binds into its execution context's circuit
    // breaker for the duration of a cycle over this view. DROP and invalidation set it,
    // so a scan already inside the compiled cursor unwinds instead of running to
    // completion while the caller waits in fenceRefresh(). Terminal by construction -
    // both sources end the view's refreshing life - so nothing clears it.
    private final AtomicBoolean refreshCancelled = new AtomicBoolean(false);
    private final AtomicBoolean refreshLatch = new AtomicBoolean(false);
    // Highest base seqTxn a base-table notification asked this view to reach and did not drive it
    // to, because the notification's own refreshInstance call reported no work with the
    // refresh-retry backoff armed: either the backoff held the view back, or that call's turn
    // faulted, and armed the backoff, ahead of everything refreshInstance reports as work - in the
    // single-shot checkpoint restore, or while it compiled the view's query or read the base's
    // metadata - which leaves the notification's own seqTxn here. LONG_NULL when none is owed. The
    // notification is consumed either way, so this is what keeps it owed: the fallback scan drives
    // the view this far once the deadline passes, where it would otherwise stop at the base's
    // applied head. A turn that faults once it has started the drain, the seed sweep, a parked
    // repair, an owed window-state recovery or the lead flush reports work, even when the fault
    // strikes before the drain feeds its first row, so its notification leaves nothing here and
    // the view follows the applied head after the deadline. The target is owed one drive that
    // gets somewhere, as the notification was owed one drive: a cycle that reaches it retires it,
    // a turn that defers on the base's apply lag consumes it, and so does a scan turn it drove
    // that reported work without moving the view or arming the backoff. The view then follows the
    // applied head, as it does after any notification whose drive stopped short. A turn that
    // moves the view toward it keeps it for the next pass, and a faulting turn that arms the
    // backoff keeps it for the next deadline. Raised by the worker that dequeued the notification,
    // read and retired by whichever worker's scan owns the view, and retired under the refresh
    // latch on every other path, hence atomic. See retireRefreshRetryTarget.
    private final AtomicLong refreshRetryDeferredSeqTxn = new AtomicLong(Numbers.LONG_NULL);
    private final LiveViewStateReader stateReader = new LiveViewStateReader();
    // Cached compiled factory. Window functions carry per-row state, so refresh must
    // reuse the same factory across calls. Accessed only while the refresh latch is held.
    // Compiled anchor expression — evaluated per row against records shaped by the
    // live view's projected metadata (i.e. records emitted by WalSegmentRecordCursor).
    // Lazily built on first refresh after the live view's main SELECT has been
    // compiled. Consumed by anchorWindow's per-row resetPartition dispatch.
    private Function anchorFunction;
    // Built once from anchorFunction + the compiled SELECT's window functions. Drives the
    // per-row resetPartition dispatch when the LV has an anchored named WINDOW.
    private LiveViewWindow anchorWindow;
    // The view's SELECT compiled a second time, holding the window state a converging
    // out-of-order repair replays into so the primary's is never wiped. Built on the first
    // repair that can use it and freed with the primary factory, whose shape it mirrors.
    private LiveViewRepairRuntime repairRuntime;
    // Compiled full scan of the view's OWN table, and the copier that puts one of its rows
    // back into the view's WAL. A keyed repair publishes the segment's unaffected keys
    // from the view's stored output rather than from the base, and this is what reads it;
    // null until the first such repair compiles it. Freed with the view's other compiled
    // artifacts, because the copier's cache key is the view's WAL metadata version and a
    // recompile that changes the view's own schema moves it.
    private RecordCursorFactory storedRowScanFactory;
    private RecordToRowCopier storedRowCopier;
    private long storedRowCopierMetadataVersion = -1;
    // The last point at which the view's stored rows matched its base by construction: a seed
    // or a whole-range repair that read the base at baseMatchTruncateVersion and wrote every
    // row at and above baseMatchFloorTs from that read. Every stored row up there has come
    // since from that read or from a base commit the view consumed after it, so any base row
    // up there the view never consumed - an attached partition's - arrived through an ATTACH
    // PARTITION after it, which SeqTxnTracker.getPartitionAttachTruncateVersion() reports.
    // The open-segment keyed repairs prove their row arithmetic with a count that such rows
    // can balance; see LiveViewRefreshJob.isOpenSegmentStoredSuffixIntact. LONG_NULL until a
    // match lands: a view loaded at startup consumed its rows in an earlier process, where an
    // attach left no trace this process can read. Refresh worker only, under the refresh latch.
    private long baseMatchFloorTs = Numbers.LONG_NULL;
    private long baseMatchTruncateVersion = Numbers.LONG_NULL;
    // Wall-clock (micros) at which this view's current apply-lag wait began, and the field that
    // says the view is in one at all. The back-off floor below cannot say it: the floor ends
    // every APPLY_LAG_DEFER_BACKOFF_US whether or not the base has applied anything, so a view
    // waiting on a suspended base holds no floor between its retries. This is stamped on the
    // first deferral of an episode and left alone by the retries, so live_views() can report how
    // long the view has been unable to make progress rather than how long ago it last retried.
    // LONG_NULL when the view is not waiting; clearApplyLagDeferral() ends the episode on every
    // path that ends the wait - a cycle that drained, a turn that reached a real fault, an
    // invalidation and a drop. Volatile for the catalogue query thread that reads it.
    private volatile long applyLagDeferSinceUs = Numbers.LONG_NULL;
    // Base seqTxn the deferred cycle waited on when it armed applyLagDeferUntilUs. The pre-latch
    // guard clears the floor early once the base applies past this point, so a caught-up view
    // converges without waiting out the wall-clock floor (which a frozen clock never crosses).
    // LONG_NULL when unarmed; volatile and armed before applyLagDeferUntilUs so a guard that sees
    // the floor also sees a published target.
    private volatile long applyLagDeferTargetSeqTxn = Numbers.LONG_NULL;
    // Wall-clock (micros) floor before which the refresh worker skips this view after a
    // cooperative apply-lag deferral, bounding the re-drain rate so it does not hot-spin the
    // window recompute while the transient lag clears. LONG_NULL until armed;
    // recordRefreshSuccess clears it back to LONG_NULL after a cycle drains cleanly so a
    // recovered view stops taking the clock-read branch. Volatile because refreshInstance reads
    // it pre-latch (a best-effort throttle) while another refresh worker may be writing it under
    // the latch: the volatile publishes a coherent, untorn value. The field only ever holds
    // LONG_NULL or a near-future floor, so a stale read costs at most one extra re-drain or a
    // one-tick defer, never a permanently wrong skip.
    private volatile long applyLagDeferUntilUs = Numbers.LONG_NULL;
    // Wall-clock (micros) at which the refresh job last logged a failed read of the apply state of
    // the view's table at ERROR, LONG_NULL before the first, and the failed reads since then it
    // logged at debug only. See recordApplyStateReadFault.
    private long applyStateReadFaultLoggedUs = Numbers.LONG_NULL;
    private long applyStateReadFaultsUnlogged;
    // Cumulative count of in-order (forward-append) base rows dropped because their
    // timestamp fell below viewLowerBoundTimestamp. Surfaced via
    // live_views().below_lower_bound_count. Complements o3RejectedCount, which
    // counts the same drops on the O3 replay path, so the two never overlap: a
    // given commit is diverted to exactly one path. Bumped only on the refresh
    // worker at the in-order drain; volatile so the catalogue query thread reads a
    // current value. In-memory only - resets to 0 on restart (an observability
    // signal, not durable state). Non-zero means back-dated / pre-CREATE data is
    // being silently excluded by the boundary; an earlier START FROM avoids it.
    private volatile long belowLowerBoundCount;
    private RecordCursorFactory compiledFactory;
    private LiveViewCompiledPlan compiledPlan;
    // Cumulative count of coupled dedup-base refresh cycles that proved the base range
    // clean and took the cheap raw-WAL append path.
    // In-memory observability, reset to 0 on restart; bumped only on the refresh worker.
    // Volatile so a reader off the worker thread sees a current value.
    private volatile long dedupRawWalCleanCycles;
    private volatile boolean dropped;
    // Consecutive refresh-cycle failures since the last success. The flush retry
    // budget caps retries by both count (cairo.live.view.flush.retry.max) and elapsed
    // time (cairo.live.view.flush.retry.max.duration); on budget exhaustion the
    // refresh worker invalidates the view via the unified path. A failure whose
    // window state a recovery put back without moving the view is not counted here:
    // it only starts the streak clock (recordRecoveredRefreshFailure), so the elapsed
    // time alone bounds it. Mutated only on the refresh-worker thread; not volatile
    // because it isn't read elsewhere.
    private int flushRetryCount;
    // Wall-clock (micros) of the first failure in the current consecutive-failure
    // streak; Numbers.LONG_NULL when no streak is in progress. Same write-only
    // discipline as flushRetryCount.
    private long flushRetryStartUs = Numbers.LONG_NULL;
    // Snapshot-freeze gate, published only while startCheckpoint holds the refresh
    // latch and cleared by endCheckpoint. It marks the window in which
    // DatabaseCheckpointAgent is actually copying this LV's file set, which is
    // exactly the window waitForUnfrozen() parks for.
    private volatile boolean freezeInProgress;
    // Freeze intent, published BEFORE startCheckpoint waits for the refresh latch.
    // It stops refresh turns that have not started yet, so a continuously busy view
    // cannot starve the agent, but it deliberately does not gate waitForUnfrozen():
    // a thread parking on the intent would be waiting for a freeze that is itself
    // waiting for the latch, which is the three-way stall this split prevents.
    private volatile boolean freezePending;
    // One-shot latch for the advisory log the refresh worker emits the first time
    // a view drops in-order rows below viewLowerBoundTimestamp. Keeps the "dropping
    // sub-floor rows" hint to a single line per process rather than one per drain.
    // Touched only on the refresh-worker thread under the refresh latch, like
    // tierStale, so a plain field suffices.
    private boolean hasWarnedBelowLowerBoundDrop;
    // N=2 in-memory tier; lazily allocated on the
    // first refresh cycle after the LV's compiled factory + projected metadata
    // are known. Reads route through it via LiveViewRecordCursor; the refresh
    // worker drives the slow-path swap from
    // LiveViewRefreshJob. Null when no refresh has happened yet, or when the LV
    // was just constructed at startup.
    // Head-checkpoint metadata mirrored from the newest logical boundary the
    // versioned checkpoint timeline holds: the seal stamps it beside the root it
    // appends, and the restart restore stamps it from the root it selected. The
    // live_views() catalogue reads it off the worker thread.
    // <p>
    // The tuple is packed into one immutable long[] published via volatile
    // store so an off-worker reader always sees a consistent
    // (lvSeqTxn, maxTs, stateBytes) tuple; without the packing a reader
    // could observe a fresh lvSeqTxn paired with the prior maxTs.
    // baseSeqTxn is the base commit the durable head covers: WalPurgeJob holds
    // the base WAL purge floor at it so the (baseSeqTxn, applied] range restart
    // recovery replays survives until a later checkpoint advances past it.
    // Indexes: HEAD_CHECKPOINT_LV_SEQ_TXN / _MAX_TS / _STATE_BYTES /
    // _BASE_SEQ_TXN.
    private volatile long[] headCheckpoint = EMPTY_HEAD_CHECKPOINT;
    // Base-WAL retention floor of the durable versioned checkpoint timeline:
    // the minimum normalizedBaseSeqTxn required by either valid A/B slot.
    // Published to this volatile mirror only after the superblock commit point,
    // and adopted from bounded timeline validation at startup. Recovery and
    // repair owners lower the floor for their pins before exposing them. The WAL
    // purge job min-combines it with the head arm. LONG_NULL means no usable
    // timeline generation currently requires WAL.
    private volatile long checkpointTimelineWalPurgeFloor = Numbers.LONG_NULL;
    // Live data segments the last lifecycle reconciliation's purge sweep counted,
    // and the bytes of retired segments - data and metadata alike - that sweep
    // could not yet unlink. Both come from the ordered catalogue walk purge
    // already makes, which runs at startup and at a retrying publication rather
    // than per seal, so they carry the last sweep's verdict rather than a live
    // figure. Surfaced via live_views().checkpoint_data_segment_count /
    // checkpoint_obsolete_segment_bytes. LONG_NULL until a sweep has run: a view
    // whose timeline holds no valid generation has no catalogue to report on,
    // which zeroes would misreport as "swept, found nothing".
    private volatile long checkpointDataSegmentCount = Numbers.LONG_NULL;
    private volatile long checkpointObsoleteSegmentBytes = Numbers.LONG_NULL;
    // Metadata pages the last timeline point lookup descended through - the
    // tree's height at that root. Numbers.LONG_NULL until a lookup runs. Surfaced
    // via live_views().checkpoint_last_lookup_depth, where the property worth
    // watching is that it tracks log(checkpoint count), not the count itself.
    private volatile long checkpointLastLookupDepth = Numbers.LONG_NULL;
    // Which of the two halves of a scoped, keyed repair this view's SQL admits, as
    // LiveViewSegmentRepairEnvelope GATE_* codes: whether a correction in a closed anchor
    // segment can be repaired over that segment alone, and whether that repair's replay
    // could follow the affected keys' rows rather than the whole segment. Both are
    // properties of the compiled SELECT, and they exist so a view that would never take
    // the cheaper route is legible before a late row reaches it. The refresh worker
    // settles them when it compiles the factory; volatile for the catalogue thread.
    // GATE_UNKNOWN until then.
    private volatile int segmentScopeGate = LiveViewSegmentRepairEnvelope.GATE_UNKNOWN;
    private volatile int keyedScanGate = LiveViewSegmentRepairEnvelope.GATE_UNKNOWN;
    // Bounds of the localized repair currently suspended across refresh turns:
    // {inProgress, C, L, H}. Packed into one immutable long[] published by
    // volatile store so the catalogue never pairs one repair's floor with
    // another's high bound. An EOF-tagged H stores LONG_NULL - the bound is not a
    // timestamp - as does every field of a view with no repair in flight.
    // Indexes: CHECKPOINT_REPAIR_IN_PROGRESS / _CORRECTION_TS / _LOW_TS /
    // _HIGH_TS.
    private volatile long[] checkpointRepair = EMPTY_CHECKPOINT_REPAIR;
    // Dependency plans the compiler granted this view's window functions, as a
    // REPAIR_PLAN_* bit mask. REPAIR_PLAN_NONE when the RANGE, ROWS and anchor plans
    // do not between them cover every function - such a view rebuilds its whole
    // history for every out-of-order row below the head, which is the latency cliff
    // live_views().checkpoint_repair_plan exists to make legible. The mask is a
    // property of the compiled SELECT, not of any one repair: it names the bounds a
    // localized repair would union, and the refresh-time gates (a ROWS plan over a
    // dedup base, a view with no snapshot capability) can still deny it. The refresh
    // worker settles it when it compiles the factory; volatile for the catalogue
    // thread. REPAIR_PLAN_UNKNOWN until then.
    private volatile int checkpointRepairDependencyPlans = REPAIR_PLAN_UNKNOWN;
    // Lifetime counts over the localized repair path: repairs that failed to
    // publish a splice (each one retires the timeline and rebuilds), repairs that
    // resumed a suspended session in a later refresh turn, roots re-versioned by
    // published splices, and the metadata plus data bytes those splices wrote.
    // Bumped only on the refresh worker; volatile for the catalogue thread.
    // In-memory only - they reset on restart, like the o3_* counters.
    private volatile long checkpointRepairFailures;
    private volatile long checkpointRepairNewBytes;
    // Assertion-only bookkeeping that pins the publication order checkpointRepairOutcome
    // below depends on: how many times an o3_* repair counter has been bumped, and the
    // value that counter carried when the last publishCheckpointRepairOutcome() ran. Both
    // move only from inside an assert expression - armCheckpointRepairPublish() and
    // hasCheckpointRepairPublishArming() - so under -da neither is ever written and the
    // class behaves exactly as it would without them. Volatile for the same reason
    // checkpointRepairPlannedOutcome is: successive repairs of one view can land on
    // different refresh workers, and a stale read here would fail an assertion that
    // guards nothing the reader can see. Nothing outside an assert reads them.
    private volatile long checkpointRepairO3BumpEpoch;
    private volatile long checkpointRepairO3BumpEpochAtPublish;
    // What this view's last out-of-order repair actually did: the
    // LiveViewCheckpointRepairPlan DISPOSITION_* code in the high 32 bits and the
    // DENIAL_* code naming why it read more than a localized rebuild would in the low
    // 32. Packed into one volatile long so the catalogue never pairs one repair's
    // disposition with another's reason. Zero (no disposition, nothing denied) until
    // the view runs its first repair. In-memory only - it resets on restart, like the
    // counters above.
    // The refresh worker writes it through publishCheckpointRepairOutcome() at replay
    // completion, after the o3_* row counters have been bumped, and never at planning
    // time: the counters are what the replay cost, so a disposition published ahead of
    // them would name an executor whose rows no counter carries yet. That pairing is
    // what an operator reads the two columns together for, and a parked repair holds
    // planning and completion whole refresh turns apart.
    private volatile long checkpointRepairOutcome;
    // The outcome the current repair's planning settled on, waiting for that repair's
    // replay to finish and hand it to checkpointRepairOutcome above. Same packing.
    // Written and read only by the refresh worker holding this view's refresh latch, but
    // volatile all the same: successive repairs of one view can land on different
    // workers, and a plain long is neither guaranteed visible across them nor guaranteed
    // to be read whole.
    private volatile long checkpointRepairPlannedOutcome;
    private volatile long checkpointRepairResumes;
    private volatile long checkpointRepairRootsVersioned;
    // Seals this view has refused because the rows it emitted and the rows its
    // table holds disagreed. Every timeline root carries lvRowsTotal as its
    // cumulative lvRowPosition, so a counter that has drifted from the durable
    // output writes a ladder no reader can detect and a restart can only fail on.
    // The seal that finds the drift re-seats the counter, retires the timeline and
    // bumps this. Bumped only on the refresh worker; volatile for the catalogue
    // thread. In-memory only - it resets on restart, like the counters above.
    private volatile long checkpointRowCountMismatches;
    // Cadence seals this view has failed, counted for the whole process lifetime
    // rather than per streak. A permanently failing seal is otherwise invisible:
    // the refresh job swallows the fault, the view keeps serving correct results,
    // and nothing else in live_views() moves. Bumped only on the refresh worker;
    // volatile for the catalogue thread. In-memory only - it resets on restart,
    // like the counters above.
    private volatile long checkpointSealFailures;
    // Shape of the newest published timeline generation, mirrored off the
    // superblock by whichever seam last committed or adopted one: a cadence seal,
    // a repair splice, or startup reconciliation. Packed into one immutable
    // long[] published by volatile store, like headCheckpoint, so a catalogue
    // reader cannot pair a fresh generation number with the previous
    // generation's byte totals. Reset to the empty tuple when a repair retires
    // the timeline, because no generation then exists to describe.
    // Indexes: CHECKPOINT_TIMELINE_GENERATION / _ENTRIES /
    // _NORMALIZED_BASE_SEQ_TXN / _LOGICAL_BYTES / _PHYSICAL_BYTES /
    // _ROW_POSITION_DELTA_BYTES / _OLDEST_RETAINED_GENERATION /
    // _LAST_WRITE_NEW_BYTES.
    private volatile long[] checkpointTimeline = EMPTY_CHECKPOINT_TIMELINE;
    // Elapsed wall-clock (micros) of the most recent restart restore from the
    // checkpoint timeline (select a root, restore its state, replay-to-applied).
    // Numbers.LONG_NULL until a restore runs, which is single-shot per LV
    // lifetime, so it stays NULL for a view that never restored. Mutated only on
    // the refresh worker under the refresh latch; volatile for the catalogue
    // thread. Surfaced via live_views().checkpoint_last_restore_micros.
    private volatile long headCheckpointRestoreMicros = Numbers.LONG_NULL;
    // The logical timeline root the current head mirrors: its {@code checkpointId},
    // and the compiled window factory whose live maps and rings produced it. Both
    // are refresh-worker-only (the catalogue never reads them), so neither is
    // volatile. {@link #setHeadCheckpoint} clears the pair on every head
    // transition and {@link #setHeadCheckpointRoot} re-stamps it, so a head that
    // mirrors no root - a splice, which appends none, or the placeholder startup
    // stamps from the superblock alone - carries LONG_NULL / null and proves
    // nothing. Only the O3 resume's runtime-anchor reuse reads them: it needs the
    // anchor it selected to BE this root, and the runtime that holds that root's
    // state to still be the one that sealed it.
    private long headCheckpointRootId = Numbers.LONG_NULL;
    private RecordCursorFactory headCheckpointRootWindowFactory;
    // Per-view timing model for open-segment executor selection. It follows the
    // instance lifetime so unrelated views and replaced compiled runtimes never share
    // learned state width or scan rates.
    private final LiveViewCheckpointOpenSegmentCost openSegmentRepairCost = new LiveViewCheckpointOpenSegmentCost();
    // Elapsed wall-clock (micros) of the most recent head-checkpoint write
    // (maybeWriteHeadCheckpoint: freeze the function state, append a logical
    // root, publish the timeline generation). Numbers.LONG_NULL until the first
    // root is sealed. Mutated only on the refresh worker under the refresh
    // latch; volatile for the catalogue thread. Surfaced via
    // live_views().checkpoint_last_write_micros.
    private volatile long headCheckpointWriteMicros = Numbers.LONG_NULL;
    private volatile LiveViewInMemoryTier inMemoryTier;
    private volatile boolean isClosed;
    // Per-view tracker for the persistent per-partition state: the anchor map (owned by
    // anchorWindow) and each anchored function's partition map (owned by compiledFactory).
    // That state outlives the cycle that built it, so the tracker's lifetime is the cached
    // state, not one refresh attempt. Acquired when the anchor window is built, released by
    // freeCachedRefreshState(). Null when the view has no anchored window; a limit of 0
    // (the default) accounts but never throws. Mutated only under the refresh latch.
    private MemoryTracker memoryTracker;
    // Restart-restore single-shot flag. The refresh worker flips it true on
    // the first cycle after CREATE / restart, regardless of whether a usable
    // timeline root was found - one attempt is the contract, no retries. Mutated only
    // under the refresh latch; volatile so the catalogue thread can read
    // the latest value without additional synchronisation.
    private volatile boolean checkpointRestoreAttempted;
    // Recovery route and selected root. Mutated under the refresh latch; volatile
    // for cross-thread observation.
    private volatile int checkpointRestoreRoute = LiveViewCheckpointRecoveryPhase.ROUTE_NONE;
    private volatile long checkpointRestoreCheckpointId = Numbers.LONG_NULL;
    private volatile long checkpointRestoreGeneration = Numbers.LONG_NULL;
    // Why this view's recovery stopped rather than finished, or why it has not
    // finished yet, as a LiveViewCheckpointRecoveryPhase constant, and the operator
    // text that goes with it. Derived rather than persisted: the catalogue load
    // re-reads the superblock on every restart and reaches the same format
    // disposition, and the restart's own recovery re-reaches a refused rebuild, so a
    // blocked view stays blocked without a marker of its own. A format block is
    // written on the catalogue thread, before the refresh worker has seen the
    // instance and before any repair could be parked on it; a rebuild block, and a
    // rebuild deferral with its clearing, by the refresh worker under the refresh
    // latch. Volatile because every other reader - the WAL purge job, live_views() -
    // is another thread.
    private volatile int checkpointRecoveryPhase = LiveViewCheckpointRecoveryPhase.NONE;
    private volatile String checkpointRecoveryReason;
    // Wall-clock (micros) before which the refresh worker skips re-probing a
    // COMPILE_BLOCKED view. LONG_NULL when the view is not compile-blocked.
    private volatile long compileBlockedRetryNotBeforeUs = Numbers.LONG_NULL;
    // Whether the view still owes the rebuild from its base table that an older checkpoint
    // format asks for, and the operator text live_views() reports while it does. A flag
    // rather than a phase: the phase is one field that a rebuild deferral overwrites and
    // clears, and a view deferring its upgrade rebuild on apply lag still owes it. Derived
    // rather than persisted, like a format block: the catalogue load sets it from the older
    // superblock on every restart, and the refresh worker clears it, under the refresh latch,
    // once the retire has removed that superblock. The reason goes down before the flag, so
    // a reader that sees the flag sees its reason. Volatile for live_views().
    private volatile boolean isCheckpointUpgradeRebuildPending;
    private volatile String checkpointUpgradeRebuildReason;
    // Whether a retire of this view's checkpoint timeline ran and left _timeline on disk, or could
    // not tell whether it did: the unlink failed, or the check after it, so the generation the file
    // names is one this process retired. While it stands no read binds that generation and no write
    // builds on it, and the next seal retries the retire first. Set by the retire that finds
    // _timeline after the unlink, or cannot check, cleared by the one that finds it gone. Mutated
    // and read only on the refresh-worker thread under the refresh latch, whose CAS publishes it
    // from one turn to the next; not volatile. In-memory only: a restart meets the repair marker the
    // retire keeps beside the file instead.
    private boolean isCheckpointTimelineRetirePending;
    // Lifetime counts of the two destructive events a restart witness has to rule
    // out: applied-base rebuilds this instance started (one per restart at most
    // today, since the restore attempt is single-shot) and whole-timeline
    // retirements it ran, from the restart rebuild or from any later out-of-order
    // repair that could splice nothing. A restart that restored off published roots
    // leaves both at zero until something else retires the ladder. Bumped only on
    // the refresh worker; volatile for the catalogue thread. In-memory only - they
    // reset on restart, like the counters above.
    private volatile long checkpointRebuildAttempts;
    private volatile long checkpointTimelineResets;
    // Lifetime count of restores from the checkpoint timeline this instance ran while
    // refreshing, rather than at restart: a base schema change or a mid-drain failure lost
    // the accumulators, and the refresh worker put them back from the view's own newest
    // root and the base WAL above it instead of rebuilding the view's output from the
    // applied base. The restart route above does not move for one. Bumped only on the
    // refresh worker, by the branch that finished the restore; volatile for the reader
    // that samples it. In-memory only, like the counters above.
    private volatile long checkpointRuntimeRestores;
    // What every publication this instance made walked, summed. Only a difference between two
    // readings means anything. Written on the refresh worker and read by tests on the thread
    // that drives it. In-memory only, like the counters above.
    private final LiveViewCheckpointCaptureLedger checkpointCaptureLedger = new LiveViewCheckpointCaptureLedger();
    // Wall-clock (micros) of the most recent head-checkpoint seal. Numbers.LONG_NULL
    // until the first cycle that seals a root. The refresh worker compares
    // (nowUs - lastCheckpointWrittenUs) against
    // cairo.live.view.checkpoint.max.duration to decide whether the duration
    // trigger has fired this cycle. Mirrored as volatile because the catalogue
    // may surface it via live_views() later.
    private volatile long lastCheckpointWrittenUs = Numbers.LONG_NULL;
    // Per-view duration cadence learned from out-of-order arrivals. The latest
    // correction depth is halved so a similarly late next row has a complete
    // checkpoint interval below it rather than landing on the newest boundary.
    // Only an eligible view tightens: it has an ANCHOR window and every stateful
    // window function is anchorable, so a seal images just the keys a correction
    // touched. Such a view floors at max(FLUSH EVERY, 1 minute); every other view
    // keeps the configured cadence, since its seal images its whole key map and
    // keeps a root for the life of the history epoch (see
    // recordAdaptiveCheckpointCorrection). Tightening is immediate; upward
    // relaxation is capped at 25% per step so one deep correction cannot abruptly
    // discard a cadence that recent shallow corrections proved useful. Two inputs
    // relax it: a shallower correction sample, and each seal that a real write
    // stamped (relaxAdaptiveCheckpointCadenceOnSeal) - without the latter, one late
    // row would pin the tightened cadence for the life of the process. All three
    // fields are in-memory observability and reset on restart. Mutated by the
    // refresh worker under the refresh latch; volatile for live_views().
    private volatile long adaptiveCheckpointCorrectionCount;
    private volatile long adaptiveCheckpointDurationMicros = Numbers.LONG_NULL;
    private volatile long adaptiveCheckpointLastCorrectionDepthMicros = Numbers.LONG_NULL;
    // The configured ceiling the last correction learned against, so the per-seal
    // relaxation knows where to stop. LONG_NULL until the first correction, which
    // is also when adaptiveCheckpointDurationMicros stops being LONG_NULL. Not
    // surfaced by live_views(), and only the refresh worker touches it.
    private long adaptiveCheckpointCeilingMicros = Numbers.LONG_NULL;
    // Set by a correction and consumed by the next seal, which is the seal that
    // correction's own O3 repair forces. That first seal is what the tightening
    // asked for, so it relaxes nothing; every later seal without a fresh
    // correction pays one step. See relaxAdaptiveCheckpointCadenceOnSeal().
    private boolean hasAdaptiveCheckpointCorrectionSinceSeal;
    // Wall-clock (micros) of the most recent successful LV WAL commit. Used by
    // LiveViewRefreshJob to enforce FLUSH EVERY: a refresh that arrives within
    // flushEveryMicros of the previous commit is skipped, so high-rate base
    // ingestion produces batched commits at FLUSH EVERY cadence rather than one
    // commit per base notification.
    private volatile long lastFlushTimeUs = Numbers.LONG_NULL;
    // Maximum base-row timestamp the refresh worker has observed so far, across
    // every cycle since startup or the last restore. Updated row-by-row by the
    // anchor-dispatch cursor. The refresh worker compares each incoming WAL
    // commit's min ts against this to detect out-of-order arrivals: a row with
    // ts strictly less than latestSeenTs means the commit needs the O3 replay
    // path instead of the append-only steady-state path.
    // <p>
    // Reset to {@link Numbers#LONG_NULL} on construction (a fresh LV has seen
    // no rows yet). On restart-restore, the value re-derives naturally from the
    // first post-restore commit; we deliberately don't persist this in
    // {@code _lv.s} because (a) the newest root's maxTimestamp already plays the
    // gating role for O3 detection and (b) trailing this in {@code _lv.s} would
    // add a write per commit.
    private volatile long latestSeenTs = Numbers.LONG_NULL;
    // Lowest designated timestamp the runtime has consumed since the current head
    // checkpoint was sealed, or Long.MAX_VALUE when it has consumed none. The
    // checkpoint seal needs it to prove the batch behind it sits strictly above
    // the head boundary; only then may a bounded-frame function carry the head
    // root's chunk pages forward instead of encoding its whole frame again.
    // Written by the refresh worker alone, off the same per-row call that
    // maintains latestSeenTs, and reset by setHeadCheckpoint.
    private long minSeenTsSinceCheckpoint = Long.MAX_VALUE;
    // Lead eligibility (cached, schema-derived). True when every output column is a
    // type the in-mem tier can store (see LiveViewInMemoryBuffer.isColumnTypeSupported:
    // fixed-width, SYMBOL via eager interning, and the variable-length STRING / BINARY /
    // VARCHAR / ARRAY types) and the output carries a designated timestamp, so the tier
    // can hold an un-flushed lead the refresh worker serves ahead of disk. False keeps
    // the tier a strict subset of disk - an output column of a type the tier does not
    // store (a non-persisted type such as INTERVAL). Computed once on the first refresh cycle after the
    // compiled factory is ready, then cached. Volatile so the catalogue thread can read
    // it without extra synchronisation; mutated only under the refresh latch.
    private volatile boolean leadEligible;
    private volatile boolean leadEligibilityComputed;
    // In-RAM lead row count: the number of output rows refreshed into the in-mem
    // tier but not yet flushed to the LV's on-disk table. Grows with each refresh
    // tick, reset to 0 at flush. Stamped onto the published slot so reads can serve
    // the lead on top of disk (size() = disk.size() + leadRowCount). In-RAM only
    // (recovered by replaying base WAL forward on restart); mutated under the
    // refresh latch only, like the other refresh-worker-only fields.
    private long leadRowCount;
    // Live-view's own table token. Populated at construction. Not final: a replica can register a
    // downloaded view under a pending temp name and rename it to the real one later (see
    // updateToken). Volatile so every reader sees the published token rather than a stale name
    // that verifyTableToken would reject.
    private volatile TableToken liveViewToken;
    // Cumulative count of base rows the in-order drain physically visited while skipping the
    // sub-floor prefix through TimestampLowerBoundCursor. A wholly sub-floor commit is dropped
    // in O(1) (its max ts is below the boundary) without visiting any row, so this stays 0 for
    // it; a straddling commit contributes only its sub-floor prefix length. Diagnostic hook that
    // lets a test prove the O(1) skip: it counts row VISITS, unlike below_lower_bound_count which
    // counts row DROPS. Bumped only on the refresh worker at the in-order drain; volatile so a
    // reader off the worker thread sees a current value. In-memory only - resets to 0 on restart.
    private volatile long lowerBoundRowsScanned;
    // Cumulative count of live-view rows produced over the LV's lifetime,
    // matching the effective lvRowPosition of the newest logical checkpoint.
    // Initialised to 0 on construction. The restart restore and the O3 resume
    // replay stamp this from the restored root after a successful restore;
    // every subsequent {@link #addLvRowsTotal(long)} bumps it so writes and
    // restores stay aligned. Mutated under the refresh latch only.
    private long lvRowsTotal;
    // Cumulative count of live-view rows re-emitted by boundary-rebuild O3 replays
    // (o3HeadMissReplay - the full recompute from viewLowerBoundTimestamp). Surfaced
    // via live_views().o3_boundary_replay_rows; the residual-fallback counterpart to
    // o3ResumeReplayRows. This path is unbounded (O(view age)), so a growing value
    // flags late rows the timeline holds no boundary below - the case the resume
    // path cannot bound. Bumped only on the refresh-worker thread at replay
    // completion; volatile so the catalogue query thread reads a current value.
    // In-memory only - resets to 0 on restart (an observability signal, not durable
    // state). Disjoint from o3ResumeReplayRows: a given O3 replay bumps exactly one.
    private volatile long o3BoundaryReplayRows;
    // Cumulative count of late O3 rows rejected because their timestamp fell below
    // viewLowerBoundTimestamp. Surfaced via live_views().o3_rejected_count. Bumped
    // only on the refresh-worker thread at the O3-detection step; volatile so the
    // catalogue query thread reads a current value. In-memory only - it resets to
    // 0 on restart (an observability signal, not durable state). Rows can only land
    // below the bound via the O3 path: in-WAL order guarantees
    // ts >= latestSeenTs >= viewLowerBoundTimestamp.
    private volatile long o3RejectedCount;
    // Cumulative count of base rows the O3 replay paths (replayFromAnchor resume
    // and o3HeadMissReplay boundary rebuild) SCANNED - every base row the source
    // cursor pulled, including rows a WHERE filter dropped. Distinct from the
    // emit counters o3ResumeReplayRows / o3BoundaryReplayRows, which count only
    // rows re-emitted: with a filter, scan exceeds emit by the dropped rows; with
    // no filter the two are equal. The baseline scan-cost signal the localized O3
    // repair is designed to bound to [L, H). Bumped only on the refresh-worker
    // thread at replay completion; volatile so the catalogue query thread reads a
    // current value. In-memory only - resets to 0 on restart. Surfaced via
    // live_views().o3_replay_scan_rows.
    private volatile long o3ReplayScanRows;
    // Cumulative count of open-segment checkpoint resumes whose replay followed
    // only the correction's indexed key domain. This is the steady-state keyed
    // route: a growing value means the checkpoint ladder is supplying a usable
    // root below the correction. Bumped only on the refresh-worker thread;
    // volatile for live_views(). In-memory only - resets to 0 on restart.
    private volatile long o3OpenSegmentKeyedResumeCount;
    // Cumulative count of localized open-segment head misses replayed cold by key
    // from the active anchor segment's origin. This is the bootstrap/fallback
    // counterpart to o3OpenSegmentKeyedResumeCount: it should stop growing once
    // repairs preserve usable roots above the segment origin. Bumped only on the
    // refresh-worker thread; volatile for live_views(). In-memory only - resets
    // to 0 on restart.
    private volatile long o3OpenSegmentColdKeyedReplayCount;
    // Cumulative count of out-of-order repairs that rebuilt the view from its START FROM
    // boundary over a base that had lost rows the view keeps (TTL, DROP or DETACH PARTITION,
    // TRUNCATE): each recomputed the values those rows fed from the rows the base still holds,
    // and may have changed values the view had already published. Bumped only on the
    // refresh-worker thread; volatile for live_views().
    // In-memory only - resets to 0 on restart.
    private volatile long o3LostRowsRebuildCount;
    // Cumulative count of live-view rows re-emitted by bounded resume-from-anchor O3
    // replays (replayFromAnchor - the tail re-evaluation above the newest logical
    // boundary strictly below the change). Surfaced via
    // live_views().o3_resume_replay_rows; this is "the win" - the replay stays bounded
    // to the tail above the anchor rather than recomputing the whole view. Bumped only
    // on the refresh-worker thread at replay completion; volatile so the catalogue
    // query thread reads a current value. In-memory only - resets to 0 on restart (an
    // observability signal, not durable state). Disjoint from o3BoundaryReplayRows.
    private volatile long o3ResumeReplayRows;
    // Reason string the refresh worker stashes here when a head-restore step
    // surfaces a "version too old" function snapshot. The worker holds the
    // refresh latch when populating this field; the same worker drains it
    // (consumes and clears) after releasing the latch and runs
    // engine.invalidateLiveView. The two-step is to avoid a deadlock: the
    // invalidate path parks on the instance monitor when a checkpoint freeze
    // is active, and the agent's startCheckpoint cannot complete its latch
    // handshake while the worker holds the refresh latch.
    private String pendingInvalidationReason;
    // LV-WRITER space, not base space: the live-view writer's own seqTxn of an
    // out-of-order repair's REPLACE_RANGE block that committed but whose inline
    // apply did not land. LONG_NULL when nothing is outstanding. Refresh is blocked
    // behind reconciliation until such a replacement is known applied or not
    // applied: the repair's own bookkeeping (lvRowsTotal, every repaired root's
    // lvRowPosition, the suffix range-add) reads the materialised table, so a turn
    // that runs over an unapplied replacement derives its coordinates from a table
    // that does not hold the output. In-RAM only - a restart reconciles the same
    // window through LiveViewRefreshJob.reconcileAppliedFloorAfterRestart. Mutated
    // and read under the refresh latch.
    private long pendingReplacementLvSeqTxn = Numbers.LONG_NULL;
    // BASE space: the highest pinned base seqTxn of a repair whose replacement deferred
    // on an unapplied apply, LONG_NULL before any did. The replacement holds the output
    // of every base commit up to here while the consumed watermark stays below, so once
    // it lands the drain that repeats the repair re-reads commits whose rows the table
    // already holds. Up to this seqTxn a commit whose rows tie the runtime frontier is
    // one of those, not new output to append. Only ever raised: the drain never reads at
    // or below the consumed watermark, so a value it has passed decides nothing. In-RAM
    // only - a restart clamps the watermark over the applied block instead (see
    // pendingReplacementLvSeqTxn). Mutated and read under the refresh latch.
    private long deferredRepairPinnedSeqTxn = Numbers.LONG_NULL;
    // What the refreshes keep beside the un-flushed lead to protect rows readers have seen.
    private final LiveViewLeadState leadState = new LiveViewLeadState(this);
    // Lifetime count of refresh cycles that threw, incremented once per entry into
    // LiveViewRefreshJob.handleRefreshFailure. Unlike flushRetryCount this is never reset, because
    // most refresh faults are invisible after the fact: the job self-heals a mid-drain fault by
    // restoring the window from its checkpoint timeline, or recomputing it from the applied base,
    // and the turn that then gets past the fault calls recordRefreshSuccess(), which zeroes
    // flushRetryCount, so a view that faulted and recovered its way back to the right answer is
    // indistinguishable from one that never faulted. Tests that mean to assert the incremental
    // path was actually exercised (rather than silently falling back to a recovery) assert this is
    // zero. Written under the refresh latch, read from test threads.
    private volatile long refreshFaultCount;
    // Consecutive faulting turns the refresh-retry backoff has paced since the last successful
    // cycle; it sizes the next wait (see armRefreshRetryBackoff). Stops growing once the wait
    // reaches its cap. Mutated only under the refresh latch, whose CAS publishes it to the next
    // holder, so not volatile.
    private int refreshRetryBackoffStreak;
    // Wall-clock (micros) before which no refresh worker re-drives this view after a faulting
    // turn that armed it (LiveViewRefreshJob.handleRefreshFailure says which faults do).
    // LONG_NULL until such a turn arms it, and again once the next successful cycle, a drop or an
    // invalidation clears it; a deadline that has passed stays set until then and holds nothing
    // back. Armed by the turn that faulted and cleared under the refresh latch. Volatile because
    // refreshInstance reads it pre-latch as well, on whichever worker the scan or a base-table
    // notification brings the view to; the under-latch re-read is the authoritative one.
    private volatile long refreshRetryNotBeforeUs = Numbers.LONG_NULL;
    // In-RAM refresh cursor: the highest base seqTxn whose rows have been refreshed
    // into the in-mem tier (the lead), which leads the flushed/applied point
    // ({@link #getLastProcessedSeqTxn()}) by the un-flushed lead. The refresh worker
    // drains base WAL from this point each tick; flush advances the applied point up
    // to it. In-RAM only (not persisted): on restart it re-initialises to the applied
    // point and drain-forward rebuilds the lead. LONG_NULL means "not initialised
    // yet" -> {@link #getRefreshedUpToSeqTxn()} falls back to the applied point.
    // Mutated under the refresh latch only, but WalPurgeJob reads it off-latch to
    // compute the base WAL purge floor, so it must be volatile: a stale read there
    // only over-retains base WAL (the value is monotone and min-combined with the
    // flushed point), never under-retains, but the visibility must not rely on the
    // latch a purge run never takes.
    private volatile long refreshedUpToSeqTxn = Numbers.LONG_NULL;
    // Live-view-row count applied since the most recent head-checkpoint commit.
    // The refresh worker compares this against cairo.live.view.checkpoint.rows
    // each cycle to decide whether the row-count trigger has fired. Mutated
    // only on the refresh-worker thread under the refresh latch; not volatile
    // because no other thread reads it.
    private long rowsSinceLastCheckpointWritten;
    // The checkpoint cadence's own clock and row count, which only a cadence root resets. A root
    // a seal writes is a cadence root when no cadence root was written since the process started
    // or the timeline retired, when cairo.live.view.checkpoint.rows window rows went through since
    // the last one, or when the duration cadence elapsed since it; any other root is a repair
    // root, written only because a repair owed a root at its frontier. The head's counters above
    // reset at every head transition, a truncate's clear included, so they cannot say what the
    // cadence called for. Mutated only on the refresh-worker thread under the refresh latch; not
    // volatile because no other thread reads them.
    private long lastCadenceRootWrittenUs = Numbers.LONG_NULL;
    private long rowsSinceLastCadenceRoot;
    // Ids of the repair roots among the timeline's two newest roots, ascending. The store writer
    // removes the second-newest root when it is one of them, so a stream of repairs keeps the
    // cadence roots plus the two newest. In-memory only: a restart forgets them, and the roots
    // they named stay as ordinary roots. Mutated only on the refresh-worker thread under the
    // refresh latch.
    private final LongList checkpointRepairRootIds = new LongList(2);
    // Wall-clock (micros) the seal's writes stay held until, armed at the failure that
    // exhausts the streak's budget and at each one after it. The first cooldown is a pause
    // over the intact timeline, which a transient fault does not outlast; the ones after it
    // stand over the timeline the failure after the pause retired. A deterministically
    // failing seal - a ring that outgrew the state-page reference ceiling, a wedged
    // superblock, a full disk - re-streams the whole ring on every cadence tick and throws
    // at the same point every time, so retrying at the cadence burns the encode for nothing.
    // LONG_NULL when no cooldown is armed. Mutated only on the refresh-worker thread under
    // the refresh latch; not volatile because no other thread reads it.
    private long sealCooldownUntilUs = Numbers.LONG_NULL;
    // Consecutive failed seals and head checkpoint publications, reset by the next one that
    // writes. Drives the budget that decides when to pause and when to release the WAL purge
    // floor arms, and the exponent of the cooldown backoff above. Mutated only on the
    // refresh-worker thread under the refresh latch; not volatile because no other thread
    // reads it.
    private int sealFailureStreak;
    // Checkpoint seals completed since the last compaction pass, i.e. the cadence
    // cairo.live.view.checkpoint.compaction.interval is actually expressed in. Counting
    // seals rather than testing a base seqTxn modulo matters: the base seqTxn advances on
    // its own schedule, and the compaction hook is only reached past the seal cadence gate,
    // so under a steady ingest rate every seal lands on a near-constant stride and a modulo
    // test degenerates into "every seal" or "never" depending on an arbitrary phase offset.
    // Mutated only on the refresh-worker thread under the refresh latch; not volatile
    // because no other thread reads it.
    private long sealsSinceCompaction;
    // Checkpoint seals completed since the last purge sweep, i.e. the cadence
    // cairo.live.view.checkpoint.purge.interval is expressed in. Counted separately from
    // sealsSinceCompaction because the two cadences are configured independently, and for
    // the same reason that one counts seals rather than testing a base seqTxn modulo.
    // Mutated only on the refresh-worker thread under the refresh latch; not volatile
    // because no other thread reads it.
    private long sealsSincePurge;
    // Base-table reader pinned across the whole multi-turn seed sweep so every
    // turn reads one stable MVCC snapshot. Without it, re-opening the base at the
    // latest applied seqTxn each turn would let an out-of-order base commit land a
    // row below the last row the sweep fed between turns, which the next turn,
    // re-opening at that row, never reads (see setSeedPosition). Borrowed (not
    // detached) so any thread can release it via close(); held from the first sweep
    // turn until the sweep completes or the view is dropped/invalidated/closed.
    // Null when no sweep is in flight. Accessed under the refresh latch (and the latch-guarded
    // free hooks / shutdown).
    private TableReader seedBaseReader;
    // Base data-cursor row offset the newest seed boundary was sealed at, or
    // Numbers.LONG_NULL when the sweep has sealed none. Drives the seed
    // checkpoint cadence (the delta since this offset) and, after a restart,
    // starts out at the offset the restored root's generation carries.
    // Volatile so the catalogue thread can read it; mutated under the refresh
    // latch.
    private volatile long seedCheckpointDataOffset = Numbers.LONG_NULL;
    // Designated timestamp of the newest seed boundary, or Numbers.LONG_NULL
    // when the sweep has sealed none. The timeline is keyed on
    // (maxTimestamp, checkpointId) and refuses a boundary at or below its head,
    // so a turn whose batch does not carry the sweep past this timestamp seals
    // nothing. Volatile alongside the offset it pairs with; mutated under the
    // refresh latch.
    private volatile long seedCheckpointMaxTs = Numbers.LONG_NULL;
    // In-memory count of base data-cursor rows the seed sweep has consumed
    // so far, which a seed checkpoint records as the root's base cursor offset.
    // Persists in memory across in-process turns (window state persists with it).
    // After a restart, or any re-arm of the resume, the resume places the sweep on
    // the pinned snapshot by content, from the timeline's newest root, before the
    // next turn feeds a row (see LiveViewSeedResumePlan). Numbers.LONG_NULL until
    // then; 0 means "swept nothing yet". Mutated under the refresh latch only.
    private long seedDataOffset = Numbers.LONG_NULL;
    // Where the seed sweep's next turn re-opens the pinned snapshot: the designated
    // timestamp of the last row the sweep fed, or Numbers.LONG_NULL when it has fed
    // none and the turn opens the snapshot at the view's lower bound. Set together
    // with seedDataOffset (see setSeedPosition). Mutated under the refresh latch only.
    private long seedLastFedTs = Numbers.LONG_NULL;
    // The base rows the pinned snapshot's cursor yields from the first row at seedLastFedTs
    // through the last row the sweep fed, the rows the view's filter rejected among them
    // included, which the next turn skips there without running the filter. Numbers.LONG_NULL
    // when the sweep does not know them, 0 when seedLastFedTsRows is 0, and always equal to
    // seedLastFedTsRows for a view without a filter. It counts rows of the pinned snapshot, and
    // the resume setup rewrites the position before a turn reads a new pin. Not persisted.
    // Mutated under the refresh latch only.
    private long seedLastFedTsBaseRows;
    // The rows at seedLastFedTs the sweep has fed, all of them rows the view's filter
    // passed, which the next turn skips there. Mutated under the refresh latch only.
    private long seedLastFedTsRows;
    // Single-shot flag: the first seed turn of the process restores window
    // state + data offset from the timeline's newest root (if it holds one),
    // then later turns continue from the in-memory state. Mirrors
    // checkpointRestoreAttempted for the seed path. Mutated under the refresh
    // latch only.
    private boolean seedResumeAttempted;
    // Where the seed sweep resumes on the base snapshot it pins next, and the checks it owes
    // that snapshot before it feeds a row. Written by the resume setup, settled by the checks.
    // Mutated under the refresh latch only.
    private final LiveViewSeedResumePlan seedResumePlan = new LiveViewSeedResumePlan();
    // Skip-write floor for the seed sweep: the LV table's on-disk row count
    // captured on the first turn of the process. Output rows whose position is
    // below it are already durable, and the resume checks the pinned snapshot
    // still holds them, so the sweep recomputes them to advance window state but
    // skips the WAL append. Spans
    // however many turns the catch-up needs; persists across turns (the per-turn
    // budget can split the catch-up). Mutated under the refresh latch only.
    private long seedSkipWriteFloor;
    // The pinned snapshot's seqTxn, fixed for the whole sweep (see seedBaseReader).
    // The SEEDING -> ACTIVE handoff advances the watermarks to exactly this value
    // so the ACTIVE phase's incremental drain (with O3 detection) covers everything
    // committed after the snapshot from seedSweepSeqTxn + 1. LONG_NULL until the
    // sweep's first turn pins it; reset to LONG_NULL when the reader is released.
    private long seedSweepSeqTxn = Numbers.LONG_NULL;
    // AND of every compiled window function's WindowFunction.supportsCheckpointState().
    // Computed once on the first refresh cycle after the LV's compiled factory
    // is ready, then cached. False means the flush cycle emits no checkpoints
    // (every restart / O3 falls back to the head-miss replay path); the LV's
    // live_views().checkpoint_timeline_generation stays NULL for its lifetime.
    private volatile boolean snapshotCapability;
    private volatile boolean snapshotCapabilityComputed;
    // The localized out-of-order repair this view has parked between refresh
    // turns, or null when none is in flight. A repair whose replay spends its
    // turn budget stops at a complete timestamp group and leaves everything the
    // next turn continues from here: the pinned base snapshot, the live-view
    // writer holding the still-uncommitted replacement, the staged root versions,
    // and the window state it took aside. Nothing durable moved while it sits
    // here, so a reader still sees the pre-repair view.
    // Refresh for this view is blocked while it is set - every coordinate a turn
    // would derive reads a runtime that is mid-replay - and only the refresh job
    // the session names may continue it. Freed by the drop / invalidate /
    // shutdown hooks the same way the seed sweep's pinned base reader is.
    private LiveViewCheckpointRepairSession suspendedRepair;
    // Set true when an O3 in-mem tier rebuild is skipped because both slots were
    // reader-pinned: the published slot then keeps its pre-O3 rows, which the O3
    // replay has since re-sequenced on disk. The flag forces the next normal
    // publish (LiveViewRefreshJob.publishToInMemoryTier) to drop the retained
    // rows instead of copying / appending onto them, so a read never serves the
    // stale pre-O3 rows re-stamped with a matching seqTxn. Cleared on any
    // successful publish / rebuild. Touched only on the refresh-worker thread
    // (rebuild + publish both run under the refresh latch), so a plain field
    // suffices - the latch's acquire/release supplies the happens-before edge,
    // same discipline as flushRetryCount.
    private boolean tierStale;
    // Set while the compiled factory's window accumulators do not match the view's
    // durable output - wiped by a clearWindowState the replay never got to rebuild,
    // or advanced past the last commit by a turn that then failed. The refresh job
    // carries a per-turn mirror that it re-seeds from this field at every turn entry;
    // only this one survives the turn, which is what lets a rebuild that itself failed
    // be retried by a LATER turn, with no turn draining forward until it succeeds.
    // Cleared by the commit that makes the runtime durable again. Same threading
    // discipline as tierStale - refresh-worker only, under the refresh latch.
    private boolean windowStateDirty;
    // Non-null only for a minimal stub registered by the catalogue load path when
    // the on-disk _lv / _lv.s could not be loaded (a too-new format version, or a
    // torn / corrupt file with no recoverable state). Such an instance has a null
    // definition and default runtime state; getLifecycleState reports this terminal
    // state (VERSION_UNSUPPORTED or STATE_UNREADABLE) and the catalogue surfaces only
    // view_name / view_status. Final, so it is safely published to the catalogue read
    // thread. Null for a normally-loaded instance.
    private final LiveViewLifecycleState stubState;
    // Wall-clock (micros) of the first refresh pass that held the view because an operator suspended its
    // WAL; Numbers.LONG_NULL outside such a pause. Set by any worker, cleared by the turn that ends the
    // pause (endWalSuspensionPause), which keeps the pause out of the flush-retry duration budget.
    private volatile long walSuspensionPauseStartUs = Numbers.LONG_NULL;
    // Wall-clock (micros) when the in-mem tier's slow-path tryAcquireWrite first
    // observed both slots reader-pinned. Numbers.LONG_NULL when not stalled.
    // Cleared on the next successful acquire. Surfaces via
    // live_views().writer_stall_micros for operator visibility.
    private volatile long writerStallStartUs = Numbers.LONG_NULL;

    public LiveViewInstance(
            LiveViewDefinition definition,
            TableToken liveViewToken,
            long lifecycleIdentity,
            boolean isDedupKeyed,
            int dedupKeyColumnIndex
    ) {
        this.definition = definition;
        this.liveViewToken = liveViewToken;
        this.lifecycleIdentity = lifecycleIdentity;
        this.isDedupKeyed = isDedupKeyed;
        this.dedupKeyColumnIndex = dedupKeyColumnIndex;
        this.stubState = null;
    }

    /**
     * Builds a minimal stub for a live view the catalogue load path could not fully
     * load: a too-new on-disk format ({@link LiveViewLifecycleState#VERSION_UNSUPPORTED})
     * or a torn / corrupt {@code _lv} / {@code _lv.s} with no recoverable state
     * ({@link LiveViewLifecycleState#STATE_UNREADABLE}). Carries only the token; the
     * definition is null and the runtime state stays at defaults. The catalogue surfaces
     * it with the matching {@code view_status}; the refresh worker never runs against it,
     * and DROP LIVE VIEW removes it best-effort.
     */
    public LiveViewInstance(TableToken liveViewToken, LiveViewLifecycleState stubState, long lifecycleIdentity) {
        this.definition = null;
        this.liveViewToken = liveViewToken;
        this.lifecycleIdentity = lifecycleIdentity;
        this.isDedupKeyed = false;
        this.dedupKeyColumnIndex = LiveViewCheckpointOutputUniqueness.NO_KEY_COLUMN;
        this.stubState = stubState;
    }

    /**
     * Accumulates {@code n} into {@link #lvRowsTotal}, the lifetime counter, which
     * mirrors {@code MANIFEST.lvRowPosition} and persists across restarts. The
     * forward paths call it right after they commit a block to the view's WAL, so
     * a failure between that commit and the head seal cannot leave the counter
     * short of the rows the table will hold. Every other path re-seats the counter
     * or adds to it just before it seals.
     */
    public void addLvRowsTotal(long n) {
        lvRowsTotal += n;
    }

    /**
     * Accumulates {@code n} into {@link #rowsSinceLastCheckpointWritten}, the
     * cadence counter, which resets on each fresh head via
     * {@link #setHeadCheckpoint(long, long, long, long, long)}. Called from the
     * head seal, which reads it against the row cadence.
     */
    public void addRowsSinceLastCheckpointWritten(long n) {
        rowsSinceLastCheckpointWritten += n;
        rowsSinceLastCadenceRoot += n;
    }

    /**
     * Accumulates {@code n} into the rows the checkpoint cadence counts since its last cadence
     * root alone: the window rows a repair's replay put through beyond the ones its closing seal
     * is passed, which the head's counter does not take.
     */
    public void addRowsSinceLastCadenceRoot(long n) {
        rowsSinceLastCadenceRoot += n;
    }

    /**
     * Accumulates {@code n} in-order (forward-append) base rows dropped for
     * falling below {@code viewLowerBoundTimestamp}. Called from the refresh
     * worker at the in-order drain; the value is exposed via
     * {@code live_views().below_lower_bound_count}. The O3 replay path counts
     * its own sub-floor drops via {@link #bumpO3RejectedCount(long)}; the two
     * never double-count the same row (a commit is diverted to one path only).
     */
    public void bumpBelowLowerBoundCount(long n) {
        belowLowerBoundCount += n;
    }

    /**
     * Increments the count of coupled dedup-base refresh cycles that proved the base
     * range clean (raw WAL == applied base) and took the cheap raw-WAL append path
     * instead of the applied-reader path. Bumped
     * only on the refresh-worker thread; in-memory observability that resets on restart.
     */
    public void bumpDedupRawWalCleanCycles() {
        dedupRawWalCleanCycles++;
    }

    /**
     * Accumulates {@code n} base rows the in-order drain physically visited while skipping the
     * sub-floor prefix through {@code TimestampLowerBoundCursor}. A wholly sub-floor commit is
     * dropped in O(1) and contributes 0; a straddling commit contributes its sub-floor prefix
     * length. Counts row VISITS (work done), unlike {@link #bumpBelowLowerBoundCount(long)} which
     * counts row DROPS. Called from the refresh worker at the in-order drain.
     */
    public void bumpLowerBoundRowsScanned(long n) {
        lowerBoundRowsScanned += n;
    }

    /**
     * Accumulates {@code n} live-view rows re-emitted by a boundary-rebuild O3
     * replay (the full recompute from {@code viewLowerBoundTimestamp}). Called
     * from the refresh worker at replay completion; the value is exposed via
     * {@code live_views().o3_boundary_replay_rows}. Disjoint from
     * {@link #bumpO3ResumeReplayRows(long)} - a given O3 replay bumps one only.
     */
    public void bumpO3BoundaryReplayRows(long n) {
        o3BoundaryReplayRows += n;
        // Assertion-only, and never evaluated under -da. See armCheckpointRepairPublish().
        assert armCheckpointRepairPublish();
    }

    /**
     * Accumulates {@code n} late O3 rows rejected for falling below
     * {@code viewLowerBoundTimestamp}. Called from the refresh worker at the
     * O3-detection step; the value is exposed via {@code live_views().o3_rejected_count}.
     */
    public void bumpO3RejectedCount(long n) {
        o3RejectedCount += n;
    }

    /**
     * Accumulates {@code n} base rows an O3 replay (resume or boundary) scanned -
     * every source row pulled, including rows a WHERE filter dropped. Called from
     * the refresh worker at replay completion; the value is exposed via
     * {@code live_views().o3_replay_scan_rows}. Distinct from the emit counters
     * {@link #bumpO3ResumeReplayRows(long)} / {@link #bumpO3BoundaryReplayRows(long)}:
     * with a filter it exceeds the emit count, without one it equals it.
     */
    public void bumpO3ReplayScanRows(long n) {
        o3ReplayScanRows += n;
        // Assertion-only, and never evaluated under -da. See armCheckpointRepairPublish().
        assert armCheckpointRepairPublish();
    }

    /**
     * Records one open-segment checkpoint resume that followed only the
     * correction's indexed keys. Exposed via
     * {@code live_views().o3_open_segment_keyed_resume_count}.
     */
    public void recordO3OpenSegmentKeyedResume() {
        o3OpenSegmentKeyedResumeCount++;
    }

    /**
     * Records one localized open-segment head miss replayed cold by key from the
     * active anchor segment's origin. Exposed via
     * {@code live_views().o3_open_segment_cold_keyed_replay_count}.
     */
    public void recordO3OpenSegmentColdKeyedReplay() {
        o3OpenSegmentColdKeyedReplayCount++;
    }

    /**
     * Records one out-of-order repair that rebuilt the view from its boundary over a base that had
     * lost rows the view keeps. Exposed via {@code live_views().o3_lost_rows_rebuild_count}.
     */
    public void recordO3LostRowsRebuild() {
        o3LostRowsRebuildCount++;
    }

    /**
     * Learns a duration cadence from one observed out-of-order correction depth.
     * The configured duration stays the ceiling. The floor depends on whether this
     * view's seals image incrementally: an eligible view - one with an ANCHOR
     * window and no stateful window function a seal images whole, so a seal images
     * only the keys the interval touched - learns down to
     * {@code max(flushEveryMicros, 1 minute)}, while every other view keeps the
     * configured cadence ({@code isSealIncremental == false} floors at the ceiling,
     * so {@code desired} is the ceiling and nothing tightens). An ineligible view's
     * seal images its whole key map and keeps a root for the life of the history
     * epoch, so a sub-minute cadence would make a shallow late row seal and retain
     * many times the configured rate; the one-minute floor bounds that even for an
     * eligible view, whose roots the same epoch keeps.
     * <p>
     * The correction depth and count are recorded for every view, eligible or not,
     * so {@code live_views()} still surfaces the out-of-order depth a user tunes
     * {@code cairo.live.view.checkpoint.max.duration.micros} against.
     *
     * @param isSealIncremental whether every seal of this view images only the keys
     *                          a correction touched; only such a view is tightened
     */
    public void recordAdaptiveCheckpointCorrection(
            long correctionDepthMicros,
            long configuredDurationMicros,
            long flushEveryMicros,
            boolean isSealIncremental
    ) {
        if (correctionDepthMicros <= 0) {
            return;
        }
        adaptiveCheckpointLastCorrectionDepthMicros = correctionDepthMicros;
        adaptiveCheckpointCorrectionCount++;
        adaptiveCheckpointCeilingMicros = configuredDurationMicros;
        hasAdaptiveCheckpointCorrectionSinceSeal = true;
        if (configuredDurationMicros <= 0) {
            // Zero already fires on every eligible cycle; negative values retain
            // the same legacy comparison semantics rather than being normalized.
            adaptiveCheckpointDurationMicros = configuredDurationMicros;
            return;
        }

        final long halfDepth = correctionDepthMicros / 2 + correctionDepthMicros % 2;
        // An ineligible view floors at the ceiling, so desired == ceiling and its
        // cadence never tightens; an eligible one floors at max(FLUSH EVERY, 1 min).
        final long floor = isSealIncremental
                ? Math.max(ADAPTIVE_CHECKPOINT_MIN_DURATION_MICROS, flushEveryMicros)
                : configuredDurationMicros;
        final long desired = Math.min(configuredDurationMicros, Math.max(floor, halfDepth));
        final long current = adaptiveCheckpointDurationMicros;
        if (current == Numbers.LONG_NULL || desired <= current) {
            adaptiveCheckpointDurationMicros = desired;
            return;
        }

        final long step = Math.max(1, current / 4);
        adaptiveCheckpointDurationMicros = current >= desired - step
                ? desired
                : current + step;
    }

    /**
     * Counts a failed read of the apply state of the view's table at {@code nowUs}, and decides
     * whether it goes to the log at ERROR: the first one does, and after it the first one at least
     * {@code intervalUs} later. Any worker may call it, without the refresh latch.
     *
     * @return the failures since the last one that went to the log, which did not, or -1 when this
     * one does not go either
     */
    public synchronized long recordApplyStateReadFault(long nowUs, long intervalUs) {
        if (applyStateReadFaultLoggedUs != Numbers.LONG_NULL && nowUs - applyStateReadFaultLoggedUs < intervalUs) {
            applyStateReadFaultsUnlogged++;
            return -1;
        }
        final long unlogged = applyStateReadFaultsUnlogged;
        applyStateReadFaultLoggedUs = nowUs;
        applyStateReadFaultsUnlogged = 0;
        return unlogged;
    }

    /**
     * Returns the duration cadence currently in force. Before the first observed
     * correction this is the configured ceiling.
     */
    public long getEffectiveCheckpointDurationMicros(long configuredDurationMicros) {
        final long learned = adaptiveCheckpointDurationMicros;
        return learned == Numbers.LONG_NULL ? configuredDurationMicros : learned;
    }

    /**
     * Accumulates {@code n} live-view rows re-emitted by a bounded
     * resume-from-anchor O3 replay (head-hit tail re-eval or bounded-miss resume
     * from an older sealed checkpoint). Called from the refresh worker at replay
     * completion; the value is exposed via {@code live_views().o3_resume_replay_rows}.
     * Disjoint from {@link #bumpO3BoundaryReplayRows(long)}.
     */
    public void bumpO3ResumeReplayRows(long n) {
        o3ResumeReplayRows += n;
        // Assertion-only, and never evaluated under -da. See armCheckpointRepairPublish().
        assert armCheckpointRepairPublish();
    }

    /**
     * Trips the refresh cancellation flag this view's cycles run under, so a scan
     * already inside the compiled cursor throws on its next circuit-breaker check
     * instead of finishing. Called by DROP and by invalidation - the two events that
     * end the view's refreshing life - which is why the flag is never cleared: a view
     * past either one is refused at the top of {@code refreshInstance} anyway.
     * <p>
     * Safe from any thread, and it does not wait: the cancelled cycle unwinds through
     * its own error path, discarding an in-flight repair candidate with it. See
     * {@link #getRefreshCancelledFlag()}.
     */
    public void cancelRefresh() {
        refreshCancelled.set(true);
    }

    @Override
    public void close() {
        // Shutdown path only — called from CairoEngine.close after all workers stopped.
        dropped = true;
        if (!isClosed) {
            isClosed = true;
            discardSuspendedRepair();
            freeSeedBaseReader();
            freeCachedRefreshState();
        }
    }

    /**
     * Abandons a localized out-of-order repair parked between refresh turns,
     * releasing the pinned base snapshot, rolling the uncommitted replacement
     * back, unlinking the staged data segment and retiring the repair's durable
     * descriptor. The candidate is worthless once nothing will resume it, and the
     * files it staged have no other owner. Idempotent (null-safe).
     * <p>
     * The window state the replay had reached goes back to the pre-repair state the
     * session took aside, which is the state the untouched durable output belongs
     * to. Callers must therefore run before {@link #freeCachedRefreshState()}, and
     * under the refresh latch (or after the workers have stopped) so no turn is
     * driving those same window functions.
     */
    public void discardSuspendedRepair() {
        suspendedRepair = Misc.free(suspendedRepair);
        checkpointRepair = EMPTY_CHECKPOINT_REPAIR;
    }

    /**
     * Companion to {@link #startCheckpoint(SqlExecutionCircuitBreaker)}. Clears the freeze gate so
     * the refresh worker resumes on its next turn and wakes any thread blocked
     * in {@link #waitForUnfrozen()}. Idempotent.
     */
    public void endCheckpoint() {
        synchronized (this) {
            freezeInProgress = false;
            freezePending = false;
            notifyAll();
        }
    }

    /**
     * Acquires and releases the refresh latch (spin, then sleep), mirroring
     * {@link #startCheckpoint(SqlExecutionCircuitBreaker)} without the freeze gate: it waits out any
     * in-flight refresh turn and, via the CAS barrier, publishes state the caller
     * set beforehand to the worker's next {@link #tryLockForRefresh()}. DROP pairs
     * it with a prior {@link #markDroppedAndAwaitCheckpoint()}, and the rollback of a
     * failed CREATE with a prior {@link #markAsDropped()}, so no worker is mid-commit
     * and the next under-latch recheck sees the drop before the table is torn down.
     */
    public void fenceRefresh() {
        awaitRefreshLatch(null);
        refreshLatch.set(false);
    }

    /**
     * Non-monotonic restore of {@link #getLatestSeenTs()} used by the refresh
     * worker after an O3 detect + WAL rollback to revert any in-cycle bumps
     * the discarded rows applied. The snapshot must come from the cycle's
     * entry point. Bypassing the monotonic clamp is intentional and unsafe
     * in any other context, hence the explicit name.
     */
    public void forceSetLatestSeenTs(long ts) {
        latestSeenTs = ts;
    }

    /**
     * Non-monotonic restore of {@link #getMinSeenTsSinceCheckpoint()}, used by a
     * converging out-of-order repair to put the batch-minimum window back where the
     * pre-repair runtime left it.
     * <p>
     * The repair's replay reads down to its own scan floor and every row it feeds lowers
     * this value, but the runtime the repair puts back afterwards holds none of those
     * rows - it is the state the replay was taken aside from. So the value has to go back
     * up, which {@link #setLatestSeenTs} cannot express. Travels with
     * {@link io.questdb.cairo.lv.LiveViewCheckpointSealCarryover}, which restores it only
     * alongside the dirty sets whose keys describe the same batch.
     * <p>
     * A resume from an anchor sets it too: back down to the minimum its chain's freezes
     * restarted until the splice publishes the chain's roots, then back up to where those
     * freezes left it. Bypassing the monotonic clamp is intentional and unsafe in any
     * other context, hence the explicit name.
     */
    public void forceSetMinSeenTsSinceCheckpoint(long ts) {
        minSeenTsSinceCheckpoint = ts;
    }

    /**
     * Releases the base-table snapshot pinned across the seed sweep (see
     * {@link #getSeedBaseReader()}). The reader is borrowed, not detached, so
     * {@code close()} returns it to the pool from any thread. Idempotent (null-safe).
     * <p>
     * Callers must guarantee no concurrent sweep turn is reading from it: the sweep
     * completion / recompile call sites hold the refresh latch, the drop/invalidate
     * free hooks CAS the latch, and the engine-shutdown call site runs after the
     * refresh workers have stopped.
     */
    public void freeSeedBaseReader() {
        seedBaseReader = Misc.free(seedBaseReader);
        seedSweepSeqTxn = Numbers.LONG_NULL;
    }

    public Function getAnchorFunction() {
        return anchorFunction;
    }

    public LiveViewWindow getAnchorWindow() {
        return anchorWindow;
    }

    /**
     * @return the wall clock (micros) at which this view's current apply-lag wait began,
     * or {@link Numbers#LONG_NULL} when the view is not waiting on its base table's apply.
     * See {@link #applyLagDeferSinceUs}
     */
    public long getApplyLagDeferSinceUs() {
        return applyLagDeferSinceUs;
    }

    public long getApplyLagDeferTargetSeqTxn() {
        return applyLagDeferTargetSeqTxn;
    }

    public long getApplyLagDeferUntilUs() {
        return applyLagDeferUntilUs;
    }

    /**
     * @return the {@code LiveViewSegmentRepairEnvelope.GATE_*} code naming whether this
     * view's SQL admits repairing a correction that lands in a closed anchor segment over
     * that segment alone, or {@code GATE_UNKNOWN} before the view compiles its SELECT. See
     * {@link #segmentScopeGate}
     */
    public int getSegmentScopeGate() {
        return segmentScopeGate;
    }

    /**
     * @return the {@code LiveViewSegmentRepairEnvelope.GATE_*} code naming whether a
     * replay of one closed anchor segment could follow the affected keys' rows rather than
     * every row of the segment, or {@code GATE_UNKNOWN} before the view compiles its
     * SELECT. See {@link #keyedScanGate}
     */
    public int getKeyedScanGate() {
        return keyedScanGate;
    }

    /**
     * @return the floor at and above which the view's stored rows last matched its base by
     * construction. Meaningful only while {@link #getBaseMatchTruncateVersion()} is not
     * {@link Numbers#LONG_NULL}: a view starting from the beginning of time matches from
     * {@link Numbers#LONG_NULL} itself.
     */
    public long getBaseMatchFloorTs() {
        return baseMatchFloorTs;
    }

    /**
     * @return the base truncate version of the read the view's stored rows last matched, or
     * {@link Numbers#LONG_NULL} when no seed or whole-range repair in this process has
     * matched them to the base
     */
    public long getBaseMatchTruncateVersion() {
        return baseMatchTruncateVersion;
    }

    public long getBelowLowerBoundCount() {
        return belowLowerBoundCount;
    }

    public RecordCursorFactory getCompiledFactory() {
        return compiledFactory;
    }

    /**
     * The decomposition of {@link #getCompiledFactory()} the refresh path drives. Set and
     * cleared with the factory it describes - it borrows that factory's functions and
     * cross index, so it must never outlive it.
     */
    public LiveViewCompiledPlan getCompiledPlan() {
        return compiledPlan;
    }

    /**
     * The output column beside the designated timestamp that this view's own table
     * deduplicates on, or {@link LiveViewCheckpointOutputUniqueness#NO_KEY_COLUMN}.
     * <p>
     * A repair publishing sparsely upserts on {@code (designated timestamp, this column)}
     * and proves that pair unique first, so the two have to be the same column: a repair
     * that proved one identity and published on another would collapse rows nothing
     * checked. Resolved off the table's own metadata where the instance is built, for the
     * reason {@link #isDedupKeyed()} gives.
     */
    public int getDedupKeyColumnIndex() {
        return dedupKeyColumnIndex;
    }

    public long getDedupRawWalCleanCycles() {
        return dedupRawWalCleanCycles;
    }

    /**
     * @return the highest pinned base seqTxn of a repair whose replacement deferred, or
     * {@link Numbers#LONG_NULL} when none did. See {@link #deferredRepairPinnedSeqTxn}.
     */
    public long getDeferredRepairPinnedSeqTxn() {
        return deferredRepairPinnedSeqTxn;
    }

    public LiveViewDefinition getDefinition() {
        return definition;
    }

    public long getLifecycleIdentity() {
        return lifecycleIdentity;
    }

    /**
     * Returns the name of the first dependency column that is either missing from the
     * post-change writer metadata — dropped or renamed away — or still present under the
     * same name but with a different {@code TYPE} than the view compiled against, or
     * {@code null} when every dependency still resolves. The invalidation site calls this
     * directly, rather than a boolean sibling, because it names the offending column in
     * {@code invalidation_reason}.
     * <p>
     * The type check closes a memory-safety hole: the cached compiled factory derives
     * each column's stride from its compile-time type, so a referenced column whose
     * type changed (e.g. INT-&gt;LONG, LONG-&gt;INT, INT-&gt;VARCHAR) would otherwise
     * keep being read through the stale stride — wrong results on a widening change,
     * an out-of-bounds native read on a narrowing or fixed&lt;-&gt;var-size change.
     * <p>
     * Returns the interned dependency name straight from the definition, so it allocates
     * nothing on the schema-change path. An empty dependency set returns {@code null}
     * (defensive: with no known deps we leave invalidation to the broader
     * base-DROP/RENAME path).
     */
    public @Nullable String findFirstMissingOrRetypedColumn(@NotNull RecordMetadata baseMetadata) {
        ObjList<String> deps = definition.getDependencyColumnNames();
        // Without known column dependencies, defer invalidation to the base DROP/RENAME path.
        if (deps.size() == 0) {
            return null;
        }
        // The definition writer and reader keep the types list positionally
        // parallel to the names list (same count), so the two index together.
        IntList depTypes = definition.getDependencyColumnTypes();
        for (int i = 0, n = deps.size(); i < n; i++) {
            final String depName = deps.getQuick(i);
            final int columnIndex = baseMetadata.getColumnIndexQuiet(depName);
            if (columnIndex < 0) {
                return depName;
            }
            if (baseMetadata.getColumnType(columnIndex) != depTypes.getQuick(i)) {
                return depName;
            }
        }
        return null;
    }

    /**
     * @return the persisted applied watermark (base seqTxn): the on-disk LV table
     * holds every base commit up to it. Delegates to {@link #stateReader}.
     */
    public long getAppliedWatermark() {
        return stateReader.getAppliedWatermark();
    }

    public ObjList<String> getDependencyColumnNames() {
        return definition.getDependencyColumnNames();
    }

    public int getFlushRetryCount() {
        return flushRetryCount;
    }

    public long getFlushRetryStartUs() {
        return flushRetryStartUs;
    }

    public long getCheckpointDataSegmentCount() {
        return checkpointDataSegmentCount;
    }

    public long getCheckpointLastLookupDepth() {
        return checkpointLastLookupDepth;
    }

    public long getCheckpointObsoleteSegmentBytes() {
        return checkpointObsoleteSegmentBytes;
    }

    /**
     * @return what every publication this instance made froze and walked, summed since it was
     * built. See {@link LiveViewCheckpointCaptureLedger} for what each reading counts
     */
    @TestOnly
    public LiveViewCheckpointCaptureLedger getCheckpointCaptureLedgerForTest() {
        return checkpointCaptureLedger;
    }

    /**
     * @return applied-base rebuilds this instance has started since it was built.
     * A restart that restored off its published roots leaves this at zero; see
     * {@link #checkpointRebuildAttempts}
     */
    @TestOnly
    public long getCheckpointRebuildAttempts() {
        return checkpointRebuildAttempts;
    }

    /**
     * @return the bounds of the localized repair currently suspended across
     * refresh turns, as {@code {inProgress, C, L, H}}. The array is published by
     * volatile store and never mutated afterwards, so the caller reads a
     * consistent tuple without copying. See {@link #checkpointRepair}
     */
    public long[] getCheckpointRepair() {
        return checkpointRepair;
    }

    /**
     * @return the {@code REPAIR_PLAN_*} bit mask of the dependency plans covering this
     * view's window functions, {@link #REPAIR_PLAN_NONE} when they cover none of it, or
     * {@link #REPAIR_PLAN_UNKNOWN} before the view compiles its SELECT. See
     * {@link #checkpointRepairDependencyPlans}
     */
    public int getCheckpointRepairDependencyPlans() {
        return checkpointRepairDependencyPlans;
    }

    public long getCheckpointRepairFailures() {
        return checkpointRepairFailures;
    }

    /**
     * @return the {@code LiveViewCheckpointRepairPlan.DENIAL_*} code naming why the
     * view's last out-of-order repair read more than a localized rebuild would, or
     * {@code DENIAL_NONE} when it was denied nothing - which a view that has run no
     * repair also reads. Pair with {@link #getCheckpointRepairLastDisposition()}, which
     * separates the two. See {@link #checkpointRepairOutcome}
     */
    public int getCheckpointRepairLastDenialReason() {
        return repairDenialReasonOf(checkpointRepairOutcome);
    }

    /**
     * @return the {@code LiveViewCheckpointRepairPlan.DISPOSITION_*} code of the view's
     * last out-of-order repair, or 0 before it has run one. See
     * {@link #checkpointRepairOutcome}
     */
    public int getCheckpointRepairLastDisposition() {
        return repairDispositionOf(checkpointRepairOutcome);
    }

    /**
     * @return the whole packed outcome word of the view's last completed out-of-order
     * repair, to be split with {@link #repairDispositionOf(long)} and
     * {@link #repairDenialReasonOf(long)}. One read gives a caller that needs both
     * halves - the {@code live_views()} scan does - a disposition and a denial from the
     * same repair, which two separate getter calls cannot promise.
     * See {@link #checkpointRepairOutcome}
     */
    public long getCheckpointRepairLastOutcome() {
        return checkpointRepairOutcome;
    }

    public long getCheckpointRepairNewBytes() {
        return checkpointRepairNewBytes;
    }

    /**
     * @return the {@code LiveViewCheckpointRepairPlan.DENIAL_*} code the repair currently
     * in flight settled on at planning time, which the catalogue does not report until
     * that repair finishes. Refresh worker only. See
     * {@link #checkpointRepairPlannedOutcome}
     */
    public int getCheckpointRepairPlannedDenialReason() {
        return repairDenialReasonOf(checkpointRepairPlannedOutcome);
    }

    public long getCheckpointRepairResumes() {
        return checkpointRepairResumes;
    }

    public long getCheckpointRepairRootsVersioned() {
        return checkpointRepairRootsVersioned;
    }

    /**
     * @return the {@code checkpointId} of the timeline root
     * {@link LiveViewCheckpointRecoveryPhase#ROUTE_TIMELINE_RESTORE} rehydrated this view
     * from, or {@link Numbers#LONG_NULL} on every other route. Pair it with
     * {@link #getCheckpointRestoreGeneration()} to pin the restore to an expected
     * pre-existing root rather than to any root at all.
     */
    @TestOnly
    public long getCheckpointRestoreCheckpointId() {
        return checkpointRestoreCheckpointId;
    }

    /**
     * @return the generation of the timeline root
     * {@link LiveViewCheckpointRecoveryPhase#ROUTE_TIMELINE_RESTORE} rehydrated this view
     * from, or {@link Numbers#LONG_NULL} on every other route
     */
    @TestOnly
    public long getCheckpointRestoreGeneration() {
        return checkpointRestoreGeneration;
    }

    /**
     * @return the {@code LiveViewCheckpointRecoveryPhase} constant naming why this
     * view's recovery stopped, or - {@link LiveViewCheckpointRecoveryPhase#REBUILD_DEFERRED}
     * - why it has not finished yet; {@link LiveViewCheckpointRecoveryPhase#NONE}
     * for a view whose recovery finished or never had to run. See
     * {@link #checkpointRecoveryPhase}
     */
    public int getCheckpointRecoveryPhase() {
        return checkpointRecoveryPhase;
    }

    /**
     * @return why this view's checkpoint recovery stands where it does, in
     * operator terms, or null while there is nothing to recover
     */
    public String getCheckpointRecoveryReason() {
        return checkpointRecoveryReason;
    }

    /**
     * @return wall-clock (micros) before which the refresh worker skips re-probing a
     * {@link LiveViewCheckpointRecoveryPhase#COMPILE_BLOCKED} view, or
     * {@link Numbers#LONG_NULL} when not compile-blocked
     */
    public long getCompileBlockedRetryNotBeforeUs() {
        return compileBlockedRetryNotBeforeUs;
    }

    /**
     * @return the operator text that goes with a pending upgrade rebuild, or null when
     * none is pending. See {@link #isCheckpointUpgradeRebuildPending()}
     */
    public String getCheckpointUpgradeRebuildReason() {
        return checkpointUpgradeRebuildReason;
    }

    /**
     * @return the {@code LiveViewCheckpointRecoveryPhase.ROUTE_*} constant naming the route
     * this view's single restart recovery attempt took, or
     * {@link LiveViewCheckpointRecoveryPhase#ROUTE_NONE} while no attempt has completed
     * one. See {@link #checkpointRestoreRoute}
     */
    @TestOnly
    public int getCheckpointRestoreRoute() {
        return checkpointRestoreRoute;
    }

    /**
     * @return seals this view has refused because its emitted-row counter and its
     * durable row count disagreed. Any non-zero value means rows the view emitted
     * never reached its table - or rows it never emitted did - and that the
     * timeline was retired rather than extended over the drift; see
     * {@link #checkpointRowCountMismatches}
     */
    public long getCheckpointRowCountMismatches() {
        return checkpointRowCountMismatches;
    }

    /**
     * @return restores from the checkpoint timeline this instance ran while
     * refreshing, each one a base schema change or a mid-drain failure recovered
     * without rebuilding the view from its base table; see
     * {@link #checkpointRuntimeRestores}
     */
    @TestOnly
    public long getCheckpointRuntimeRestores() {
        return checkpointRuntimeRestores;
    }

    /**
     * @return cadence seals this view has failed since the process started. A
     * non-zero and growing value means the view is serving correct results while
     * its restart recovery state is stale; see {@link #checkpointSealFailures}
     */
    public long getCheckpointSealFailures() {
        return checkpointSealFailures;
    }

    /**
     * @return the shape of the newest published timeline generation. The array is
     * published by volatile store and never mutated afterwards, so the caller
     * reads a consistent tuple without copying. See {@link #checkpointTimeline}
     */
    public long[] getCheckpointTimeline() {
        return checkpointTimeline;
    }

    /**
     * @return whole-timeline retirements this instance has run: the restart
     * rebuild's own, plus any later out-of-order repair that could splice nothing.
     * A restart that restored off its published roots leaves this at zero until
     * something else retires the ladder; see {@link #checkpointTimelineResets}
     */
    @TestOnly
    public long getCheckpointTimelineResets() {
        return checkpointTimelineResets;
    }

    public long getCheckpointTimelineWalPurgeFloor() {
        return checkpointTimelineWalPurgeFloor;
    }

    public long getHeadCheckpointBaseSeqTxn() {
        return headCheckpoint[HEAD_CHECKPOINT_BASE_SEQ_TXN];
    }

    public long getHeadCheckpointLvSeqTxn() {
        return headCheckpoint[HEAD_CHECKPOINT_LV_SEQ_TXN];
    }

    public long getHeadCheckpointMaxTs() {
        return headCheckpoint[HEAD_CHECKPOINT_MAX_TS];
    }

    /**
     * @return elapsed micros of the most recent restart restore-from-head, or
     * {@link Numbers#LONG_NULL} when this view has not restored. See
     * {@link #headCheckpointRestoreMicros}.
     */
    public long getHeadCheckpointRestoreMicros() {
        return headCheckpointRestoreMicros;
    }

    /**
     * @return the {@code checkpointId} of the timeline root the current head
     * mirrors, or {@link Numbers#LONG_NULL} when the head mirrors none. See
     * {@link #headCheckpointRootId}.
     */
    public long getHeadCheckpointRootId() {
        return headCheckpointRootId;
    }

    /**
     * @return the compiled window factory whose runtime state the current head's
     * root was frozen from, or {@code null} when the head mirrors no root. See
     * {@link #headCheckpointRootId}.
     */
    public RecordCursorFactory getHeadCheckpointRootWindowFactory() {
        return headCheckpointRootWindowFactory;
    }

    /**
     * Atomic read of the {@code (lvSeqTxn, maxTs)} pair the O3 head-hit
     * eligibility check needs. Returns a stable two-element array
     * {@code [lvSeqTxn, maxTs]} so callers cannot observe a torn pair across
     * a concurrent {@link #setHeadCheckpoint(long, long, long, long, long)}.
     */
    public long[] getHeadCheckpointSeqAndMaxTs() {
        final long[] local = headCheckpoint;
        return new long[]{local[HEAD_CHECKPOINT_LV_SEQ_TXN], local[HEAD_CHECKPOINT_MAX_TS]};
    }

    public LiveViewCheckpointOpenSegmentCost getOpenSegmentRepairCost() {
        return openSegmentRepairCost;
    }

    public long getHeadCheckpointStateBytes() {
        return headCheckpoint[HEAD_CHECKPOINT_STATE_BYTES];
    }

    /**
     * @return elapsed micros of the most recent head-checkpoint write, or
     * {@link Numbers#LONG_NULL} when this view has not written one. See
     * {@link #headCheckpointWriteMicros}.
     */
    public long getHeadCheckpointWriteMicros() {
        return headCheckpointWriteMicros;
    }

    public long getAdaptiveCheckpointCorrectionCount() {
        return adaptiveCheckpointCorrectionCount;
    }

    @TestOnly
    public long getAdaptiveCheckpointDurationMicros() {
        return adaptiveCheckpointDurationMicros;
    }

    public long getAdaptiveCheckpointLastCorrectionDepthMicros() {
        return adaptiveCheckpointLastCorrectionDepthMicros;
    }

    public LiveViewInMemoryTier getInMemoryTier() {
        return inMemoryTier;
    }

    public CharSequence getInvalidationReason() {
        return stateReader.getInvalidationReason();
    }

    /**
     * @return the ids of the repair roots among the timeline's two newest roots, ascending,
     * which the next seal hands the store writer
     */
    public LongList getCheckpointRepairRootIds() {
        return checkpointRepairRootIds;
    }

    public long getLastCadenceRootWrittenUs() {
        return lastCadenceRootWrittenUs;
    }

    public long getLastCheckpointWrittenUs() {
        return lastCheckpointWrittenUs;
    }

    public long getLastFlushTimeUs() {
        return lastFlushTimeUs;
    }

    public long getLastProcessedSeqTxn() {
        return stateReader.getLastProcessedSeqTxn();
    }

    /**
     * @return the in-RAM lead row count (output rows refreshed into the tier but
     * not yet flushed to disk). See {@link #leadRowCount}.
     */
    public long getLeadRowCount() {
        return leadRowCount;
    }

    public LiveViewLeadState getLeadState() {
        return leadState;
    }

    /**
     * @return the highest base-row timestamp the refresh worker has fed
     * through the window pipeline since startup, or {@link Numbers#LONG_NULL}
     * if no row has been processed yet. The O3 detection path reads this to
     * decide whether an incoming commit is in-order.
     */
    public long getLatestSeenTs() {
        return latestSeenTs;
    }

    public LiveViewLifecycleState getLifecycleState() {
        if (stubState != null) {
            // Stub for an unloadable view (too-new format, or torn / corrupt state):
            // its durable signals were never read, so report the terminal state directly.
            return stubState;
        }
        // A registered LiveViewInstance has, by definition, completed CREATE,
        // so CREATING is unreachable here. close() always flips `dropped` before
        // `isClosed`, so `!dropped && !isClosed` collapses to "not yet dropped"
        // and feeds the registryVisible signal.
        return LiveViewLifecycleState.derive(
                !dropped && !isClosed,
                stateReader.isInvalid(),
                isCheckpointRecoveryBlocked(),
                stateReader.getSeedState() == LiveViewState.SEED_STATE_SEEDING
        );
    }

    public TableToken getLiveViewToken() {
        return liveViewToken;
    }

    /**
     * @return cumulative base rows the in-order drain physically visited while skipping the
     * sub-floor prefix (row VISITS, not DROPS). Stays 0 for wholly sub-floor commits, which are
     * dropped in O(1). Diagnostic hook for tests; resets to 0 on restart.
     */
    public long getLowerBoundRowsScanned() {
        return lowerBoundRowsScanned;
    }

    /**
     * @return cumulative LV row count, matching the effective
     * {@code lvRowPosition} of the newest logical checkpoint.
     */
    public long getLvRowsTotal() {
        return lvRowsTotal;
    }

    /**
     * @return the lowest base-row timestamp the refresh worker has fed through
     * the window pipeline since the current head checkpoint, or
     * {@link Long#MAX_VALUE} when it has fed none. Strictly above the head
     * boundary's {@code maxTimestamp} is the checkpoint seal's proof that the
     * batch behind it changed nothing the head root already holds, which is what
     * lets a bounded-frame function reference that root's chunk pages instead of
     * writing its frame again.
     */
    public long getMinSeenTsSinceCheckpoint() {
        return minSeenTsSinceCheckpoint;
    }

    /**
     * @return the per-view tracker charged for the anchor map and the anchored window
     * functions' partition maps, or null when the view has no anchored window yet. The
     * refresh worker binds it into the SQL execution context so the window cursor's
     * lazily created function maps allocate against it.
     */
    public @Nullable MemoryTracker getMemoryTracker() {
        return memoryTracker;
    }

    public long getO3BoundaryReplayRows() {
        return o3BoundaryReplayRows;
    }

    public long getO3RejectedCount() {
        return o3RejectedCount;
    }

    public long getO3ReplayScanRows() {
        return o3ReplayScanRows;
    }

    public long getO3OpenSegmentKeyedResumeCount() {
        return o3OpenSegmentKeyedResumeCount;
    }

    public long getO3OpenSegmentColdKeyedReplayCount() {
        return o3OpenSegmentColdKeyedReplayCount;
    }

    public long getO3LostRowsRebuildCount() {
        return o3LostRowsRebuildCount;
    }

    public long getO3ResumeReplayRows() {
        return o3ResumeReplayRows;
    }

    /**
     * @return the live-view-writer seqTxn of an out-of-order repair's replacement
     * that committed but did not apply, or {@link Numbers#LONG_NULL} when nothing
     * is outstanding. See {@link #pendingReplacementLvSeqTxn}.
     */
    public long getPendingReplacementLvSeqTxn() {
        return pendingReplacementLvSeqTxn;
    }

    /**
     * @return the flag the refresh worker binds into its circuit breaker while it holds
     * this view's refresh latch, so a cancelled cycle throws out of whatever scan it is
     * in. Set by {@link #cancelRefresh()} and never cleared. See {@link #refreshCancelled}.
     */
    public AtomicBoolean getRefreshCancelledFlag() {
        return refreshCancelled;
    }

    /**
     * @return the in-RAM refresh cursor (highest base seqTxn drained into the tier
     * as lead). Falls back to {@link #getLastProcessedSeqTxn()} (the applied point)
     * when not yet initialised, so a fresh / restarted instance resumes refresh
     * from where disk left off. See {@link #refreshedUpToSeqTxn}.
     */
    public long getRefreshedUpToSeqTxn() {
        return refreshedUpToSeqTxn == Numbers.LONG_NULL ? getLastProcessedSeqTxn() : refreshedUpToSeqTxn;
    }

    /**
     * @return the lifetime count of refresh cycles that threw. See {@link #refreshFaultCount}: a
     * fault that the job self-heals leaves no other trace, so this is the only way a test can tell a
     * view that refreshed incrementally from one that faulted and recomputed itself back to the same
     * answer.
     */
    public long getRefreshFaultCount() {
        return refreshFaultCount;
    }

    /**
     * The highest base seqTxn this view's refresh has carried it to: the un-flushed lead's refresh
     * cursor, or the flushed point where a coupled cycle leaves that cursor behind it. A held-back
     * notification target at or below it is served ({@link #recordRefreshSuccess}), and a fallback
     * scan turn that leaves it where it stood got the view no closer to one.
     */
    public long getRefreshReachedSeqTxn() {
        return Math.max(getLastProcessedSeqTxn(), getRefreshedUpToSeqTxn());
    }

    /**
     * Highest base seqTxn a notification asked this view to reach and did not drive it to, because
     * the refresh-retry backoff was armed, and that is still owed, or {@link Numbers#LONG_NULL}. See
     * {@link #deferRefreshRetryTarget(long)} and {@link #retireRefreshRetryTarget(long)}.
     */
    public long getRefreshRetryDeferredSeqTxn() {
        return refreshRetryDeferredSeqTxn.get();
    }

    /**
     * Wall-clock micros before which no refresh worker re-drives this view, or
     * {@link Numbers#LONG_NULL} when no faulting turn armed the refresh-retry backoff since the
     * last successful cycle, drop or invalidation. A deadline that has passed stays set until one
     * of those clears it, and holds nothing back. See {@link #armRefreshRetryBackoff}.
     */
    public long getRefreshRetryNotBeforeUs() {
        return refreshRetryNotBeforeUs;
    }

    public long getRowsSinceLastCadenceRoot() {
        return rowsSinceLastCadenceRoot;
    }

    public long getRowsSinceLastCheckpointWritten() {
        return rowsSinceLastCheckpointWritten;
    }

    /**
     * @return consecutive failed seals since the last one that wrote; see
     * {@link #sealFailureStreak}. Read on the refresh-worker thread only.
     */
    public int getSealFailureStreak() {
        return sealFailureStreak;
    }

    public TableReader getSeedBaseReader() {
        return seedBaseReader;
    }

    /**
     * @return the base data-cursor row offset of the newest seed boundary, or
     * {@link Numbers#LONG_NULL} when the sweep has sealed none. See
     * {@link #seedCheckpointDataOffset}.
     */
    public long getSeedCheckpointDataOffset() {
        return seedCheckpointDataOffset;
    }

    /**
     * @return the isolated runtime a converging out-of-order repair replays through, or
     * null before the first such repair built one. See {@link LiveViewRepairRuntime}.
     */
    public LiveViewRepairRuntime getRepairRuntime() {
        return repairRuntime;
    }

    /**
     * @return the compiled full scan of the view's own table a keyed repair reads its
     * unaffected keys' rows through, or null before one compiled it
     */
    public RecordCursorFactory getStoredRowScanFactory() {
        return storedRowScanFactory;
    }

    public RecordToRowCopier getStoredRowCopier() {
        return storedRowCopier;
    }

    public long getStoredRowCopierMetadataVersion() {
        return storedRowCopierMetadataVersion;
    }

    /**
     * @return the designated timestamp of the newest seed boundary, or
     * {@link Numbers#LONG_NULL} when the sweep has sealed none. See
     * {@link #seedCheckpointMaxTs}.
     */
    public long getSeedCheckpointMaxTs() {
        return seedCheckpointMaxTs;
    }

    public long getSeedDataOffset() {
        return seedDataOffset;
    }

    /**
     * @return the designated timestamp of the last row the seed sweep fed on its pinned
     * snapshot, where its next turn re-opens the snapshot, or {@link Numbers#LONG_NULL} when
     * it has fed none. See {@link #setSeedPosition}
     */
    public long getSeedLastFedTs() {
        return seedLastFedTs;
    }

    /**
     * @return the base rows the seed sweep's cursor on its pinned snapshot yields from the first
     * row at {@link #getSeedLastFedTs()} through the last row the sweep fed, the rows the view's
     * filter rejected among them included, or {@link Numbers#LONG_NULL} when the sweep does not
     * know them. See {@link #setSeedPosition}
     */
    public long getSeedLastFedTsBaseRows() {
        return seedLastFedTsBaseRows;
    }

    /**
     * @return the rows at {@link #getSeedLastFedTs()} the seed sweep has fed, which its next
     * turn skips there
     */
    public long getSeedLastFedTsRows() {
        return seedLastFedTsRows;
    }

    public LiveViewSeedResumePlan getSeedResumePlan() {
        return seedResumePlan;
    }

    public long getSeedSkipWriteFloor() {
        return seedSkipWriteFloor;
    }

    public long getSeedSweepSeqTxn() {
        return seedSweepSeqTxn;
    }

    public LiveViewStateReader getStateReader() {
        return stateReader;
    }

    /**
     * @return the localized out-of-order repair parked between refresh turns, or
     * null when none is in flight. See {@link LiveViewCheckpointRepairSession}.
     */
    public LiveViewCheckpointRepairSession getSuspendedRepair() {
        return suspendedRepair;
    }

    public long getWriterStallStartUs() {
        return writerStallStartUs;
    }

    /**
     * Records the in-memory state-mirroring fields from a freshly-loaded {@code _lv.s}
     * snapshot. Called at startup after the file is read.
     */
    public void initFromState(@NotNull LiveViewStateReader source) {
        stateReader.setInvalid(source.isInvalid());
        stateReader.setInvalidationReason(source.getInvalidationReason());
        stateReader.setInvalidationTimestampUs(source.getInvalidationTimestampUs());
        stateReader.setSubscribeFromSeqTxn(source.getSubscribeFromSeqTxn());
        stateReader.setLastProcessedSeqTxn(source.getLastProcessedSeqTxn());
        stateReader.setAppliedWatermark(source.getAppliedWatermark());
        stateReader.setLvConsumedSeqTxn(source.getLvConsumedSeqTxn());
        stateReader.setSeedState(source.getSeedState());
        stateReader.setSeedTargetSeqTxn(source.getSeedTargetSeqTxn());
    }

    /**
     * @return {@code true} while a deferred invalidation reason is stashed (set
     * by the head-checkpoint restore path when it cannot recover a consistent
     * window state - a failed replay-to-applied, a failed dedup replay, or a
     * version-too-old snapshot). The refresh worker peeks this after the restore
     * to skip the refresh + flush for the turn (which would materialise the
     * inconsistent accumulators to disk), then drains and applies the reason via
     * {@link #takePendingInvalidationReason} outside the refresh latch.
     */
    public boolean hasPendingInvalidationReason() {
        return pendingInvalidationReason != null;
    }

    public boolean hasWarnedBelowLowerBoundDrop() {
        return hasWarnedBelowLowerBoundDrop;
    }

    /**
     * Records one completed checkpoint seal against the compaction cadence and returns the
     * running count. The caller compares it against
     * {@code cairo.live.view.checkpoint.compaction.interval} and calls
     * {@link #resetSealsSinceCompaction()} once it fires.
     */
    public long incrementAndGetSealsSinceCompaction() {
        return ++sealsSinceCompaction;
    }

    /**
     * Records one completed checkpoint seal against the purge cadence and returns the
     * running count. The caller compares it against
     * {@code cairo.live.view.checkpoint.purge.interval} and calls
     * {@link #resetSealsSincePurge()} once it fires.
     */
    public long incrementAndGetSealsSincePurge() {
        return ++sealsSincePurge;
    }

    /**
     * Whether no base row at or above {@code floorTs} can be one the view never consumed: a
     * match covers the floor, and no partition was attached to the base after it.
     *
     * @param attachTruncateVersion the base's
     *                              {@code SeqTxnTracker.getPartitionAttachTruncateVersion()}
     */
    public boolean isBaseMatchedFrom(long floorTs, long attachTruncateVersion) {
        return baseMatchTruncateVersion != Numbers.LONG_NULL
                && attachTruncateVersion <= baseMatchTruncateVersion
                && floorTs >= baseMatchFloorTs;
    }

    /**
     * Whether this view's own table carries the {@code (designated timestamp, projected
     * partition key)} dedup keys a sparse repair publication upserts on.
     * <p>
     * The forward path reads it to keep its own commits off those keys - see
     * {@code WalWriter.commitLiveViewWithoutDedup} - which is what lets a view whose output
     * legitimately repeats a pair carry the identity a repair would publish on.
     */
    public boolean isDedupKeyed() {
        return isDedupKeyed;
    }

    public boolean isDropped() {
        return dropped;
    }

    /**
     * @return true from the moment a snapshot freeze is requested until
     * {@link #endCheckpoint()}, spanning both the wait for the refresh latch and
     * the agent's file copy. Refresh turns back off on this rather than on
     * {@link #isFreezeInProgress()} so a continuously busy view cannot starve the
     * agent out of the latch.
     */
    public boolean isFreezeArmed() {
        return freezePending || freezeInProgress;
    }

    /**
     * @return true only while the agent is copying this view's file set. Callers
     * that mutate {@code _lv.s} or advance any LV watermark outside the refresh
     * latch MUST honour this flag and back off until {@link #endCheckpoint()}
     * clears it. Under the latch the handshake already excludes the copy, so the
     * refresh worker backs off on the broader {@link #isFreezeArmed()} instead.
     */
    public boolean isFreezeInProgress() {
        return freezeInProgress;
    }

    /**
     * @return {@code true} once the refresh worker has attempted a head
     * checkpoint restore for this LV (whether the restore succeeded, found
     * no head, or failed on a corrupt file). Single-shot per LV lifetime.
     */
    public boolean isCheckpointRestoreAttempted() {
        return checkpointRestoreAttempted;
    }

    /**
     * @return {@code true} once this LV's restart recovery resolved its derived
     * state, whichever way it got there: a timeline root restore or the
     * applied-base rebuild that covers for one. Remains {@code false} while the
     * attempt has not run, when identity state made it unnecessary, and when the
     * rebuild failed too. This is the necessary half of a restart assertion -
     * {@link #getCheckpointRestoreRoute()} is the half that says which operation
     * actually ran.
     */
    @TestOnly
    public boolean isCheckpointRestoreSucceeded() {
        final int route = checkpointRestoreRoute;
        return route == LiveViewCheckpointRecoveryPhase.ROUTE_TIMELINE_RESTORE
                || route == LiveViewCheckpointRecoveryPhase.ROUTE_FALLBACK_REBUILD
                || route == LiveViewCheckpointRecoveryPhase.ROUTE_UPGRADE_REBUILD;
    }

    /**
     * @return true when this view's checkpoint timeline declares a newer format
     * version than this build implements. The one kind of block that is about the
     * files rather than the history: see {@link #isCheckpointRecoveryBlocked()}. An
     * older version is no block; see {@link #isCheckpointUpgradeRebuildPending()}
     */
    public boolean isCheckpointFormatBlocked() {
        return checkpointRecoveryPhase == LiveViewCheckpointRecoveryPhase.BLOCKED;
    }

    /**
     * @return true when this view's recovery stopped rather than finished - its
     * checkpoint timeline declares a format version this build does not implement,
     * or the rebuild from the applied base that would have covered for an unusable
     * timeline was refused because it would have dropped rows the view retains. Such
     * a view neither refreshes nor publishes, and its checkpoint directory,
     * materialized rows and watermarks are all held as they are; it stays queryable
     * over the rows it already has, and reports as {@code invalid} through
     * {@code live_views().view_status}. It releases its base WAL floor, as an
     * invalid view does. Distinct from {@link #isInvalid()} in one way that matters:
     * the block is re-derived on every start rather than written to {@code _lv.s},
     * so a start whose recovery no longer meets it resumes the view without
     * operator action. {@link #getCheckpointRecoveryPhase()} says which block it is.
     * A rebuild that waits for the base's apply is not a block; see
     * {@link #isCheckpointRebuildDeferred()}
     */
    public boolean isCheckpointRecoveryBlocked() {
        return LiveViewCheckpointRecoveryPhase.isBlocked(checkpointRecoveryPhase);
    }

    /**
     * @return true while this view's whole-view rebuild from the applied base waits
     * for the base table to apply commits the view's table already holds output of.
     * The view is not stopped: it keeps its status and its base WAL floor, and the
     * refresh worker retries the recovery on the apply-lag back-off until the rebuild
     * can run. See {@link LiveViewCheckpointRecoveryPhase#REBUILD_DEFERRED}
     */
    public boolean isCheckpointRebuildDeferred() {
        return checkpointRecoveryPhase == LiveViewCheckpointRecoveryPhase.REBUILD_DEFERRED;
    }

    /**
     * @return true when this view's SELECT failed to compile under the active query engine
     * and refresh is paused in memory pending an automatic in-process compile probe.
     * See {@link LiveViewCheckpointRecoveryPhase#COMPILE_BLOCKED}
     */
    public boolean isSelectCompileBlocked() {
        return checkpointRecoveryPhase == LiveViewCheckpointRecoveryPhase.COMPILE_BLOCKED;
    }

    /**
     * @return true while a retire of this view's checkpoint timeline has run and its
     * {@code _timeline} is still on disk, or the retire could not tell whether it is. See
     * {@link #isCheckpointTimelineRetirePending}. Read on the refresh-worker thread only
     */
    public boolean isCheckpointTimelineRetirePending() {
        return isCheckpointTimelineRetirePending;
    }

    /**
     * @return true while this view, carried over from an older checkpoint format, still
     * owes the rebuild from its base table that replaces its output and retires the older
     * directory. The flag stops nothing: the view's first refresh turn runs the rebuild, or
     * defers it while the base has not applied what the view consumed. Set at catalogue load,
     * cleared once the older {@code _timeline} is gone. The flag survives an invalidation,
     * and the load sets it on an already invalid view too: an invalid view never refreshes,
     * so nothing retires the older {@code _timeline}, and on such a view the flag says only
     * that the file is still on disk. {@code live_views()} does not report it there
     */
    public boolean isCheckpointUpgradeRebuildPending() {
        return isCheckpointUpgradeRebuildPending;
    }

    public boolean isInvalid() {
        return stateReader.isInvalid();
    }

    /**
     * @return the cached lead eligibility (every output column is a type the in-mem
     * tier can store - fixed-width, SYMBOL, STRING, BINARY, VARCHAR or ARRAY - so the
     * tier may serve an un-flushed lead ahead of disk). Meaningful only when
     * {@link #isLeadEligibilityComputed()} returns {@code true}. See
     * {@link #leadEligible}.
     */
    public boolean isLeadEligible() {
        return leadEligible;
    }

    /**
     * @return {@code true} once the first refresh cycle has evaluated
     * {@link #isLeadEligible()} from the compiled SELECT's output schema. The
     * refresh worker computes it once per LV lifetime, then caches it.
     */
    public boolean isLeadEligibilityComputed() {
        return leadEligibilityComputed;
    }

    /**
     * @return whether an armed cooldown still suppresses this view's seal cadence.
     * The clock is read by the caller so a single cycle sees one consistent
     * timestamp across every gate it evaluates.
     */
    public boolean isSealOnCooldown(long nowUs) {
        return sealCooldownUntilUs != Numbers.LONG_NULL && nowUs < sealCooldownUntilUs;
    }

    /**
     * @return {@code true} once the refresh worker has attempted to resume the
     * seed sweep from the timeline's newest root on the first turn of this
     * process (whether a resume point was found or not). Single-shot per
     * process; later turns continue from the in-memory window state + data
     * offset.
     */
    public boolean isSeedResumeAttempted() {
        return seedResumeAttempted;
    }

    /**
     * @return the cached AND of every compiled window function's
     * {@code supportsCheckpointState()}. Meaningful only when
     * {@link #isSnapshotCapabilityComputed()} returns {@code true}.
     */
    public boolean isSnapshotCapability() {
        return snapshotCapability;
    }

    /**
     * @return {@code true} once the first refresh cycle has evaluated
     * {@link #isSnapshotCapability()} from the compiled SELECT's window
     * functions. The refresh worker computes the AND exactly once per LV
     * lifetime, then routes every subsequent cycle through the cached value.
     */
    public boolean isSnapshotCapabilityComputed() {
        return snapshotCapabilityComputed;
    }

    /**
     * @return {@code true} for a minimal, definition-less stub registered when the
     * catalogue load path could not load the on-disk files (a too-new format version,
     * or a torn / corrupt {@code _lv} / {@code _lv.s} with no recoverable state). Such
     * a stub is visible in the catalogue and droppable but never refreshes. See the
     * stub constructor and {@link #getLifecycleState()}.
     */
    public boolean isStub() {
        return stubState != null;
    }

    /**
     * @return {@code true} when the published in-mem slot may still hold pre-O3
     * rows from a both-slots-pinned rebuild skip. While set, the next normal
     * publish drops the retained rows rather than carrying them forward. See
     * {@link #setTierStale(boolean)}.
     */
    public boolean isTierStale() {
        return tierStale;
    }

    /**
     * Whether the compiled factory's window accumulators disagree with the view's
     * durable output. A turn that observes this must rebuild from the applied base
     * before it drains: draining forward would commit cumulative output derived from
     * a runtime the durable tier does not match, and that commit would also reset the
     * flush-retry budget, so the view could never invalidate itself out of it.
     */
    public boolean isWindowStateDirty() {
        return windowStateDirty;
    }

    /**
     * Writes invalidation fields into the in-memory state mirror. The caller is responsible
     * for rewriting {@code _lv.s} via {@link io.questdb.cairo.lv.LiveViewState#append} —
     * this method only updates the in-memory side.
     */
    public void markInvalid(@Nullable CharSequence reason, long invalidationTimestampUs) {
        stateReader.setInvalidationReason(reason);
        stateReader.setInvalidationTimestampUs(invalidationTimestampUs);
        stateReader.setInvalid(true);
        // An invalid view never refreshes again, so a cycle still running over it is
        // producing output nothing will keep. Cut it short rather than let it finish.
        cancelRefresh();
    }

    /**
     * Stops this view against the checkpoint format boundary. The caller has read
     * a newer format version than this build implements and has removed, rewritten
     * and decoded nothing; this makes the refresh worker decline the view, so
     * nothing rebuilds its output from base rows that may no longer be the ones it
     * was built from.
     * <p>
     * Not a durable invalidation - {@code _lv.s.invalid} stays clear, so a build
     * that does implement the format resumes the view with no operator action -
     * but it carries an invalid view's operational properties, because those are
     * the ones an indefinitely stopped view needs. It reports as {@code invalid}
     * through {@code live_views().view_status}, and it releases its base WAL
     * floor: a blocked view's floor never advances, so any hold it takes grows
     * without bound on a base table other writers and views share.
     * <p>
     * That release has a price, and it is the reason to reach for the exit rather
     * than to sit on a block. A blocked view resumes off its own roots only while
     * the base WAL its restore replays is still there; once a purge sweep has
     * moved past it, a later readable build takes the applied-base rebuild
     * instead, which recomputes the view from whatever source rows survive today.
     * The exit is the operator's, not the database's: {@code SHOW CREATE LIVE
     * VIEW}, then {@code DROP LIVE VIEW} and re-CREATE.
     * <p>
     * There is no unblock command, by design: the phase is re-derived from the
     * superblock on every restart, so it clears when - and only when - the format
     * becomes readable.
     */
    public void markCheckpointRecoveryBlocked(@Nullable CharSequence reason) {
        markBlocked(LiveViewCheckpointRecoveryPhase.BLOCKED, reason);
    }

    /**
     * Stops this view because the rebuild from the applied base that its recovery
     * asked for would have dropped rows it retains. The refresh worker calls this
     * from the rebuild's own caller, under the refresh latch, after
     * {@link LiveViewRebuildRestatementGuard} refused the rebuild and before
     * anything durable moved: the view's rows, watermarks and any timeline the
     * rebuild would have retired are as the refusal found them.
     * <p>
     * Everything {@link #markCheckpointRecoveryBlocked} says about the operational
     * properties holds here too - no durable invalidation, {@code invalid} through
     * {@code live_views()}, a released base WAL floor and the price that release
     * has. What differs is what clears it. Nothing in the superblock records this
     * block; a restart re-derives it by running the same recovery, which either
     * restores from a timeline the refusal preserved or asks the guard again over the
     * base it finds. The refusal repeats unless what the guard reads of the backlog
     * changed: a purge sweep took a backlog commit that may have lowered the view's
     * output legitimately - the price of the released floor - a DEDUP change landed
     * on the base behind the backlog, or a dedup history the guard could not read
     * reads again. On a base {@link LiveViewRebuildRestatementGuard} names as able to
     * hide such a commit - a filtering view's deduplicating base - the guard then stands
     * down the row shortfall the commit could confound, the history floor and the lost
     * partition check still refuse, and a rebuild neither refuses follows the base table.
     * A view over a materialized view never takes this block: the guard stands down for
     * every rebuild over one.
     */
    public void markCheckpointRebuildBlocked(@Nullable CharSequence reason) {
        markBlocked(LiveViewCheckpointRecoveryPhase.REBUILD_BLOCKED, reason);
    }

    /**
     * Pauses refresh in memory after the view's SELECT failed to compile or produced an
     * unsupported plan shape, without invalidating the view on disk or cancelling refresh
     * permanently. The refresh worker re-probes compilation after {@code nextProbeUs} so
     * repairing a broken dependency resumes refresh in-process without a restart.
     */
    public void markSelectCompileBlocked(@Nullable CharSequence reason, long nextProbeUs) {
        // Reason and deadline first so any reader observing COMPILE_BLOCKED sees both.
        // Deliberately leaves refreshCancelled untouched: refreshCancelled is terminal and
        // would block in-process recovery once the compile error clears.
        checkpointRecoveryReason = reason == null ? null : reason.toString();
        compileBlockedRetryNotBeforeUs = nextProbeUs;
        checkpointRecoveryPhase = LiveViewCheckpointRecoveryPhase.COMPILE_BLOCKED;
    }

    /**
     * Records that this view's whole-view rebuild from the applied base waits for the
     * base table to apply commits the view's table holds output of. The refresh
     * worker calls this under the refresh latch, from the deferral itself, once per
     * target: the retries the apply-lag back-off paces keep the reason it published.
     * <p>
     * Unlike the two blocks this cuts nothing short and stops nothing - the deferral
     * already ended the turn before anything moved - and it never replaces a block:
     * a blocked view's refresh is declined before any recovery could defer.
     * {@link #clearCheckpointRebuildDeferred()} ends it.
     */
    public void markCheckpointRebuildDeferred(CharSequence reason) {
        if (isCheckpointRecoveryBlocked()) {
            return;
        }
        // Reason first, as for a block: a reader that sees the phase sees its reason.
        checkpointRecoveryReason = reason.toString();
        checkpointRecoveryPhase = LiveViewCheckpointRecoveryPhase.REBUILD_DEFERRED;
    }

    /**
     * Records that a retire of this view's checkpoint timeline left {@code _timeline} on disk, or
     * could not tell whether it did. The refresh worker calls this under the refresh latch, from the
     * retire itself, when it finds {@code _timeline} after the unlink or cannot check.
     * {@link #clearCheckpointTimelineRetirePending()} ends it.
     */
    public void markCheckpointTimelineRetirePending() {
        isCheckpointTimelineRetirePending = true;
    }

    /**
     * Records that this view's checkpoint timeline declares an older format version, which
     * this build does not read, and that the view owes a rebuild from its base table. The
     * catalogue load calls this before the refresh worker has seen the view, after a
     * reconciliation that removed and decoded nothing.
     * <p>
     * Unlike {@link #markCheckpointRecoveryBlocked} this stops nothing: the view keeps its
     * status, its base WAL floor and its place in the refresh rotation, and its first refresh
     * turn runs the rebuild. {@link #clearCheckpointUpgradeRebuildPending()} ends it.
     *
     * @param fromFormatVersion the format version the older timeline declares
     */
    public void markCheckpointUpgradeRebuildPending(int fromFormatVersion) {
        // Reason first: a reader that sees the flag sees its reason.
        checkpointUpgradeRebuildReason = "checkpoint timeline format version " + fromFormatVersion
                + " was written by an older build (supported version " + LiveViewCheckpointSuperblock.SLOT_FORMAT_VERSION
                + "); the view rebuilds from its base table on its first refresh and then checkpoints in the supported format."
                + " Rows the base table no longer holds, after TTL, DROP/DETACH PARTITION or TRUNCATE, are not rebuilt";
        isCheckpointUpgradeRebuildPending = true;
    }

    /**
     * Marks the view dropped and cancels its refresh, under the instance monitor. The out-of-band writers of _lv.s,
     * {@code CairoEngine.invalidateLiveView} and {@code invalidateLiveViewsForBaseTable0}, check {@link #isDropped()}
     * and write under this monitor, so one that holds it finishes its write, file released, before this returns, and
     * one that takes it later finds the view dropped and writes nothing. The caller tears the view's files down only
     * after it has also fenced the refresh worker with {@link #fenceRefresh()}, which it calls after this returns,
     * never under this monitor: a refresh turn takes the refresh latch first and this monitor second.
     * <p>
     * Unlike {@link #markDroppedAndAwaitCheckpoint()} it does not wait for a checkpoint freeze: the rollback of a
     * failed CREATE LIVE VIEW removes a directory whose name never committed, which no checkpoint copies.
     */
    public void markAsDropped() {
        synchronized (this) {
            dropped = true;
            cancelRefresh();
        }
    }

    /**
     * DROP side of the checkpoint/drop handshake, the counterpart to
     * {@link #startCheckpoint(SqlExecutionCircuitBreaker)}. Marks the view dropped and then waits out any
     * in-progress {@code DatabaseCheckpointAgent} freeze, both under the instance
     * monitor so the two interlock:
     * <ul>
     *     <li>if this runs first, a later {@link #startCheckpoint(SqlExecutionCircuitBreaker)} observes
     *     {@code dropped} under the same monitor and refuses the freeze (returns
     *     {@code false}), so the agent skips the view;</li>
     *     <li>if a freeze is already published, this parks in {@link #waitForUnfrozen()}
     *     until the agent's {@link #endCheckpoint()} clears it.</li>
     * </ul>
     * Once it returns, no checkpoint file copy for this view can be in flight, so the
     * caller may safely tear the view's files down. This settles only the checkpoint
     * race; the caller must still {@link #fenceRefresh()} afterwards to quiesce the
     * refresh worker.
     */
    public void markDroppedAndAwaitCheckpoint() {
        synchronized (this) {
            dropped = true;
            // Trip the breaker before waiting on anything: the fenceRefresh() that follows
            // this call waits until the in-flight cycle releases the latch, and an
            // unlocalized rebuild scanning a large base holds it for as long as that scan
            // takes. Cancelling first makes that cycle unwind at its next breaker
            // consultation rather than at the end of its scan.
            cancelRefresh();
            waitForUnfrozen();
        }
    }

    /**
     * Prepares the view for a recompile of its SELECT. Frees the compiled-SQL
     * artifacts so the next factory use ({@code ensureCompiledFactory}) recompiles
     * them against the base table's current metadata, at identity. Two callers
     * need that:
     * <ul>
     *     <li>a base metadata version that drifted from the cached compiled factory
     *     (a schema change that does not touch referenced columns - those invalidate
     *     the view instead), whose factory no longer matches the base reader's
     *     column layout;</li>
     *     <li>a restore from the checkpoint timeline while the view is refreshing,
     *     which needs the runtime a restart starts from.</li>
     * </ul>
     * Window state accumulated in the old factory's functions is lost with it; the
     * caller must put it back (timeline restore, head-miss replay or seed resume)
     * before resuming incremental processing. The in-memory tier is deliberately
     * kept: the view's own projection is unchanged and reads keep serving through
     * it.
     * <p>
     * Must be called on the refresh worker under the refresh latch.
     */
    public void prepareForRecompile() {
        // Before anything is freed. A parked repair borrowed the very window functions and
        // anchor window below, both to replay through and to hold the pre-repair state its
        // overlay took aside; a session outliving them would restore into freed objects, and
        // a resumed turn would continue a half-finished replay through a factory rebuilt at
        // identity. The snapshot the candidate pinned is still fine; the runtime its replay
        // was standing in is not, so the candidate goes and a later turn replans.
        discardSuspendedRepair();
        // Frees only the compiled artifacts, keeping the in-memory tier AND the per-view tracker:
        // the tier stays queryable and stays charged to the tracker across the recompile, and the
        // rebuilt factory recharges the same tracker (so the refresh memory limit still accounts
        // the surviving tier). Freeing the tracker here would strand the still-charged tier.
        freeCompiledArtifacts();
        storedRowCopier = null;
        storedRowCopierMetadataVersion = -1;
    }

    /**
     * Stamps the elapsed micros of the restart restore-from-head that just ran.
     * Single-shot per LV lifetime, called by the refresh worker after
     * {@code tryRestoreFromTimeline} returns (regardless of outcome). See
     * {@link #headCheckpointRestoreMicros}.
     */
    public void recordCheckpointRestoreMicros(long durationUs) {
        this.headCheckpointRestoreMicros = durationUs;
    }

    /**
     * Records that a refresh cycle stopped because the base table has not applied
     * {@code targetSeqTxn} yet, and holds the view back until {@code deferUntilUs}.
     * <p>
     * The target goes down before the floor, so a pre-latch guard that sees the floor also
     * sees the target it may clear the floor early against. The episode stamp goes down
     * last and only once: the retries the floor paces keep the stamp the first deferral
     * wrote, so {@code live_views()} reports how long the view has been unable to make
     * progress rather than how long ago it last retried. {@link #clearApplyLagDeferral()}
     * ends the episode.
     * <p>
     * Every caller runs under the refresh latch; see
     * {@link io.questdb.cairo.lv.LiveViewRefreshJob#armApplyLagDeferral}.
     */
    public void armApplyLagDeferral(long targetSeqTxn, long deferUntilUs, long nowUs) {
        applyLagDeferTargetSeqTxn = targetSeqTxn;
        applyLagDeferUntilUs = deferUntilUs;
        if (applyLagDeferSinceUs == Numbers.LONG_NULL) {
            applyLagDeferSinceUs = nowUs;
        }
    }

    /**
     * Records that a base-table notification asked this view to reach {@code seqTxn} and its own
     * refresh call reported no work with the refresh-retry backoff armed: the backoff held the
     * view back, or the call's turn faulted, and armed the backoff, before it started any work the
     * call reports - the drain, the seed sweep, a parked repair, an owed window-state recovery or
     * the lead flush. The fallback scan drives the view that far once the deadline passes. A turn
     * that faults once any of those has started reports work, even when the fault strikes before
     * the drain feeds its first row, so its notification never reaches here. Keeps the highest
     * such seqTxn; lock-free, and safe from any worker.
     * {@link #retireRefreshRetryTarget} forgets it once it is no longer owed.
     */
    public void deferRefreshRetryTarget(long seqTxn) {
        long current;
        do {
            current = refreshRetryDeferredSeqTxn.get();
            if (current >= seqTxn) {
                return;
            }
        } while (!refreshRetryDeferredSeqTxn.compareAndSet(current, seqTxn));
    }

    /**
     * Holds this view back from the refresh workers after a faulting turn: no worker
     * re-drives it before {@code nowUs} plus a wait that starts at {@code baseMicros} and
     * doubles with each consecutive faulting turn, up to {@code maxMicros}. The streak
     * stops growing at the cap, so it cannot overflow however long a fault lasts. The next
     * successful cycle ends the backoff ({@link #recordRefreshSuccess()}).
     * <p>
     * Not every fault arms it. The job's {@code handleRefreshFailure} arms it for a fault it
     * charges to a flush-retry budget and that leaves the view valid, unless the recovery left a
     * repair parked. A cancellation, a read-only-gate refusal, a base metadata drift the recompile
     * recovered, a fault whose recovery moved the view forward, stopped it or deferred on the
     * base's apply lag, a breach of the view's own refresh memory limit and a fault that exhausts
     * a budget all return before it.
     * <p>
     * Every caller runs under the refresh latch; see
     * {@link io.questdb.cairo.lv.LiveViewRefreshJob}.
     */
    public void armRefreshRetryBackoff(long nowUs, long baseMicros, long maxMicros) {
        final long waitUs = Math.min(maxMicros, baseMicros << refreshRetryBackoffStreak);
        if (waitUs < maxMicros) {
            refreshRetryBackoffStreak++;
        }
        refreshRetryNotBeforeUs = nowUs + waitUs;
    }

    /**
     * Ends this view's apply-lag wait, on every path that ends it: a cycle that drained,
     * a turn that reached a fault of its own, an invalidation and a drop. Clears the
     * episode stamp before the target it goes with, so a reader that takes the target
     * first and the stamp second never pairs a live stamp with a target from before it;
     * see {@link #applyLagDeferSinceUs}. Clears the back-off floor with them, because a
     * view that is no longer waiting has nothing to be paced against.
     * <p>
     * Idempotent, and every caller runs under the refresh latch.
     */
    public void clearApplyLagDeferral() {
        applyLagDeferSinceUs = Numbers.LONG_NULL;
        applyLagDeferUntilUs = Numbers.LONG_NULL;
        applyLagDeferTargetSeqTxn = Numbers.LONG_NULL;
    }

    /**
     * Ends the back-off window alone, leaving the episode standing. The refresh worker
     * calls this from its authoritative under-latch check once the floor has elapsed or
     * the base has applied past the target, so the next turn runs; whether the view is
     * still waiting is that turn's answer to give, and until it gives one the episode is
     * what {@code live_views()} reports. See
     * {@link io.questdb.cairo.lv.LiveViewRefreshJob#isApplyLagDeferred}.
     */
    public void clearApplyLagDeferFloor() {
        applyLagDeferUntilUs = Numbers.LONG_NULL;
    }

    /**
     * Ends a rebuild deferral, leaving any other phase as it is. The refresh worker
     * calls this under the refresh latch whenever the deferral stops describing the
     * view: the base applied far enough for the rebuild to run, a recovery succeeded,
     * or the view was invalidated or dropped and so waits for nothing.
     */
    public void clearCheckpointRebuildDeferred() {
        if (checkpointRecoveryPhase == LiveViewCheckpointRecoveryPhase.REBUILD_DEFERRED) {
            // Reason first, as on the way in. A reader that reads the phase before the
            // reason can then see the phase without its reason, which says less than it
            // should, but never a reason once the phase is gone.
            checkpointRecoveryReason = null;
            checkpointRecoveryPhase = LiveViewCheckpointRecoveryPhase.NONE;
        }
    }

    /**
     * Ends a {@link LiveViewCheckpointRecoveryPhase#COMPILE_BLOCKED} pause after a
     * compile probe succeeded under the refresh latch.
     */
    public void clearSelectCompileBlocked() {
        if (checkpointRecoveryPhase == LiveViewCheckpointRecoveryPhase.COMPILE_BLOCKED) {
            checkpointRecoveryReason = null;
            compileBlockedRetryNotBeforeUs = Numbers.LONG_NULL;
            checkpointRecoveryPhase = LiveViewCheckpointRecoveryPhase.NONE;
        }
    }

    /**
     * Ends the pending upgrade rebuild. The refresh worker calls this under the refresh latch
     * once a retire has removed the older {@code _timeline}, whichever retire that was: the
     * upgrade rebuild's own, a seed sweep's, or the one repeated seal failures take. Until
     * then the older superblock is still on disk, a restart would re-derive the pending
     * rebuild from it, and so the flag stays.
     */
    public void clearCheckpointUpgradeRebuildPending() {
        // Flag first, reason second, the reverse of the way in.
        isCheckpointUpgradeRebuildPending = false;
        checkpointUpgradeRebuildReason = null;
    }

    /**
     * Releases this primary's local timeline WAL-retention ownership, and with it
     * every figure describing the generation that ownership referred to. The
     * caller has just removed the timeline, so reporting the retired
     * generation's shape would outlive the files it measured.
     */
    public void clearCheckpointTimelineOwnership() {
        checkpointTimelineWalPurgeFloor = Numbers.LONG_NULL;
        checkpointTimeline = EMPTY_CHECKPOINT_TIMELINE;
        checkpointDataSegmentCount = Numbers.LONG_NULL;
        checkpointObsoleteSegmentBytes = Numbers.LONG_NULL;
        checkpointLastLookupDepth = Numbers.LONG_NULL;
    }

    /**
     * Ends what {@link #markCheckpointTimelineRetirePending()} recorded. The refresh worker calls
     * this under the refresh latch, from a retire that finds {@code _timeline} gone.
     */
    public void clearCheckpointTimelineRetirePending() {
        isCheckpointTimelineRetirePending = false;
    }

    /**
     * Forgets the checkpoint cadence and every repair root, for a retire: the fresh history
     * restarts checkpoint ids at zero, and its first root is a cadence root.
     */
    public void clearCheckpointCadenceRoots() {
        lastCadenceRootWrittenUs = Numbers.LONG_NULL;
        rowsSinceLastCadenceRoot = 0;
        checkpointRepairRootIds.clear();
    }

    /**
     * Forgets the repair roots a truncate dropped: every one above the head the truncate left.
     */
    public void forgetCheckpointRepairRootsAbove(long headCheckpointId) {
        for (int i = checkpointRepairRootIds.size() - 1; i >= 0; i--) {
            if (checkpointRepairRootIds.getQuick(i) > headCheckpointId) {
                checkpointRepairRootIds.removeIndex(i);
            }
        }
    }

    /**
     * Ends this view's refresh-retry backoff and resets the streak that sizes it, so the
     * next fault starts again from the shortest wait. Idempotent, and every caller runs
     * under the refresh latch. See {@link #armRefreshRetryBackoff}.
     */
    public void clearRefreshRetryBackoff() {
        refreshRetryBackoffStreak = 0;
        refreshRetryNotBeforeUs = Numbers.LONG_NULL;
    }

    /**
     * Forgets the newest seed boundary, putting the seed cadence back on its
     * first-checkpoint trigger. Called when the sweep retires the boundaries it
     * sealed - on completion, and when a resume is abandoned for a re-sweep from
     * offset zero.
     */
    public void clearSeedCheckpoint() {
        this.seedCheckpointDataOffset = Numbers.LONG_NULL;
        this.seedCheckpointMaxTs = Numbers.LONG_NULL;
        this.lastCheckpointWrittenUs = Numbers.LONG_NULL;
    }

    /**
     * Forgets where the seed sweep stands, which the resume's position check finds on the
     * snapshot the sweep pins next. Until it does, the sweep feeds no row.
     */
    public void clearSeedPosition() {
        setSeedPosition(Numbers.LONG_NULL, Numbers.LONG_NULL, 0, 0);
    }

    /**
     * Hands the outcome {@link #recordCheckpointRepairOutcome(int, int)} settled at
     * planning time to the catalogue. The refresh worker calls it once per repair, at
     * replay completion and <b>after</b> the {@code o3_*} row counters that repair moved,
     * so a reader of {@code live_views()} that sees the new disposition sees the rows it
     * cost too. A repair that never completes - it parked and its candidate was
     * discarded, or it threw - publishes nothing and leaves the previous repair's outcome
     * standing, which is what "the view's last repair" means.
     * <p>
     * The assertion pins that "after" against a later refactor: both call sites bump their
     * counters in the same straight-line block that publishes, so every publish is dominated
     * by a bump and the guard cannot fire on a repair that yields, parks, unwinds, throws or
     * is discarded - none of those reach this method at all. It arms on the bump having
     * happened rather than on what it carried, so a repair that legitimately moved zero rows
     * still passes. Moving a publish above its counters is what fails it.
     * See {@link #checkpointRepairOutcome}.
     */
    public void publishCheckpointRepairOutcome() {
        assert hasCheckpointRepairPublishArming()
                : "publish the repair disposition after the o3_* counters that repair moved";
        checkpointRepairOutcome = checkpointRepairPlannedOutcome;
    }

    /**
     * Publishes what the last lifecycle reconciliation's purge sweep found while
     * walking the pinned generation's segment catalogue.
     */
    public void recordCheckpointGcSweep(long liveSegmentCount, long obsoleteSegmentBytes) {
        checkpointDataSegmentCount = liveSegmentCount;
        checkpointObsoleteSegmentBytes = obsoleteSegmentBytes;
    }

    /**
     * Publishes the depth of a timeline point lookup. Callers pass the value the
     * lookup itself reported rather than a later reader's, since one reader's
     * counter is overwritten by its next navigation.
     */
    public void recordCheckpointLookupDepth(long lookupDepth) {
        checkpointLastLookupDepth = lookupDepth;
    }

    /**
     * Records that the applied-base rebuild started. Bumped where the rebuild
     * begins rather than where it ends, so an attempt that threw still counts: the
     * point of the counter is that a restart which restored off its published roots
     * started none at all. See {@link #checkpointRebuildAttempts}.
     */
    public void recordCheckpointRebuildAttempt() {
        checkpointRebuildAttempts++;
    }

    /**
     * Records that a localized repair could not publish its splice, which retires
     * the timeline and leaves the next seal to open a fresh history.
     */
    public void recordCheckpointRepairFailure() {
        checkpointRepairFailures++;
    }

    /**
     * Records what one out-of-order repair decided: the executor it selected and the
     * {@code LiveViewCheckpointRepairPlan.DENIAL_*} code naming why it reads more than a
     * localized rebuild would. The refresh worker calls it once per planned repair, so a
     * suspended repair that continues in a later turn keeps what its planning turn
     * decided. The catalogue reports none of it until
     * {@link #publishCheckpointRepairOutcome()} hands it over at replay completion.
     * See {@link #checkpointRepairPlannedOutcome}.
     */
    public void recordCheckpointRepairOutcome(int disposition, int denialReason) {
        checkpointRepairPlannedOutcome = ((long) disposition << 32) | (denialReason & 0xffff_ffffL);
    }

    /**
     * Records that a suspended repair session continued in a later refresh turn.
     */
    public void recordCheckpointRepairResume() {
        checkpointRepairResumes++;
    }

    /**
     * Records one published repair splice: the roots it re-versioned and the
     * bytes it wrote.
     */
    public void recordCheckpointRepairSplice(long rootsVersioned, long newBytes) {
        checkpointRepairRootsVersioned += rootsVersioned;
        checkpointRepairNewBytes += newBytes;
    }

    /**
     * Records that the restart recovery attempt left this view without derived
     * state: the timeline restore failed and the applied-base rebuild that covers
     * for it failed too. The caller stamps the pending invalidation reason that
     * takes the view out of service; this only names the route for an observer.
     */
    public void recordCheckpointRestoreBlocked() {
        checkpointRestoreRoute = LiveViewCheckpointRecoveryPhase.ROUTE_BLOCKED;
    }

    /**
     * Records that the refresh worker declined this view's restart recovery
     * because its timeline declares a newer format version than this build
     * implements. Emitted from the turn that declined, so the route names a
     * decision that was actually taken rather than one derived from a flag.
     * <p>
     * Every turn over a blocked view declines it, and the idle scan takes many.
     * The store is therefore conditional: repeating it would write the same value
     * to a field several workers read on every pass, for nothing.
     */
    public void recordCheckpointUpgradeBlocked() {
        if (checkpointRestoreRoute != LiveViewCheckpointRecoveryPhase.ROUTE_UPGRADE_BLOCKED) {
            checkpointRestoreRoute = LiveViewCheckpointRecoveryPhase.ROUTE_UPGRADE_BLOCKED;
        }
    }

    /**
     * Records that the restart's applied-base rebuild was refused before it
     * committed, because recomputing from the base would have dropped rows the view
     * retains. Emitted from the rebuild's catch of that refusal, beside the
     * {@link LiveViewCheckpointRecoveryPhase#REBUILD_BLOCKED} phase it goes with.
     */
    public void recordCheckpointRestoreRebuildBlocked() {
        checkpointRestoreRoute = LiveViewCheckpointRecoveryPhase.ROUTE_REBUILD_BLOCKED;
    }

    /**
     * Records that the applied-base rebuild finished and the view's derived state
     * came from the base table rather than from a published root. No generation or
     * checkpoint id goes with it: the rebuild retired the timeline before its
     * replacement committed, so there is no root to name.
     */
    public void recordCheckpointRestoreRebuilt() {
        checkpointRestoreRoute = LiveViewCheckpointRecoveryPhase.ROUTE_FALLBACK_REBUILD;
    }

    /**
     * Records that the rebuild an older checkpoint format asks for finished, and that the
     * view's derived state came from the base table. Emitted from the branch that ran it.
     * No generation or checkpoint id goes with it: this build never read the older roots.
     */
    public void recordCheckpointRestoreUpgradeRebuilt() {
        checkpointRestoreRoute = LiveViewCheckpointRecoveryPhase.ROUTE_UPGRADE_REBUILD;
    }

    /**
     * Records that the restart restored this view's window state from a published
     * timeline root, and which root that was. Called only from the branch that
     * completed the restore, so the route can never name work that did not run.
     *
     * @param generation   the generation the timeline reader selected under its pin
     * @param checkpointId the logical id of the root within that generation
     */
    public void recordCheckpointRestoreRestored(long generation, long checkpointId) {
        checkpointRestoreGeneration = generation;
        checkpointRestoreCheckpointId = checkpointId;
        checkpointRestoreRoute = LiveViewCheckpointRecoveryPhase.ROUTE_TIMELINE_RESTORE;
    }

    /**
     * Records one seal refused because the emitted-row counter and the durable row
     * count disagreed. See {@link #checkpointRowCountMismatches}.
     */
    public void recordCheckpointRowCountMismatch() {
        checkpointRowCountMismatches++;
    }

    /**
     * Records one restore from the checkpoint timeline that the refresh worker ran
     * while refreshing, called only from the branch that finished it. See
     * {@link #checkpointRuntimeRestores}.
     */
    public void recordCheckpointRuntimeRestore() {
        checkpointRuntimeRestores++;
    }

    /**
     * Records that this view retired its whole timeline, whichever seam did it. See
     * {@link #checkpointTimelineResets}.
     */
    public void recordCheckpointTimelineReset() {
        checkpointTimelineResets++;
    }

    /**
     * Adds one publication's capture ledger to this instance's lifetime totals. Called by
     * the refresh worker after the publication that produced the ledger is durable, while it
     * is still the newest one the writer performed - the ledger is the writer's flyweight and
     * is cleared by its next publication.
     */
    public void recordCheckpointCapture(@NotNull LiveViewCheckpointCaptureLedger ledger) {
        checkpointCaptureLedger.add(ledger);
    }

    /**
     * Mirrors the shape of a timeline generation this view just committed or
     * adopted. See {@link #checkpointTimeline}.
     */
    public void recordCheckpointTimelineStats(@Nullable LiveViewCheckpointTimelineStats stats) {
        checkpointTimeline = stats == null
                ? EMPTY_CHECKPOINT_TIMELINE
                : new long[]{
                stats.getGeneration(),
                stats.getEntryCount(),
                stats.getNormalizedBaseSeqTxn(),
                stats.getLogicalStateBytes(),
                stats.getPhysicalBytes(),
                stats.getRowPositionDeltaBytes(),
                stats.getOldestRetainedGeneration(),
                stats.getLastWriteNewBytes()
        };
    }

    /**
     * Publishes the WAL floor derived from a successfully committed timeline
     * generation, or adopts the same durable value during startup. Callers must
     * never pass a candidate computed before the superblock commit point.
     */
    public void recordCheckpointTimelineWalPurgeFloor(long walPurgeFloor) {
        if (walPurgeFloor < 0) {
            throw CairoException.critical(0)
                    .put("live view checkpoint timeline WAL floor must be non-negative");
        }
        checkpointTimelineWalPurgeFloor = walPurgeFloor;
    }

    /**
     * Stamps the elapsed micros of the head-checkpoint write that just completed.
     * Called by the refresh worker at the tail of {@code maybeWriteHeadCheckpoint}
     * after the timeline generation is published. See
     * {@link #headCheckpointWriteMicros}.
     */
    public void recordCheckpointWriteMicros(long durationUs) {
        this.headCheckpointWriteMicros = durationUs;
    }

    /**
     * Records the root a seal appended. A root whose id is at or below the newest tracked id
     * opened a fresh history, since ids only grow within one, so every tracked id named a root
     * of the history it replaced. The root the seal replaced and the one it removed go from the
     * repair roots, and the appended one joins them when it is a repair root.
     *
     * @param droppedCheckpointId the head the seal replaced, or {@link Numbers#LONG_NULL}
     * @param removedCheckpointId the second-newest root the seal removed, or
     *                            {@link Numbers#LONG_NULL}
     */
    public void recordCheckpointRootAppended(
            long checkpointId,
            long droppedCheckpointId,
            long removedCheckpointId,
            boolean isRepairRoot
    ) {
        final int n = checkpointRepairRootIds.size();
        if (n > 0 && checkpointId <= checkpointRepairRootIds.getQuick(n - 1)) {
            checkpointRepairRootIds.clear();
        }
        checkpointRepairRootIds.remove(droppedCheckpointId);
        checkpointRepairRootIds.remove(removedCheckpointId);
        if (isRepairRoot) {
            checkpointRepairRootIds.add(checkpointId);
        }
    }

    /**
     * Records a seed or a whole-range repair that wrote every stored row at and above
     * {@code floorTs} from one read of the base at {@code truncateVersion}. The match it
     * replaces still covers its own floor when no partition was attached after it: any attach
     * at or below {@code truncateVersion} was on record before that read began. So the floor
     * falls to the lower of the two then, and moves to {@code floorTs} otherwise.
     *
     * @param attachTruncateVersion the base's
     *                              {@code SeqTxnTracker.getPartitionAttachTruncateVersion()}
     */
    public void recordBaseMatch(long truncateVersion, long floorTs, long attachTruncateVersion) {
        if (isBaseMatchedFrom(Long.MAX_VALUE, attachTruncateVersion)) {
            baseMatchFloorTs = Math.min(baseMatchFloorTs, floorTs);
        } else {
            baseMatchFloorTs = floorTs;
        }
        baseMatchTruncateVersion = truncateVersion;
    }

    /**
     * Records a cadence root: restarts the checkpoint cadence's clock and row count.
     */
    public void recordCadenceRootWritten(long writtenUs) {
        lastCadenceRootWrittenUs = writtenUs;
        rowsSinceLastCadenceRoot = 0;
    }

    /**
     * Records a refresh-cycle failure whose window state a recovery put back where the view's
     * durable output is, without moving the view past the commits the fault stopped. Stamps the
     * start of the failure streak if none is running, and leaves the consecutive-failure counter
     * alone, so only the duration term of the flush retry budget in
     * {@link io.questdb.cairo.lv.LiveViewRefreshJob} bounds such failures: a fault the recovery
     * answered gets the whole duration budget to clear, and a later failure the counter does
     * measure does not find the count already spent. The job's refresh-retry backoff paces these
     * turns as it paces a fault charged to the count ({@link #armRefreshRetryBackoff}), except a
     * turn whose recovery left a repair parked, which the job does not hold back.
     */
    public void recordRecoveredRefreshFailure(long nowUs) {
        if (flushRetryStartUs == Numbers.LONG_NULL) {
            flushRetryStartUs = nowUs;
        }
    }

    /**
     * Ends the pause an operator's suspension of the view's WAL held it in ({@link #markWalSuspensionPause}),
     * once a refresh turn runs again, and keeps the pause out of the duration term of a flush-retry streak
     * that began before it: the streak's start moves forward by the time from the first pass that saw the
     * suspension to this turn. The shift never shortens the budget - it stops at {@code nowUs}, and a clock
     * behind the stamp shifts nothing - and the count term is untouched. Called by the refresh worker under
     * the refresh latch.
     */
    public void endWalSuspensionPause(long nowUs) {
        final long pauseStartUs = walSuspensionPauseStartUs;
        if (pauseStartUs == Numbers.LONG_NULL) {
            return;
        }
        walSuspensionPauseStartUs = Numbers.LONG_NULL;
        if (flushRetryStartUs != Numbers.LONG_NULL) {
            flushRetryStartUs = Math.min(nowUs, flushRetryStartUs + Math.max(0, nowUs - pauseStartUs));
        }
    }

    /**
     * Records that a refresh worker held the view because an operator suspended its WAL (SUSPEND WAL, or
     * its listing in cairo.wal.apply.suspended.tables), keeping the first such pass's time until
     * {@link #endWalSuspensionPause} ends the pause. Any worker may call it, without the refresh latch.
     */
    public void markWalSuspensionPause(long nowUs) {
        if (walSuspensionPauseStartUs == Numbers.LONG_NULL) {
            walSuspensionPauseStartUs = nowUs;
        }
    }

    /**
     * Records a refresh-cycle failure. Increments the consecutive-failure counter
     * and stamps the start of the failure streak (used by the flush retry budget
     * in {@link io.questdb.cairo.lv.LiveViewRefreshJob}).
     */
    public void recordRefreshFailure(long nowUs) {
        if (flushRetryStartUs == Numbers.LONG_NULL) {
            flushRetryStartUs = nowUs;
        }
        flushRetryCount++;
    }

    /**
     * Records that a refresh cycle threw, whatever the job goes on to do about it (self-heal,
     * recompile, back off, or invalidate). Separate from {@link #recordRefreshFailure(long)}, which
     * several recovery paths deliberately never reach. See {@link #refreshFaultCount}.
     */
    public void recordRefreshFault() {
        refreshFaultCount++;
    }

    /**
     * Resets the consecutive-failure counter and the streak start. Called after each
     * successful refresh cycle so the retry budget is per-streak, not lifetime. Ends the
     * refresh-retry backoff with them, and retires a held-back notification target the cycle
     * reached ({@link #retireRefreshRetryTarget}). Also clears any armed apply-lag defer floor:
     * a cycle that drained cleanly proves the transient base-apply lag has passed, so the pre-latch
     * throttle in {@link io.questdb.cairo.lv.LiveViewRefreshJob#refreshInstance} should stop
     * short-circuiting this view - and ends a rebuild deferral, for the same reason.
     * <p>
     * Does <em>not</em> clear {@code writerStallStartUs}: stall is a property of
     * the in-mem tier's slot pinning, not of refresh-cycle success. A zero-row
     * cycle ({@code populateTier && appendedRows == 0}) skips
     * {@code publishToInMemoryTier} entirely, but if the slot remained pinned
     * by a long-running reader the stall is still happening; clearing here
     * would understate it. The clear lives on the populate-tier success
     * path in {@link io.questdb.cairo.lv.LiveViewRefreshJob#publishToInMemoryTier}
     * where we know the writer made tier progress.
     */
    public void recordRefreshSuccess() {
        flushRetryCount = 0;
        flushRetryStartUs = Numbers.LONG_NULL;
        // The cycle got past whatever faulted, so the next fault waits the shortest backoff.
        clearRefreshRetryBackoff();
        // A held-back notification the cycle reached is served. One above where the cycle
        // stopped stays owed to the next pass, such as after a turn that yielded on its budget; the
        // fallback scan retires it after a turn that got the view no closer to it.
        retireRefreshRetryTarget(getRefreshReachedSeqTxn());
        clearApplyLagDeferral();
        // A rebuild deferral is the same lag seen from a recovery, and a cycle that
        // succeeded settled the debt it was waiting to pay.
        clearCheckpointRebuildDeferred();
    }

    /**
     * Records a failed seal and reports the streak it belongs to. The caller uses
     * the streak to decide when to pause the seal over the intact timeline, and when
     * the failure has outlasted that pause, at which point releasing the WAL purge
     * floor arms costs less than holding them for a recovery state that will never be
     * written.
     *
     * @return consecutive failed seals including this one
     */
    public int recordSealFailure() {
        checkpointSealFailures++;
        return ++sealFailureStreak;
    }

    /**
     * Records a successful cadence seal, clearing both the failure streak and any
     * armed cooldown. A seal that succeeds proves the fault was transient - or that
     * the ring shrank back under whatever bound rejected it - so the view returns to
     * the configured cadence immediately rather than serving out the backoff.
     * Deliberately leaves {@link #checkpointSealFailures} alone: it is a lifetime
     * total, not a streak.
     */
    public void recordSealSuccess() {
        sealFailureStreak = 0;
        sealCooldownUntilUs = Numbers.LONG_NULL;
    }

    /**
     * Records a sealed seed boundary: stamps the sweep's base data-cursor row
     * offset, the boundary timestamp, and the write time. The seed cadence keys
     * off the offset delta (not {@link #rowsSinceLastCheckpointWritten}, which
     * the steady head owns), so this does not touch the steady head metadata or
     * the steady cadence counter.
     * <p>
     * A resume passes {@link Numbers#LONG_NULL} for {@code writtenUs}: the
     * restored boundary was sealed by an earlier process, so the duration
     * trigger has no baseline until this one seals its own.
     */
    public void recordSeedCheckpointWritten(long dataOffset, long maxTs, long writtenUs) {
        this.seedCheckpointDataOffset = dataOffset;
        this.seedCheckpointMaxTs = maxTs;
        this.lastCheckpointWrittenUs = writtenUs;
        if (writtenUs != Numbers.LONG_NULL) {
            relaxAdaptiveCheckpointCadenceOnSeal();
        }
    }

    /**
     * Records that a recovery put the window state back where the view's durable output is
     * after a refresh fault. Ends an apply-lag wait and a rebuild deferral, as
     * {@link #recordRefreshSuccess()} does, because the recovery settled the debt they were
     * waiting to pay. Unlike it, leaves the flush-retry streak standing: a recovery that puts the
     * view back in front of the commits the fault stopped proves nothing about the fault, so only
     * a turn that gets past them does. The caller ends the streak itself when the recovery moved
     * the view forward instead.
     */
    public void recordWindowStateRecovered() {
        clearApplyLagDeferral();
        clearCheckpointRebuildDeferred();
    }

    /**
     * Restarts the {@link #getMinSeenTsSinceCheckpoint()} window. Called once a
     * checkpoint root has been published, so the next seal measures only the
     * rows fed after it. {@link #setHeadCheckpoint} does the same for a cadence
     * seal; a seed root is published without touching the head, which is why the
     * seal path resets explicitly rather than relying on that.
     */
    public void resetMinSeenTsSinceCheckpoint() {
        minSeenTsSinceCheckpoint = Long.MAX_VALUE;
    }

    /**
     * Restarts the compaction cadence window after a compaction pass has been attempted.
     * See {@link #incrementAndGetSealsSinceCompaction()}.
     */
    public void resetSealsSinceCompaction() {
        sealsSinceCompaction = 0;
    }

    /**
     * Restarts the purge cadence window after a sweep has been attempted.
     * See {@link #incrementAndGetSealsSincePurge()}.
     */
    public void resetSealsSincePurge() {
        sealsSincePurge = 0;
    }

    /**
     * Re-arms the seed sweep's single-shot resume setup (see
     * {@link #isSeedResumeAttempted()}). Called by the refresh worker after
     * {@link #prepareForRecompile()} on a SEEDING view so the next
     * sweep turn restores window state and the data offset from the timeline's
     * newest root against the recompiled factory, or re-sweeps from offset 0
     * behind the skip-write floor. Mutated under the refresh latch only.
     */
    public void resetSeedResumeAttempted() {
        seedResumeAttempted = false;
    }

    /**
     * Forgets the base seqTxn a held-back notification left owed ({@link #deferRefreshRetryTarget})
     * when it is at or below {@code reachedSeqTxn}. A higher target stays owed, including one a
     * notification raised while the caller's cycle ran. Lock-free: the CAS never clears a target
     * raised above {@code reachedSeqTxn}. Callers under the refresh latch pass the point a
     * successful cycle reached, or {@link Long#MAX_VALUE} when nothing is owed any more: after an
     * apply-lag deferral, a drop and an invalidation. The fallback scan calls it after the latch,
     * with the target it drove to, when that turn got the view no closer to it.
     */
    public void retireRefreshRetryTarget(long reachedSeqTxn) {
        long current;
        do {
            current = refreshRetryDeferredSeqTxn.get();
            if (current == Numbers.LONG_NULL || current > reachedSeqTxn) {
                return;
            }
        } while (!refreshRetryDeferredSeqTxn.compareAndSet(current, Numbers.LONG_NULL));
    }

    public void setAnchorFunction(Function function) {
        if (anchorFunction != function) {
            Misc.free(anchorFunction);
            anchorFunction = function;
        }
    }

    public void setAnchorWindow(LiveViewWindow window) {
        if (anchorWindow != window) {
            Misc.free(anchorWindow);
            anchorWindow = window;
        }
    }

    public void setAppliedWatermark(long appliedWatermark) {
        stateReader.setAppliedWatermark(appliedWatermark);
    }

    /**
     * Records which halves of a scoped, keyed repair this view's SQL admits. The refresh
     * worker calls this every time it compiles the factory, beside
     * {@link #setCheckpointRepairDependencyPlans(int)}. See {@link #segmentScopeGate}
     */
    public void setSegmentRepairGates(int segmentScopeGate, int keyedScanGate) {
        this.segmentScopeGate = segmentScopeGate;
        this.keyedScanGate = keyedScanGate;
    }

    /**
     * Records which dependency plans cover the compiled SELECT's window functions.
     * The refresh worker calls this every time it compiles the factory, so a view
     * whose cached factory was freed and rebuilt reports the rebuilt one's plans. See
     * {@link #checkpointRepairDependencyPlans}
     */
    public void setCheckpointRepairDependencyPlans(int plans) {
        this.checkpointRepairDependencyPlans = plans;
    }

    /**
     * Single-shot setter for {@link #isCheckpointRestoreAttempted()}.
     * The refresh worker calls this on the first cycle after the LV's
     * compiled factory becomes available, regardless of the restore
     * outcome.
     */
    public void setCheckpointRestoreAttempted() {
        this.checkpointRestoreAttempted = true;
    }

    public void setCompiledFactory(RecordCursorFactory factory, LiveViewCompiledPlan plan) {
        if (compiledFactory != factory) {
            Misc.free(compiledFactory);
            compiledFactory = factory;
        }
        compiledPlan = plan;
    }

    /**
     * Raises {@link #deferredRepairPinnedSeqTxn} to the pinned base seqTxn of a repair
     * whose replacement deferred.
     */
    public void setDeferredRepairPinnedSeqTxn(long pinnedSeqTxn) {
        // LONG_NULL is Long.MIN_VALUE, so the first deferral takes the max as well.
        deferredRepairPinnedSeqTxn = Math.max(deferredRepairPinnedSeqTxn, pinnedSeqTxn);
    }

    /**
     * Records a committed head checkpoint in one atomic store. Mirrors the
     * head metadata into the {@code live_views()} catalogue, resets the
     * cadence counter ({@link #rowsSinceLastCheckpointWritten} back to zero),
     * and stamps {@link #lastCheckpointWrittenUs}. Called by the flush-cycle
     * write hook after the timeline generation carrying the new root is
     * published.
     * <p>
     * Passing {@code Numbers.LONG_NULL} for {@code lvSeqTxn} clears the head
     * (e.g. when an out-of-order change retires the timeline); cadence
     * counters reset too so the next eligible cycle seals a fresh root
     * immediately rather than waiting for the row-count trigger to re-fire.
     */
    public void setHeadCheckpoint(long lvSeqTxn, long baseSeqTxn, long maxTs, long stateBytes, long writtenUs) {
        // A retire drops the head whatever it did on disk, and nothing publishes over a _timeline it
        // could not remove, so no head stands beside one.
        assert lvSeqTxn == Numbers.LONG_NULL || !isCheckpointTimelineRetirePending
                : "a live view head checkpoint stands beside a timeline a retire could not remove";
        // Publish the (lvSeqTxn, maxTs, stateBytes, baseSeqTxn) tuple atomically:
        // build a fresh immutable array and store the reference volatile. A reader
        // observing the new reference is guaranteed to see all fields from the same
        // setHeadCheckpoint call, never a torn mix.
        this.headCheckpoint = new long[]{lvSeqTxn, maxTs, stateBytes, baseSeqTxn};
        this.rowsSinceLastCheckpointWritten = 0;
        this.minSeenTsSinceCheckpoint = Long.MAX_VALUE;
        this.lastCheckpointWrittenUs = writtenUs;
        if (writtenUs != Numbers.LONG_NULL) {
            relaxAdaptiveCheckpointCadenceOnSeal();
        }
        // Every head transition invalidates the root identity by default: the
        // caller re-stamps it through setHeadCheckpointRoot only when it actually
        // published (or restored) the root this head mirrors. A caller that seals
        // no root - the repair splice, the startup superblock placeholder, every
        // clear - therefore leaves the pair unset and denies runtime-anchor reuse
        // rather than inheriting the previous root's identity.
        this.headCheckpointRootId = Numbers.LONG_NULL;
        this.headCheckpointRootWindowFactory = null;
    }

    /**
     * Stamps which logical timeline root the head just recorded mirrors, and
     * which compiled window factory's live state that root was frozen from.
     * Must follow {@link #setHeadCheckpoint} - which clears the pair - and only
     * on a caller that published or restored that exact root.
     */
    public void setHeadCheckpointRoot(long checkpointId, RecordCursorFactory windowFactory) {
        this.headCheckpointRootId = checkpointId;
        this.headCheckpointRootWindowFactory = windowFactory;
    }

    /**
     * Installs the in-memory tier. Single-shot — the tier is constructed once
     * on the first refresh cycle and lives for the LV's lifetime. Safe to call
     * with the existing tier passed back in (no-op); a different non-null tier
     * frees the old one first, mirroring {@link #setCompiledFactory}.
     */
    public void setInMemoryTier(LiveViewInMemoryTier tier) {
        if (inMemoryTier != tier) {
            Misc.free(inMemoryTier);
            inMemoryTier = tier;
        }
    }

    public void setLastFlushTimeUs(long lastFlushTimeUs) {
        this.lastFlushTimeUs = lastFlushTimeUs;
    }

    public void setLastProcessedSeqTxn(long seqTxn) {
        stateReader.setLastProcessedSeqTxn(seqTxn);
    }

    /**
     * Monotonic update of {@link #getLatestSeenTs()}. Skips the store if
     * {@code ts <= latestSeenTs} so an O3 row (the very thing we want to
     * detect) does not retroactively lower the watermark. Called from the
     * anchor-dispatch cursor on every base row consumed by the refresh
     * worker; the only writer is the refresh-worker thread, so the read +
     * compare + write needs no extra synchronisation beyond the field's
     * own volatility for the catalogue / detection reader.
     */
    public void setLatestSeenTs(long ts) {
        if (ts > latestSeenTs) {
            latestSeenTs = ts;
        }
        if (ts < minSeenTsSinceCheckpoint) {
            minSeenTsSinceCheckpoint = ts;
        }
    }

    /**
     * Caches the lead eligibility, evaluated once after the LV's compiled factory
     * becomes available. Writes the value before flipping the computed flag so a
     * concurrent catalogue reader never observes {@code computed=true} with the
     * default {@code eligible=false}. See {@link #leadEligible}.
     */
    public void setLeadEligible(boolean value) {
        this.leadEligible = value;
        this.leadEligibilityComputed = true;
    }

    /**
     * Hands the view its per-view {@link MemoryTracker}. The refresh worker acquires it
     * before the window machinery exists, so the maps allocate against it from their first
     * byte. See {@link #memoryTracker}.
     */
    public void setMemoryTracker(@Nullable MemoryTracker memoryTracker) {
        this.memoryTracker = memoryTracker;
    }

    /**
     * Sets the in-RAM lead row count. See {@link #leadRowCount}.
     */
    public void setLeadRowCount(long leadRowCount) {
        this.leadRowCount = leadRowCount;
    }

    public void setLvConsumedSeqTxn(long lvConsumedSeqTxn) {
        stateReader.setLvConsumedSeqTxn(lvConsumedSeqTxn);
    }

    /**
     * Re-stamps the cumulative LV row counter, used by the head-checkpoint
     * restore path to load the manifest's {@code lvRowPosition} so subsequent
     * incremental appends stack on top of the restored value.
     */
    public void setLvRowsTotal(long lvRowsTotal) {
        this.lvRowsTotal = lvRowsTotal;
    }

    /**
     * Refresh-worker stash for a deferred invalidate (currently used by the
     * head-checkpoint restore path on a version-too-old function snapshot).
     * Worker calls this while holding the refresh latch; the caller of
     * {@code refreshInstance} drains via {@link #takePendingInvalidationReason}
     * after the latch is released and runs the engine-side invalidate.
     */
    public void setPendingInvalidationReason(String reason) {
        this.pendingInvalidationReason = reason;
    }

    /**
     * Arms (or, with {@link Numbers#LONG_NULL}, clears) the reconciliation block a
     * repair leaves behind when its replacement committed without applying. See
     * {@link #pendingReplacementLvSeqTxn}.
     */
    public void setPendingReplacementLvSeqTxn(long lvSeqTxn) {
        this.pendingReplacementLvSeqTxn = lvSeqTxn;
    }

    /**
     * Sets the in-RAM refresh cursor. See {@link #refreshedUpToSeqTxn}.
     */
    public void setRefreshedUpToSeqTxn(long refreshedUpToSeqTxn) {
        this.refreshedUpToSeqTxn = refreshedUpToSeqTxn;
    }

    /**
     * Arms the seal cooldown. {@link Numbers#LONG_NULL} disarms it, which
     * {@link #recordSealSuccess()} does on every successful seal.
     */
    public void setSealCooldownUntilUs(long sealCooldownUntilUs) {
        this.sealCooldownUntilUs = sealCooldownUntilUs;
    }

    public void setSeedBaseReader(TableReader seedBaseReader) {
        this.seedBaseReader = seedBaseReader;
    }

    /**
     * Adopts the isolated repair runtime, freeing whatever this view held before. Called
     * under the refresh latch, by the worker that built it.
     */
    public void setRepairRuntime(@Nullable LiveViewRepairRuntime repairRuntime) {
        if (this.repairRuntime != repairRuntime) {
            Misc.free(this.repairRuntime);
            this.repairRuntime = repairRuntime;
        }
    }

    /**
     * Adopts the compiled scan of the view's own table, freeing whatever this view held
     * before. Called under the refresh latch, by the worker that built it.
     */
    public void setStoredRowScanFactory(@Nullable RecordCursorFactory storedRowScanFactory) {
        if (this.storedRowScanFactory != storedRowScanFactory) {
            Misc.free(this.storedRowScanFactory);
            this.storedRowScanFactory = storedRowScanFactory;
        }
    }

    public void setStoredRowCopier(RecordToRowCopier copier, long metadataVersion) {
        this.storedRowCopier = copier;
        this.storedRowCopierMetadataVersion = metadataVersion;
    }

    /**
     * Records where the seed sweep stands on its pinned snapshot: the base rows it has
     * consumed, and the last row it fed, by content. The next turn re-opens the snapshot at
     * {@code lastFedTs} and skips the {@code lastFedTsBaseRows} base rows there by their count,
     * or, when the sweep does not know that count, the {@code lastFedTsRows} rows there that the
     * view's filter passes, which costs it the rows at that one timestamp instead of every row
     * the sweep has consumed. A sweep that has fed no row passes {@link Numbers#LONG_NULL} and
     * has consumed none it would have to skip.
     *
     * @param seedDataOffset    the base rows the sweep has consumed from the view's lower bound
     * @param lastFedTs         the designated timestamp of the last row the sweep fed, or
     *                          {@link Numbers#LONG_NULL} when it fed none
     * @param lastFedTsRows     the rows at {@code lastFedTs} the sweep fed
     * @param lastFedTsBaseRows the base rows the pinned snapshot's cursor yields from the first
     *                          row at {@code lastFedTs} through the last row the sweep fed, the
     *                          rows the filter rejected among them included, or
     *                          {@link Numbers#LONG_NULL} when the sweep does not know them
     */
    public void setSeedPosition(long seedDataOffset, long lastFedTs, long lastFedTsRows, long lastFedTsBaseRows) {
        assert lastFedTsRows >= 0
                && (lastFedTs != Numbers.LONG_NULL || (lastFedTsRows == 0 && lastFedTsBaseRows == 0))
                && (lastFedTsBaseRows == Numbers.LONG_NULL || lastFedTsBaseRows >= lastFedTsRows);
        this.seedDataOffset = seedDataOffset;
        this.seedLastFedTs = lastFedTs;
        this.seedLastFedTsRows = lastFedTsRows;
        this.seedLastFedTsBaseRows = lastFedTsBaseRows;
    }

    /**
     * Single-shot setter for {@link #isSeedResumeAttempted()}. The refresh
     * worker calls this on the first seed turn of the process, regardless
     * of whether a resume point was found.
     */
    public void setSeedResumeAttempted() {
        this.seedResumeAttempted = true;
    }

    public void setSeedSkipWriteFloor(long seedSkipWriteFloor) {
        this.seedSkipWriteFloor = seedSkipWriteFloor;
    }

    public void setSeedState(byte seedState) {
        stateReader.setSeedState(seedState);
    }

    public void setSeedSweepSeqTxn(long seedSweepSeqTxn) {
        this.seedSweepSeqTxn = seedSweepSeqTxn;
    }

    public void setSeedTargetSeqTxn(long seedTargetSeqTxn) {
        stateReader.setSeedTargetSeqTxn(seedTargetSeqTxn);
    }

    /**
     * Caches the AND of every compiled window function's
     * {@code supportsCheckpointState()}, evaluated once after the LV's compiled
     * factory becomes available. Subsequent refresh cycles short-circuit on
     * {@link #isSnapshotCapabilityComputed()} and read the cached
     * {@link #isSnapshotCapability()} value. Setting writes both fields in
     * the right order so a concurrent reader on the catalogue thread never
     * observes {@code computed=true} with the default {@code capability=false}.
     */
    public void setSnapshotCapability(boolean value) {
        this.snapshotCapability = value;
        this.snapshotCapabilityComputed = true;
    }

    public void setSubscribeFromSeqTxn(long subscribeFromSeqTxn) {
        stateReader.setSubscribeFromSeqTxn(subscribeFromSeqTxn);
    }

    /**
     * Parks a localized out-of-order repair that yielded on its turn budget, or
     * clears the one that has ended. Refresh for this view is blocked while a
     * session is parked, and only the refresh job the session names may continue
     * it. Called under the refresh latch.
     */
    public void setSuspendedRepair(@Nullable LiveViewCheckpointRepairSession suspendedRepair) {
        this.suspendedRepair = suspendedRepair;
        recordCheckpointRepairState(suspendedRepair == null ? null : suspendedRepair.getPlan());
    }

    /**
     * Marks (or clears) the published in-mem slot as possibly carrying stale
     * pre-O3 rows after a both-slots-pinned rebuild skip. The refresh worker
     * sets it from {@code rebuildInMemoryTier} when the skip happens and clears
     * it on the next successful publish / rebuild. See {@link #isTierStale()}.
     */
    public void setTierStale(boolean tierStale) {
        this.tierStale = tierStale;
    }

    public void setWarnedBelowLowerBoundDrop() {
        this.hasWarnedBelowLowerBoundDrop = true;
    }

    public void setWindowStateDirty(boolean windowStateDirty) {
        this.windowStateDirty = windowStateDirty;
    }

    public void setWriterStallStartUs(long writerStallStartUs) {
        this.writerStallStartUs = writerStallStartUs;
    }

    /**
     * Marks the view frozen for the duration of a {@code DatabaseCheckpointAgent}
     * file copy. Refresh-worker turns that observe {@link #isFreezeArmed()}
     * short-circuit before mutating {@code _lv.s} or advancing any LV watermark.
     * The caller is responsible for pairing this with a {@link #endCheckpoint()}
     * after the copy completes.
     * <p>
     * The call publishes {@code freezePending}, waits out any in-flight refresh
     * turn by taking the refresh latch, publishes {@code freezeInProgress} under
     * that hold, and releases. The latch forces happens-before with the worker so
     * that (a) no refresh turn is still mutating {@code _lv.s} when the caller
     * proceeds with its copy, and (b) the worker's next call to
     * {@link #tryLockForRefresh()} observes the freeze.
     * <p>
     * The two flags exist because publishing {@code freezeInProgress} before
     * acquiring the latch would let a third thread park in
     * {@link #waitForUnfrozen()} - holding the base table's {@code TableWriter} -
     * behind a freeze that is itself waiting on a refresh turn that is waiting on
     * WAL apply. {@code freezePending} keeps the anti-starvation property without
     * that edge.
     * <p>
     * Agent side of the checkpoint/drop handshake: returns {@code false} without
     * freezing when a concurrent DROP has already marked the view dropped (see
     * {@link #markDroppedAndAwaitCheckpoint()}). The caller must then skip the view.
     * <p>
     * The hold makes the agent a refresh-latch holder like a refresh turn, so once it
     * releases the latch, in either outcome, it retries {@link #tryCloseIfDropped()} and
     * {@link #tryFreeRuntimeStateIfInvalid()}, whose CAS a DROP or an invalidation may
     * have lost to the hold.
     *
     * @param circuitBreaker polled while waiting for the latch, so {@code CANCEL
     *                       QUERY} can abort a checkpoint stuck behind a long
     *                       refresh turn. A trip throws with nothing frozen and no
     *                       {@code endCheckpoint()} owed.
     * @return {@code true} if the freeze was published (pair with
     * {@link #endCheckpoint()}); {@code false} if the view is being dropped and the
     * caller must skip it (no {@code endCheckpoint()} is owed).
     */
    public boolean startCheckpoint(@NotNull SqlExecutionCircuitBreaker circuitBreaker) {
        // Stop turns that have not started yet, so the wait below is bounded by the
        // in-flight turn rather than by an endless stream of new ones. This is only
        // an intent: nothing parks on it.
        freezePending = true;
        try {
            awaitRefreshLatch(circuitBreaker);
        } catch (Throwable th) {
            // Nothing was frozen, so leaving the intent set would wedge refresh.
            freezePending = false;
            throw th;
        }
        try {
            // Publish the freeze while holding the latch. Holding it means no turn is
            // mid-rewrite now, and publishing before releasing it means every turn that
            // takes the latch afterwards observes the flag. An invalidator inside
            // synchronized(instance) on another thread therefore either commits its
            // rewrite before the copy begins, or observes freezeInProgress=true and
            // parks via waitForUnfrozen() - and it can only park once the copy is
            // genuinely imminent, never behind this wait.
            synchronized (this) {
                if (dropped) {
                    // Checkpoint/drop handshake, agent side. A concurrent DROP LIVE VIEW
                    // has already marked this instance dropped (under this same monitor,
                    // in markDroppedAndAwaitCheckpoint) and is about to tear its files
                    // down. Refuse the freeze so the agent skips the view instead of
                    // copying a directory that is about to vanish - do NOT set
                    // freezeInProgress, or the DROP would park forever waiting for an
                    // endCheckpoint the agent will never issue for a view it skipped.
                    // The intent goes too, for the same reason.
                    freezePending = false;
                    return false;
                }
                freezeInProgress = true;
            }
        } finally {
            refreshLatch.set(false);
            // This hold is a refresh-latch hold like a refresh turn's: a DROP or an invalidation whose free found the
            // latch taken left that free to the holder, and no refresh turn comes for a dropped or invalid view.
            retryFreesAfterLatchRelease();
        }
        return true;
    }

    public String takePendingInvalidationReason() {
        String reason = this.pendingInvalidationReason;
        this.pendingInvalidationReason = null;
        return reason;
    }

    public void tryCloseIfDropped() {
        if (!dropped) {
            return;
        }
        if (!refreshLatch.compareAndSet(false, true)) {
            // A refresh turn or a checkpoint freeze holds the latch; the holder retries once it lets go.
            return;
        }
        try {
            if (!isClosed) {
                isClosed = true;
                discardSuspendedRepair();
                freeSeedBaseReader();
                freeCachedRefreshState();
                // Under the latch, after the last cycle that could have deferred: a
                // dropped view waits for nothing, and is owed nothing.
                clearRefreshRetryBackoff();
                retireRefreshRetryTarget(Long.MAX_VALUE);
                clearApplyLagDeferral();
                clearCheckpointRebuildDeferred();
            }
        } finally {
            refreshLatch.set(false);
        }
    }

    /**
     * Frees the refresh-worker-internal runtime state of an invalidated view -
     * {@link #compiledFactory}, {@link #anchorWindow}, {@link #anchorFunction},
     * and {@link #inMemoryTier} - so an INVALID view releases them promptly
     * rather than pinning them until DROP or shutdown. The view stays in the
     * registry and queryable: reads serve from the on-disk tier via {@code TableReader},
     * which consults none of these fields ({@code LiveViewRecordCursor} only
     * reads {@link #getInMemoryTier()}, and a null tier routes the cursor
     * disk-only), and a cursor that pinned an in-mem slot before invalidation
     * keeps it alive via the tier's deferred-close protocol.
     * <p>
     * {@link #isClosed} is deliberately NOT set: that flag drives registry
     * visibility and would flip the lifecycle to DROPPING, but an invalid view
     * must keep reporting INVALID.
     * <p>
     * Mirrors {@link #tryCloseIfDropped()}: CAS-acquires the refresh latch and
     * frees only when no refresh cycle is in flight. On CAS failure the caller
     * relies on the latch holder - a refresh turn, or the checkpoint agent's
     * {@link #startCheckpoint(SqlExecutionCircuitBreaker)} - which retries once it
     * lets go. Idempotent - the freed fields become null, so repeat
     * calls (and a later {@code tryCloseIfDropped} / {@code close}) are no-ops.
     */
    public void tryFreeRuntimeStateIfInvalid() {
        if (isClosed || !stateReader.isInvalid()) {
            return;
        }
        if (!refreshLatch.compareAndSet(false, true)) {
            // A refresh turn or a checkpoint freeze holds the latch; the holder retries once it lets go.
            return;
        }
        try {
            discardSuspendedRepair();
            freeSeedBaseReader();
            freeCachedRefreshState();
            // Under the latch, so after any cycle that deferred before it saw the
            // invalidation; every later one returns before its recovery could defer.
            // An invalid view waits for nothing, and is owed nothing.
            clearRefreshRetryBackoff();
            retireRefreshRetryTarget(Long.MAX_VALUE);
            clearApplyLagDeferral();
            clearCheckpointRebuildDeferred();
        } finally {
            refreshLatch.set(false);
        }
    }

    public boolean tryLockForRefresh() {
        return refreshLatch.compareAndSet(false, true);
    }

    public void unlockAfterRefresh() {
        if (!refreshLatch.compareAndSet(true, false)) {
            throw new IllegalStateException("refresh latch is not held");
        }
    }

    /**
     * Re-points the instance at the view's renamed token. The replication apply path is the only
     * renamer: a downloaded view whose real name is still taken registers under a pending temp
     * name, and {@code CairoEngine.applyTableRename} moves it once the name frees up. Only the
     * name changes - the dirName and table id are stable - but every path that opens the view
     * goes through {@code verifyTableToken}, which rejects a token whose name no longer resolves,
     * so the instance must carry the current one. Callers go through
     * {@link LiveViewRegistry#renameView}, which re-keys the name map in the same step.
     */
    public void updateToken(TableToken updatedToken) {
        this.liveViewToken = updatedToken;
    }

    /**
     * Parks the calling thread on the instance monitor while
     * {@link #isFreezeInProgress()} is true. Must be invoked from within a
     * {@code synchronized(instance)} block; releases the monitor while waiting
     * and reacquires it before returning. {@link #endCheckpoint()} wakes
     * waiters once the freeze clears. The wait is uninterruptible because returning
     * early would let the caller race its durable-state rewrite against the checkpoint
     * copy; the method restores interrupt status after the freeze clears.
     * <p>
     * Out-of-band {@code _lv.s} mutators (engine-side invalidation paths) call
     * this at the top of their synchronized block so the snapshot agent's
     * file copy is not racing concurrent rewrites. The caller does not need
     * to recheck the flag after the call returns; the synchronized block
     * holds the monitor, so any subsequent {@code startCheckpoint} that
     * synchronizes on the same monitor will block until this work completes.
     */
    public void waitForUnfrozen() {
        assert Thread.holdsLock(this);
        boolean isInterrupted = false;
        while (freezeInProgress) {
            try {
                wait();
            } catch (InterruptedException e) {
                isInterrupted = true;
            }
        }
        if (isInterrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Records that one {@code o3_*} repair counter moved, arming the next
     * {@link #publishCheckpointRepairOutcome()}. Always returns {@code true}, so the
     * {@code assert} statements that call it never fail; they exist only so that a
     * {@code -da} run never evaluates the call and production pays nothing for the
     * bookkeeping. See {@link #checkpointRepairO3BumpEpoch}.
     */
    private boolean armCheckpointRepairPublish() {
        checkpointRepairO3BumpEpoch++;
        return true;
    }

    /**
     * Spins briefly, then sleeps, until the refresh latch is acquired. The caller
     * owns the latch on return and must release it.
     * <p>
     * A refresh turn can hold the latch for as long as its scan takes, so a bare
     * {@link Os#pause()} loop would pin a core for that whole time. Sleeping after
     * the spin also gives {@code circuitBreaker} somewhere to be polled, which is
     * what lets {@code CANCEL QUERY} and shutdown break a checkpoint out of the
     * wait; {@code null} means the caller has nothing to cancel against.
     */
    private void awaitRefreshLatch(@Nullable SqlExecutionCircuitBreaker circuitBreaker) {
        int spins = 0;
        while (!refreshLatch.compareAndSet(false, true)) {
            if (spins < LATCH_SPINS_BEFORE_SLEEP) {
                // Stops incrementing at the threshold, so a long wait cannot overflow
                // back into the spin branch and stop polling the breaker.
                spins++;
                Os.pause();
                continue;
            }
            if (circuitBreaker != null) {
                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
            }
            Os.sleep(1);
        }
    }

    /**
     * Full-teardown free in the one order {@link #memoryTracker} tolerates. The in-memory tier
     * AND the compiled artifacts (the factory's per-partition function maps, the anchor map) all
     * charge the tracker, so all must release before it is closed. Closing the tracker with a
     * non-zero balance returns it to the pool dirty, and PerQueryMemoryTracker.init() then trips
     * its recycle assert in whichever unrelated query next acquires it. Every FULL teardown path
     * (drop, invalidate, runtime-state free) routes through here, so the order is stated once; a
     * recompile frees only the artifacts (see {@link #freeCompiledArtifacts}).
     */
    private void freeCachedRefreshState() {
        inMemoryTier = Misc.free(inMemoryTier);
        freeCompiledArtifacts();
        memoryTracker = Misc.free(memoryTracker);
    }

    /**
     * Frees the compiled-SQL artifacts that charge the per-view {@link #memoryTracker}: the
     * factory's per-partition function maps and the anchor window's anchor map. Does NOT free the
     * tracker or the in-memory tier, so {@link #prepareForRecompile} can drop and
     * rebuild the factory while the tier keeps serving and the tracker keeps accounting the tier's
     * retained footprint (the next factory recharges the same tracker).
     */
    private void freeCompiledArtifacts() {
        compiledFactory = Misc.free(compiledFactory);
        // The plan borrows the factory's functions and cross index; it dies with it.
        compiledPlan = null;
        anchorWindow = Misc.free(anchorWindow);
        anchorFunction = Misc.free(anchorFunction);
        // The isolated repair runtime mirrors the primary's shape, so it dies with it: a
        // repair replaying through functions compiled against the old base metadata would
        // stage roots the rebuilt view cannot read. The parked-repair guard in the refresh
        // job turns that into a discarded candidate rather than a continued replay.
        repairRuntime = Misc.free(repairRuntime);
        // Compiled expressions determine both state width and replay work. Rates learned
        // from the old shape must not steer the replacement plan.
        openSegmentRepairCost.reset();
        // The scan of the view's own table names its columns by the schema the compiled
        // SELECT produced, so it dies with that SELECT for the same reason.
        storedRowScanFactory = Misc.free(storedRowScanFactory);
        // The head's root was frozen from the window state those artifacts own, and
        // that state dies with them. A head still claiming a root over state nothing
        // holds must not outlive them: whoever rebuilds re-seals, and only that seal
        // may re-stamp. Clearing here rather than at each caller covers the full
        // teardown as well as the recompile, whose rebuild can fail.
        headCheckpointRootId = Numbers.LONG_NULL;
        headCheckpointRootWindowFactory = null;
    }

    /**
     * Whether an {@code o3_*} repair counter has moved since the last
     * {@link #publishCheckpointRepairOutcome()}, disarming as it reports so a second publish
     * with no counter between the two reads as unarmed. Called only from an {@code assert},
     * so a {@code -da} run never evaluates it. See {@link #checkpointRepairO3BumpEpoch}.
     */
    private boolean hasCheckpointRepairPublishArming() {
        if (checkpointRepairO3BumpEpoch == checkpointRepairO3BumpEpochAtPublish) {
            return false;
        }
        checkpointRepairO3BumpEpochAtPublish = checkpointRepairO3BumpEpoch;
        return true;
    }

    private void markBlocked(int phase, @Nullable CharSequence reason) {
        // Reason first: the phase is what every reader tests, so publishing it
        // last is what makes the reason visible to anyone who sees the phase.
        checkpointRecoveryReason = reason == null ? null : reason.toString();
        compileBlockedRetryNotBeforeUs = Numbers.LONG_NULL;
        checkpointRecoveryPhase = phase;
        // A cycle already in flight is producing output this view must not
        // publish. Cut it short, as an invalidation does.
        cancelRefresh();
    }

    /**
     * Publishes the bounds of a repair that is now suspended across refresh
     * turns, or clears them when {@code plan} is null because no repair is in
     * flight. An EOF-tagged high bound publishes {@link Numbers#LONG_NULL}: the
     * convergence boundary is a tag, not a timestamp, and passing
     * {@code Long.MAX_VALUE} through would read as a real one.
     */
    private void recordCheckpointRepairState(@Nullable LiveViewCheckpointRepairPlan plan) {
        checkpointRepair = plan == null
                ? EMPTY_CHECKPOINT_REPAIR
                : new long[]{
                1L,
                plan.getCorrectionTs(),
                plan.getReplayLowTs(),
                plan.isHighBoundEof() ? Numbers.LONG_NULL : plan.getHighTsExclusive()
        };
    }

    /**
     * Walks the learned cadence one 25% step back towards the configured ceiling
     * the last correction learned against. Called from the two methods that stamp
     * {@link #lastCheckpointWrittenUs} from a seal this process actually wrote -
     * {@link #setHeadCheckpoint} and {@link #recordSeedCheckpointWritten} - and
     * never from a restored head, which sealed nothing.
     * <p>
     * The first seal after a correction is exempt - that is the seal the same
     * correction's repair forced, and it is the one the tightening asked for.
     * <p>
     * Absence of corrections is otherwise not an input:
     * {@link #recordAdaptiveCheckpointCorrection} relaxes only on a further, and
     * shallower, sample, so a single late row would hold the tightened cadence -
     * up to 5x the seal rate at the shipped defaults (a 5-minute ceiling over the
     * 1-minute floor) - for the life of the process. Charging one step per seal
     * makes the tightening pay for itself:
     * the tighter the cadence, the faster the seals it causes retire it, while a
     * view that keeps taking late rows keeps re-tightening on every correction.
     */
    private void relaxAdaptiveCheckpointCadenceOnSeal() {
        // Read the volatile cadence first: recordAdaptiveCheckpointCorrection
        // stores the two plain fields below before its own volatile store, so this
        // load publishes them to whichever refresh worker holds the latch next.
        // A LONG_NULL cadence also means no correction has run, hence no flag to
        // consume.
        final long current = adaptiveCheckpointDurationMicros;
        final long ceiling = adaptiveCheckpointCeilingMicros;
        if (current == Numbers.LONG_NULL || ceiling == Numbers.LONG_NULL || current >= ceiling) {
            return;
        }
        if (hasAdaptiveCheckpointCorrectionSinceSeal) {
            // The seal the correction that set this flag forced. Honour the cadence
            // it just learned for one whole interval before charging it anything.
            hasAdaptiveCheckpointCorrectionSinceSeal = false;
            return;
        }
        // Matches the per-sample relaxation step in
        // recordAdaptiveCheckpointCorrection. current < ceiling holds above, so
        // the sum only overflows for an absurdly configured ceiling; treat that
        // wrap as having reached it.
        final long relaxed = current + Math.max(1, current / 4);
        adaptiveCheckpointDurationMicros = relaxed < current || relaxed >= ceiling ? ceiling : relaxed;
    }

    // Runs the frees a DROP or an invalidation left to this view's latch holder. Never throws: a startCheckpoint
    // that published its freeze must return normally, or the agent never calls the endCheckpoint() it owes and the
    // view stays frozen.
    private void retryFreesAfterLatchRelease() {
        try {
            tryCloseIfDropped();
            tryFreeRuntimeStateIfInvalid();
        } catch (Throwable th) {
            LiveViewEvent.RUNTIME_STATE_FREE_FAILED.error(LOG).$("could not free live view runtime state after a checkpoint freeze [view=").$(liveViewToken)
                    .$(", error=").$(th).I$();
        }
    }

}
