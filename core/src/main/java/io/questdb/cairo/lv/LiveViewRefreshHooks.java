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

import io.questdb.cairo.sql.RecordCursor;
import org.jetbrains.annotations.Nullable;

/**
 * Named points inside {@link LiveViewRefreshJob} where a test injects a fault, a race or a
 * behaviour change. Each method is called at exactly one position, or at the positions its
 * javadoc names, and a test relies on that position, so a call must not move. Production runs
 * {@link #NONE}: every point does nothing, and every toggle reads false.
 */
public interface LiveViewRefreshHooks {
    LiveViewRefreshHooks NONE = new LiveViewRefreshHooks() {
    };

    /**
     * Called by a seed turn that re-opened the pinned snapshot at the timestamp of the last row
     * the sweep fed, right after it skipped the base rows the sweep consumed there by their
     * count, with the base scan's cursor it skipped them on, before the turn reads a row of it.
     * A turn that finds those rows through the view's filter instead does not call it. It must
     * not move the cursor.
     */
    default void afterSeedTurnCountedSkip(RecordCursor pageCursor) {
    }

    /**
     * Called by the refresh turn's finally right after it frees the staging buffer, inside
     * the try whose finally releases the refresh latch.
     */
    default void afterStagingBufferClose() {
    }

    /**
     * Called by a cold keyed head-miss right before it rebases its captured boundaries' row
     * positions, ahead of the replay's own try.
     */
    default void beforeColdKeyedRowPositionRebase() {
    }

    /**
     * Called by the corrupt-root heal once it has checked the view's table against the roots it
     * heals, immediately before it waits for the base apply, restores the predecessor root and
     * scans the base. Inside the heal's try, so whatever the call throws reaches the heal's own
     * error handling.
     */
    default void beforeCorruptRootHealScan() {
    }

    /**
     * Called by a zero-row end-of-table head-miss rebuild that derives the window state at the
     * view's new frontier, ahead of its replacement commit, once it has read that frontier and
     * found its replay does not already hold the state there: immediately before it looks up the
     * newest root at or below the frontier, and so ahead of the root's restore and of the fold of
     * base rows that follows either route. Inside the replay's try, with the refresh latch held.
     */
    default void beforeHeadMissFrontierStateFold() {
    }

    /**
     * Called by a head-miss rebuild on the turn that finishes it, once its replacement is
     * applied and the consumed seqTxn advanced, immediately before its head seal and the
     * resolution of its repair marker. When the rebuild's end-of-table splice kept roots
     * above the view's new frontier, the truncate that drops them has run by then, whether
     * it kept a prefix or retired the timeline.
     */
    default void beforeHeadMissHeadSeal() {
    }

    /**
     * Called by a head-miss rebuild for a late row once its replay folded every row below the
     * rebuild's cut and before it folds the first row at or above it: immediately before it
     * freezes the window state there for the root it keeps below the late row, inside the try
     * whose catch drops that root and lets the replay go on. A rebuild with no row below the cut
     * does not call it.
     */
    default void beforeHeadMissLowerRootFreeze() {
    }

    /**
     * Called by a head-miss rebuild that froze a root below its late row, once its head seal has
     * published the root at the view's newest row: immediately before it publishes the lower
     * root, inside the try whose catch drops that root and leaves the sealed head alone.
     */
    default void beforeHeadMissLowerRootPublication() {
    }

    /**
     * Called by a keyed repair's hand-back right before it restores each frozen key into the
     * primary runtime, with that key's position in the hand-back. Position 0 follows
     * {@link #beforeKeyedTransplantRestore()}; at a higher position every key below it is
     * already restored.
     */
    default void beforeKeyedTransplantEntry(int entryIndex) {
    }

    /**
     * Called by a keyed repair's hand-back after it froze the isolated runtime's keys and
     * before it restores the first of them into the primary runtime.
     */
    default void beforeKeyedTransplantRestore() {
    }

    /**
     * Called by a refresh cycle that consumed base commits and emitted no row, once it has
     * persisted the consumed watermark and before it decides whether the head checkpoint
     * moves for those commits, with the refresh latch held.
     */
    default void beforeNoRowHeadCheckpoint() {
    }

    /**
     * Called by the WAL-loss re-derive after its entry broken-dependency check and before
     * its replay, with the refresh latch held, inside the try whose catch logs and refuses.
     */
    default void beforeRederiveReplay() {
    }

    /**
     * Called by a refresh turn after every guard it evaluates before the refresh latch and
     * before it tries the latch, with no latch held.
     */
    default void beforeRefreshLatch() {
    }

    /**
     * Called by a whole-range predecessor resume whose replay emitted no row from an anchor above
     * the view's new frontier, which derives the window state at that frontier ahead of its
     * replacement commit, once it has read the frontier: immediately before it looks up the newest
     * root at or below the frontier, and so ahead of the root's restore and of the fold of base rows
     * that follows either route. Inside the replay's try, with the refresh latch held.
     */
    default void beforeResumeFrontierStateFold() {
    }

    /**
     * Called by a predecessor resume immediately before its head seal, once its replacement
     * is applied and the consumed seqTxn advanced. When the resume's output ended below the
     * newest root its splice kept, the truncate that drops the roots above the new frontier
     * has run by then, whether it kept a prefix or retired the timeline. A resume holding no
     * capture whose replay emitted no row calls it ahead of its read of the view's new
     * frontier, and so ahead of the truncate and the publication that put the head there.
     */
    default void beforeResumeHeadSeal() {
    }

    /**
     * Called by a predecessor resume once its anchor is restored and its cursors are open,
     * immediately before its replay pulls the first row.
     */
    default void beforeResumeReplay() {
    }

    /**
     * Called by an open-segment keyed route's count of the view's stored rows once it holds
     * the view's reader and before it counts.
     */
    default void beforeStoredRowCount() {
    }

    /**
     * Called by the symbol-id rewind once it has found stranded ids and a reader of the view's
     * table that holds every committed block, immediately before it asks the tier to take the
     * ids back ({@link LiveViewInMemoryTier#tryRewindSymbolCache}), with the refresh latch held,
     * inside the try whose catch logs and swallows. A tier rebuild reaches it after it restaged
     * the published slot, and so does a lead drain that starts with an empty lead.
     */
    default void beforeSymbolRewind() {
    }

    /**
     * Called by the fallback scan's ahead guard between its read of the view watermark and
     * its two reads of the base head, with no latch held.
     */
    default void betweenAheadGuardReads() {
    }

    /**
     * @return true to commit a forward live-view block at the default dedup mode instead of
     * {@code NO_DEDUP} on a dedup-keyed view
     */
    default boolean isForwardCommitDedupCollapsed() {
        return false;
    }

    /**
     * @return true to take the open-segment keyed route whatever its scan-row price says;
     * every other eligibility check still applies
     */
    default boolean isOpenSegmentKeyedReplayForced() {
        return false;
    }

    /**
     * @return true to skip the inline apply of an out-of-order repair's own replacement
     * block, leaving it committed but unapplied
     */
    default boolean isRepairApplySkipped() {
        return false;
    }

    /**
     * @return true to publish a lead drain whose symbol-id rewind left stranded ids in place
     * as a reader-visible lead, instead of sending it to disk or keeping it from readers
     */
    default boolean isStrandedIdLeadPublished() {
        return false;
    }

    /**
     * Called twice by the re-derive's broken-dependency check: as the primary failure of the
     * statement that closes the pooled base metadata, and in the catch of a failed metadata
     * read, which never reaches that statement.
     *
     * @return the failure to report as the close's own, or null
     */
    default @Nullable Throwable onBaseMetadataClose() {
        return null;
    }

    /**
     * Called by the derivation of the window state at a view's new frontier F, for a resume
     * and for a head miss alike, once it has derived that state: right after it counts the
     * route it took and ahead of the log line that reports it. A derivation that has nothing
     * to derive or that throws does not reach it. Inside the replay's try, with the refresh
     * latch held.
     *
     * @param viewName    the view's name
     * @param isResume    true for a whole-range predecessor resume, false for a head miss
     * @param isRestored  true when the state starts from a restored root, false when the fold
     *                    starts from identity
     * @param frontierTs  F
     * @param floorTs     the dependency floor the derivation computed for F
     * @param isOpenBelow whether F's anchor segment is open below
     * @param rootMaxTs   the timestamp of the newest root at or below F, complete or not, or
     *                    {@link io.questdb.std.Numbers#LONG_NULL} when the lookup found none or
     *                    could not read the timeline
     * @param foldRows    the base rows the fold read; zero when the restored root sits at F
     */
    default void onFrontierStateDerived(
            String viewName,
            boolean isResume,
            boolean isRestored,
            long frontierTs,
            long floorTs,
            boolean isOpenBelow,
            long rootMaxTs,
            long foldRows
    ) {
    }

    /**
     * Called by a keyed repair's hand-back as its last step, after its retention trims and
     * its count of handed-back keys. A hand-back that throws does not reach it.
     */
    default void onKeyedTransplantEnd() {
    }

    /**
     * Called by a keyed repair's hand-back once it has both windows to move state between,
     * before it clears its lists and arenas.
     */
    default void onKeyedTransplantStart() {
    }

    /**
     * Called by the refresh failure handler right after it counts a faulting turn on the
     * view, before any of its branches swallows, recovers from or charges the fault, with
     * the throwable the turn failed with. It must not throw.
     */
    default void onRefreshFault(Throwable t) {
    }

    /**
     * Called at the tail of every repair cleanup chain, after every borrowed resource is
     * back and immediately before the session release the chain ends with. A head-miss turn
     * runs two chains, its replay cleanup and its publication tail, and so does an anchor
     * resume.
     */
    default void onRepairCleanupTail() {
    }

    /**
     * Called by the cleanup of an unwinding head-miss turn after it freed the staged capture
     * and retired the descriptor, inside the try whose catch folds its failure.
     */
    default void onRepairUnwindCleanup() {
    }
}
