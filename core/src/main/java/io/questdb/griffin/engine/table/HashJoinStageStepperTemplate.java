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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.griffin.engine.join.FrozenHashJoinBuild;
import io.questdb.std.DirectLongList;

/**
 * The bytecode that {@link HashJoinStageStepper#newInstance()} defines a hidden class from, once per
 * stage of a parallel hash join that warms up. It must stay a top-level class without lambdas,
 * nested classes or static state, since each hidden copy shares nothing with this class but its
 * bytecode; the constants it reads compile into it.
 */
final class HashJoinStageStepperTemplate extends HashJoinStageStepper {

    @Override
    long countRows(AsyncHashJoinAtom.Slot slot, long rowCount, long from, boolean isDescending) {
        final PageFrameMemoryRecord probeRecord = slot.probeRecord;
        for (long i = from; i < rowCount; i++) {
            if ((i & CANCEL_CHECK_ROW_MASK) == 0 && slot.isCancelled()) {
                return CANCELLED;
            }
            final long row = isDescending ? rowCount - 1 - i : i;
            probeRecord.setRowIndex(row);
            slot.probeRow = row;
            if (!step(slot, 0)) {
                return CANCELLED;
            }
        }
        return slot.pairCount;
    }

    @Override
    long countRows(AsyncHashJoinAtom.Slot slot, DirectLongList rows, long from, boolean isDescending) {
        final PageFrameMemoryRecord probeRecord = slot.probeRecord;
        final long n = rows.size();
        for (long p = from; p < n; p++) {
            if ((p & CANCEL_CHECK_ROW_MASK) == 0 && slot.isCancelled()) {
                return CANCELLED;
            }
            final long row = rows.get(isDescending ? n - 1 - p : p);
            probeRecord.setRowIndex(row);
            slot.probeRow = row;
            if (!step(slot, 0)) {
                return CANCELLED;
            }
        }
        return slot.pairCount;
    }

    @Override
    long probeRows(AsyncHashJoinAtom.Slot slot, long rowCount, long from, long to, boolean isDescending, long tupleCap) {
        final PageFrameMemoryRecord probeRecord = slot.probeRecord;
        for (long i = from; i < to; i++) {
            if ((i & CANCEL_CHECK_ROW_MASK) == 0 && slot.isCancelled()) {
                return CANCELLED;
            }
            final long row = isDescending ? rowCount - 1 - i : i;
            probeRecord.setRowIndex(row);
            slot.probeRow = row;
            if (!step(slot, 0)) {
                return CANCELLED;
            }
            if (slot.getTupleSizeBytes() >= tupleCap) {
                return i + 1;
            }
        }
        return to;
    }

    @Override
    long probeRows(AsyncHashJoinAtom.Slot slot, DirectLongList rows, long from, long to, boolean isDescending, long tupleCap) {
        final PageFrameMemoryRecord probeRecord = slot.probeRecord;
        final long n = rows.size();
        for (long p = from; p < to; p++) {
            if ((p & CANCEL_CHECK_ROW_MASK) == 0 && slot.isCancelled()) {
                return CANCELLED;
            }
            final long row = rows.get(isDescending ? n - 1 - p : p);
            probeRecord.setRowIndex(row);
            slot.probeRow = row;
            if (!step(slot, 0)) {
                return CANCELLED;
            }
            if (slot.getTupleSizeBytes() >= tupleCap) {
                return p + 1;
            }
        }
        return to;
    }

    @Override
    boolean step(AsyncHashJoinAtom.Slot slot, int stage) {
        final AsyncHashJoinAtom.StageProbe s = slot.getStageProbe(stage);
        if (isEnumerated) {
            return enumerate(slot, stage, s);
        }
        // A filter of the probe row alone, a swapped execution's right row filter, decides at the
        // lookup, once per probe row whose key has a match, whether the row goes on with its matches,
        // as it would without the filter, or with none of them.
        if (slot.isCountOnly) {
            // Count-only mode never reads a non-enumerated stage's payload, so look up the
            // chain head directly without touching rowHeap or positioning the payload reader.
            final FrozenHashJoinBuild.Probe probe = find(s);
            final long head = probe.chainHead();
            if (head == 0 || !isProbeRowJoined(slot, stage, s)) {
                if (isOuter) {
                    return emit(slot, stage);
                }
                return true;
            }
            return s.isBuildUnique ? emit(slot, stage) : emitChain(slot, stage, probe.chainLength(head));
        }
        final long entry;
        if (s.isBuildUnique) {
            // A build of one row per key positions its payload on the lookup itself.
            entry = findSingle(s) && isProbeRowJoined(slot, stage, s) ? s.reader.locator() : NO_MATCH;
        } else {
            final FrozenHashJoinBuild.Probe probe = find(s);
            final long head = probe.chainHead();
            if (head == 0 || !isProbeRowJoined(slot, stage, s)) {
                entry = NO_MATCH;
            } else {
                // The first match's locator serves a key of one row; a key of several rows hands
                // its chain to the consumer instead.
                probe.next();
                entry = probe.hasNext() ? HashJoinStageStepper.toChainEntry(head) : s.reader.locator();
            }
        }
        if (entry != NO_MATCH || isOuter) {
            slot.entries[stage] = entry;
            return emit(slot, stage);
        }
        return true;
    }

    // Hands the probe row, with this stage's current entry, on to the next stage, or, at the last
    // stage, appends its tuple. Returns false when the execution was cancelled.
    private boolean emit(AsyncHashJoinAtom.Slot slot, int stage) {
        final HashJoinStageStepper next = this.next;
        if (next == null) {
            if (slot.isCountOnly) {
                // The tuple stands for as many rows as the product of its deferred chains' lengths,
                // and fails the count when they pass what a LONG holds.
                slot.pairCount = HashJoinStageStepper.addRowCounts(slot.pairCount, slot.pairMultiplier);
            } else {
                slot.appendTuple();
            }
            return true;
        }
        return next.step(slot, stage + 1);
    }

    // In a count, hands the probe row on with the key's chain counted, its length read off the
    // build's index: each tuple that comes out of the later stages stands for as many more rows.
    // Returns false when the execution was cancelled.
    private boolean emitChain(AsyncHashJoinAtom.Slot slot, int stage, long chainLength) {
        final long pairMultiplier = slot.pairMultiplier;
        // A product that overflows fails the count only if a tuple comes out of the later stages.
        slot.pairMultiplier = HashJoinStageStepper.multiplyRowCounts(pairMultiplier, chainLength);
        final boolean isActive = emit(slot, stage);
        slot.pairMultiplier = pairMultiplier;
        return isActive;
    }

    // Walks the key's matches in chain order and hands on each pair that passes the stage's filters,
    // and, for a LEFT join's probe row whose pairs all fail the ON residual or that has no match, the
    // row without a match, if it passes the post-join filter. A filter of the probe row alone runs
    // once, before the walk, which it skips when it fails.
    private boolean enumerate(AsyncHashJoinAtom.Slot slot, int stage, AsyncHashJoinAtom.StageProbe s) {
        boolean isMatched = false;
        if (s.isBuildUnique) {
            // The lookup positions the payload reader on the key's one row, if it finds one.
            if (findSingle(s) && isProbeRowJoined(slot, stage, s)) {
                if (isInterrupted(slot)) {
                    return false;
                }
                final int pair = joinPair(slot, stage, s);
                if (pair == PAIR_CANCELLED) {
                    return false;
                }
                isMatched = pair == PAIR_MATCHED;
            }
        } else {
            final FrozenHashJoinBuild.Probe probe = find(s);
            if (probe.hasNext() && isProbeRowJoined(slot, stage, s)) {
                while (probe.hasNext()) {
                    if (isInterrupted(slot)) {
                        return false;
                    }
                    probe.next();
                    final int pair = joinPair(slot, stage, s);
                    if (pair == PAIR_CANCELLED) {
                        return false;
                    }
                    isMatched |= pair == PAIR_MATCHED;
                }
            }
        }
        if (!isMatched && isOuter) {
            slot.entries[stage] = NO_MATCH;
            slot.record.setHasMatch(stage, false);
            final Function postFilter = s.postFilter;
            if ((postFilter == null || postFilter.getBool(slot.record)) && !emit(slot, stage)) {
                return false;
            }
        }
        return true;
    }

    // Looks the probe row's key up and returns the probe, which lists the key's matches.
    private FrozenHashJoinBuild.Probe find(AsyncHashJoinAtom.StageProbe s) {
        if (keyKind == KEY_STAGED) {
            s.recordProbe.findUnchecked(s.keyRecord);
            return s.recordProbe;
        }
        final int key = s.keySource.getInt(keyColumn);
        s.intProbe.findUnchecked(keyKind == KEY_SYMBOL ? s.symbolKeyView.translate(key) : key);
        return s.intProbe;
    }

    // Looks the probe row's key up in a build of one row per key, which positions the payload reader
    // on the key's row, and returns whether the build has one.
    private boolean findSingle(AsyncHashJoinAtom.StageProbe s) {
        if (keyKind == KEY_STAGED) {
            return s.recordProbe.findSingleUnchecked(s.keyRecord);
        }
        final int key = s.keySource.getInt(keyColumn);
        return s.intProbe.findSingleUnchecked(keyKind == KEY_SYMBOL ? s.symbolKeyView.translate(key) : key);
    }

    // Counts a pair and, every so many pairs, checks whether the execution was cancelled.
    private boolean isInterrupted(AsyncHashJoinAtom.Slot slot) {
        return --slot.pairsUntilCheck == 0 && slot.isInterrupted();
    }

    // Runs the stage's filter of the probe row alone over the probe row of a key with a match, as the
    // serial join runs it, with the stage's columns NULL, and returns whether it holds; true for a
    // stage without one. It is a LEFT join's residual that reads the master row alone, the probe row
    // and the earlier stages' current matches, whose stage walks its matches, or the right row filter
    // of a swapped execution's first stage, which reads the probe row alone; the pairs then run
    // neither: each holds the probe row's value.
    private boolean isProbeRowJoined(AsyncHashJoinAtom.Slot slot, int stage, AsyncHashJoinAtom.StageProbe s) {
        final Function probeRowFilter = s.probeRowFilter;
        if (probeRowFilter == null) {
            return true;
        }
        slot.record.setHasMatch(stage, false);
        return probeRowFilter.getBool(slot.record);
    }

    // Runs the stage's filters over the pair of the probe row and the match the payload reader is
    // positioned on, and hands the pair on if it passes both. Returns PAIR_MATCHED when the pair
    // passed the ON residual, which makes the probe row matched whether or not it passes the
    // post-join filter, PAIR_FAILED when it did not, and PAIR_CANCELLED when the execution was
    // cancelled while the later stages joined the pair.
    private int joinPair(AsyncHashJoinAtom.Slot slot, int stage, AsyncHashJoinAtom.StageProbe s) {
        slot.entries[stage] = s.reader.locator();
        slot.record.setHasMatch(stage, true);
        final Function onFilter = s.onFilter;
        if (onFilter != null && !onFilter.getBool(slot.record)) {
            return PAIR_FAILED;
        }
        final Function postFilter = s.postFilter;
        if ((postFilter == null || postFilter.getBool(slot.record)) && !emit(slot, stage)) {
            return PAIR_CANCELLED;
        }
        return PAIR_MATCHED;
    }
}
