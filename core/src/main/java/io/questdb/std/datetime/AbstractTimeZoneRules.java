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

package io.questdb.std.datetime;

import io.questdb.std.ConcurrentIntHashMap;
import io.questdb.std.LongList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneOffsetTransitionRule;
import java.time.zone.ZoneRules;
import java.util.Arrays;
import java.util.function.IntFunction;

public abstract class AbstractTimeZoneRules implements TimeZoneRules {
    private static final long DAY_SECONDS = 86_400L;
    private static final Transition[] EMPTY_TRANSITIONS = new Transition[0];
    private static final int L1_CACHE_YEAR_HI = 2051; // exclusive
    private static final int L1_CACHE_YEAR_LO = 2000; // inclusive
    private static final long LAST_RULES_OFFSET = Unsafe.getFieldOffset(ZoneRules.class, "lastRules");
    // A week-day rule moves a clock change by up to six days from one year to the next, so the gaps
    // between the repeats of its years differ by up to two weeks from one pair of years to another.
    private static final int RULE_GAP_SLACK_DAYS = 14;
    private static final long SAVING_INSTANT_TRANSITIONS_OFFSET = Unsafe.getFieldOffset(ZoneRules.class, "savingsInstantTransitions");
    private static final long SAVING_LOCAL_TRANSITIONS_OFFSET = Unsafe.getFieldOffset(ZoneRules.class, "savingsLocalTransitions");
    private static final long STANDARD_OFFSETS_OFFSET = Unsafe.getFieldOffset(ZoneRules.class, "standardOffsets");
    private static final long WALL_OFFSETS_OFFSET = Unsafe.getFieldOffset(ZoneRules.class, "wallOffsets");
    private final long baseStandardOffset;
    private final IntFunction<Transition[]> computeTransitionsRef;
    private final long cutoffTransition;
    private final long firstRuleOffsetBefore;
    private final long firstWall;
    private final LongList historicTransitions = new LongList();
    private final ZoneOffsetTransitionRule[] lastRules;
    private final long lastWall;
    private final long localCutoffTransition;
    private final LongList localHistoricTransitions = new LongList();
    private final long maxTailOffset;
    private final int maxYear;
    private final long minTailOffset;
    private final long multiplier;
    private final int ruleCount;
    private final TransitionRule[] rules;
    private final long standardOffset;
    // year to array of transitions level 1 cache: [L1_CACHE_YEAR_LO, L1_CACHE_YEAR_HI) years only
    private final Transition[][] transitionsL1Cache;
    // year to array of transitions level 2 cache (all other years)
    private final ConcurrentIntHashMap<Transition[]> transitionsL2Cache;
    private final int[] wallOffsets;
    // the local times that the clock changes of the zone repeat, see computeRepeats(); null until
    // first asked for
    private volatile Repeats repeats;

    public AbstractTimeZoneRules(ZoneRules rules, long multiplier) {
        this.multiplier = multiplier;
        this.computeTransitionsRef = this::computeTransitions;

        final long[] savingsInstantTransitions = (long[]) Unsafe.getObject(rules, SAVING_INSTANT_TRANSITIONS_OFFSET);
        final ZoneOffset[] stdOffsets = (ZoneOffset[]) Unsafe.getObject(rules, STANDARD_OFFSETS_OFFSET);
        baseStandardOffset = stdOffsets[stdOffsets.length - 1].getTotalSeconds() * multiplier;
        if (savingsInstantTransitions.length == 0) {
            standardOffset = stdOffsets[0].getTotalSeconds() * multiplier;
        } else {
            standardOffset = Long.MIN_VALUE;
            for (int i = 0, n = savingsInstantTransitions.length; i < n; i++) {
                historicTransitions.add(savingsInstantTransitions[i] * multiplier);
            }
        }
        cutoffTransition = historicTransitions.getLast();

        final ZoneOffsetTransitionRule[] lastRules = (ZoneOffsetTransitionRule[]) Unsafe.getObject(rules, LAST_RULES_OFFSET);
        this.lastRules = lastRules;
        this.rules = new TransitionRule[lastRules.length];
        for (int i = 0, n = lastRules.length; i < n; i++) {
            final ZoneOffsetTransitionRule zr = lastRules[i];
            final int timeDef = switch (zr.getTimeDefinition()) {
                case UTC -> TransitionRule.UTC;
                case STANDARD -> TransitionRule.STANDARD;
                default -> TransitionRule.WALL;
            };
            final TransitionRule tr = new TransitionRule(
                    zr.getOffsetBefore().getTotalSeconds(),
                    zr.getOffsetAfter().getTotalSeconds(),
                    zr.getStandardOffset().getTotalSeconds(),
                    zr.getDayOfWeek() == null ? -1 : zr.getDayOfWeek().getValue(),
                    zr.getDayOfMonthIndicator(),
                    zr.getMonth().getValue(),
                    zr.isMidnightEndOfDay(),
                    zr.getLocalTime().getHour(),
                    zr.getLocalTime().getMinute(),
                    zr.getLocalTime().getSecond(),
                    timeDef
            );
            this.rules[i] = tr;
        }
        this.ruleCount = lastRules.length;
        this.firstRuleOffsetBefore = ruleCount > 0 ? this.rules[0].offsetBefore * multiplier : 0;
        this.maxYear = getYear(Long.MAX_VALUE);

        final ZoneOffset[] wallOffsets = (ZoneOffset[]) Unsafe.getObject(rules, WALL_OFFSETS_OFFSET);
        this.wallOffsets = new int[wallOffsets.length];
        for (int i = 0, n = wallOffsets.length; i < n; i++) {
            this.wallOffsets[i] = wallOffsets[i].getTotalSeconds();
        }
        this.firstWall = this.wallOffsets[0] * multiplier;
        this.lastWall = this.wallOffsets[wallOffsets.length - 1] * multiplier;

        final LocalDateTime[] savingsLocalTransitions = (LocalDateTime[]) Unsafe.getObject(rules, SAVING_LOCAL_TRANSITIONS_OFFSET);
        for (int i = 0, n = savingsLocalTransitions.length; i < n; i++) {
            localHistoricTransitions.add(savingsLocalTransitions[i].toInstant(ZoneOffset.UTC).getEpochSecond() * multiplier);
        }
        localCutoffTransition = localHistoricTransitions.getLast();

        final long tailGuard = 2 * DAY_SECONDS * multiplier;
        if (standardOffset != Long.MIN_VALUE) {
            minTailOffset = standardOffset;
            maxTailOffset = standardOffset;
        } else {
            long minOff = Long.MAX_VALUE;
            long maxOff = Long.MIN_VALUE;
            if (ruleCount > 0) {
                for (int i = 0; i < ruleCount; i++) {
                    final long before = this.rules[i].offsetBefore * multiplier;
                    final long after = this.rules[i].offsetAfter * multiplier;
                    minOff = Math.min(minOff, Math.min(before, after));
                    maxOff = Math.max(maxOff, Math.max(before, after));
                }
            } else {
                minOff = lastWall;
                maxOff = lastWall;
            }
            if (cutoffTransition >= Long.MAX_VALUE - tailGuard || localCutoffTransition >= Long.MAX_VALUE - tailGuard) {
                for (int i = 0, n = this.wallOffsets.length; i < n; i++) {
                    final long off = this.wallOffsets[i] * multiplier;
                    minOff = Math.min(minOff, off);
                    maxOff = Math.max(maxOff, off);
                }
            }
            minTailOffset = minOff;
            maxTailOffset = maxOff;
        }

        // warm-up L1 transitions cache
        final int cutoffYear = getYear(cutoffTransition);
        if (ruleCount > 0 && cutoffYear < L1_CACHE_YEAR_HI) {
            transitionsL1Cache = new Transition[L1_CACHE_YEAR_HI - L1_CACHE_YEAR_LO][];
            for (int i = Math.max(0, cutoffYear - L1_CACHE_YEAR_LO), n = transitionsL1Cache.length; i < n; i++) {
                transitionsL1Cache[i] = computeTransitions(i + L1_CACHE_YEAR_LO);
            }
        } else {
            transitionsL1Cache = null;
        }

        transitionsL2Cache = ruleCount > 0 ? new ConcurrentIntHashMap<>() : null;
    }

    // Shifts a rule transition instant to local time, clamping positive-offset overflow at Long.MAX_VALUE.
    private static long addOffsetSaturatingMax(long transition, long offset) {
        assert offset >= 0 || transition >= Long.MIN_VALUE - offset;
        if (offset > 0 && transition > Long.MAX_VALUE - offset) {
            return Long.MAX_VALUE;
        }
        return transition + offset;
    }

    // Adds the range unless the ranges hold it already. A zone repeats the same local times year
    // after year, so the ranges stay few.
    private static void addRange(LongList ranges, long lo, long hi) {
        for (int i = 0, n = ranges.size(); i < n; i += 2) {
            if (ranges.getQuick(i) == lo && ranges.getQuick(i + 1) == hi) {
                return;
            }
        }
        ranges.add(lo, hi);
    }

    // Adds the clock change at the given transition, which repeats the local times [repeatLo,
    // repeatHi) when the clocks go back from repeatHi to repeatLo, to the repeats, as a triple of the
    // transition, repeatLo and repeatHi, and the times of day that lie strictly inside them to the
    // ranges.
    private static void addRepeat(LongList ranges, LongList repeats, long transition, long repeatLo, long repeatHi, long day) {
        final long first = repeatLo + 1;
        final long last = repeatHi - 1;
        if (first > last) {
            // the clocks went forward or stayed, or went back by a single unit, which leaves
            // nothing strictly inside
            return;
        }
        repeats.add(transition);
        repeats.add(repeatLo);
        repeats.add(repeatHi);
        final long lo = Math.floorMod(first, day);
        final long hi = lo + (last - first);
        if (hi < day) {
            addRange(ranges, lo, hi);
        } else {
            // the times run past midnight, and a repeat of a day holds every other time of day
            addRange(ranges, lo, day - 1);
            addRange(ranges, 0, hi - day);
        }
    }

    // Clamps [rawLo, rawHi) to local timestamps that safely subtract offset without hitting Long
    // sentinels or overflowing, and writes [safeLo, safeHi, offset] into out when localEpoch fits.
    private static boolean writeSafeRange(long localEpoch, long rawLo, long rawHi, long offset, long[] out) {
        final long minSafe = offset >= 0 ? Long.MIN_VALUE + 1 + offset : Long.MIN_VALUE + 1;
        final long maxSafe = offset < 0 ? Long.MAX_VALUE + offset : Long.MAX_VALUE;
        final long safeLo = Math.max(rawLo, minSafe);
        final long safeHi = Math.min(rawHi, maxSafe);
        if (localEpoch >= safeLo && localEpoch < safeHi) {
            out[0] = safeLo;
            out[1] = safeHi;
            out[2] = offset;
            return true;
        }
        return false;
    }

    @Override
    public long getDstGapOffset(long localEpoch) {
        if (standardOffset != Long.MIN_VALUE) {
            return 0; // no offset switches, no gaps
        }

        if (ruleCount > 0 && localEpoch > localCutoffTransition) {
            return gapOffsetFromRules(localEpoch);
        }

        if (localEpoch > localCutoffTransition) {
            return 0; // no offset switches, no gaps
        }
        return gapOffsetFromHistory(localEpoch);
    }

    @Override
    public long getLocalOffset(long localEpoch, int year) {
        if (standardOffset != Long.MIN_VALUE) {
            return standardOffset;
        }

        if (ruleCount > 0 && localEpoch > localCutoffTransition) {
            return localOffsetFromRules(localEpoch, year);
        }

        if (localEpoch > localCutoffTransition) {
            return lastWall;
        }
        return localOffsetFromHistory(localEpoch);
    }

    @Override
    public long getLocalOffset(long localEpoch) {
        final int y = getYear(localEpoch);
        return getLocalOffset(localEpoch, y);
    }

    @Override
    public boolean getLocalTransitionFreeRange(long localEpoch, long[] out) {
        if (standardOffset != Long.MIN_VALUE) {
            return writeSafeRange(localEpoch, Long.MIN_VALUE, Long.MAX_VALUE, standardOffset, out);
        }
        if (localEpoch > localCutoffTransition) {
            // Every x >= afterCutoff strictly satisfies x > localCutoffTransition, matching getLocalOffset().
            final long afterCutoff = localCutoffTransition + 1;
            if (ruleCount > 0) {
                return localTransitionFreeRangeFromRules(localEpoch, getYear(localEpoch), afterCutoff, out);
            }
            return writeSafeRange(localEpoch, afterCutoff, Long.MAX_VALUE, lastWall, out);
        }
        return localTransitionFreeRangeFromHistory(localEpoch, out);
    }

    @Override
    public long getMaxTailOffset() {
        return maxTailOffset;
    }

    @Override
    public long getMinRepeatGap() {
        return getRepeats().minGap;
    }

    @Override
    public long getMinTailOffset() {
        return minTailOffset;
    }

    @Override
    public long getNextDST(long utcEpoch, int year) {
        if (standardOffset != Long.MIN_VALUE) {
            // when we have standard offset the next DST does not exist
            // since we are trying to avoid unnecessary offset lookup the max long
            // should ensure all timestamps stay below next DST
            return Long.MAX_VALUE;
        }

        if (ruleCount > 0 && utcEpoch >= cutoffTransition) {
            return dstFromRules(utcEpoch, year);
        }

        if (utcEpoch < cutoffTransition) {
            return dstFromHistory(utcEpoch);
        }

        return Long.MAX_VALUE;
    }

    @Override
    public long getNextDST(long utcEpoch) {
        final int y = getYear(utcEpoch);
        return getNextDST(utcEpoch, y);
    }

    @Override
    public long getOffset(long utcEpoch, int year) {
        if (standardOffset != Long.MIN_VALUE) {
            return standardOffset;
        }

        if (ruleCount > 0 && utcEpoch > cutoffTransition) {
            return offsetFromRules(utcEpoch, year);
        }

        if (utcEpoch > cutoffTransition) {
            return lastWall;
        }
        return offsetFromHistory(utcEpoch);
    }

    @Override
    public long getOffset(long utcEpoch) {
        final int y = getYear(utcEpoch);
        return getOffset(utcEpoch, y);
    }

    @Override
    public long getStandardOffset() {
        return baseStandardOffset;
    }

    @Override
    public boolean hasFixedOffset() {
        return standardOffset != Long.MIN_VALUE;
    }

    @Override
    public boolean hasRepeatedTimesOfDay() {
        return getRepeats().timesOfDay.length > 0;
    }

    @Override
    public boolean isRepeatedTimeOfDay(long timeOfDay) {
        assert timeOfDay >= 0 && timeOfDay < DAY_SECONDS * multiplier : "time of day out of range: " + timeOfDay;
        final long[] ranges = getRepeats().timesOfDay;
        for (int i = 0, n = ranges.length; i < n; i += 2) {
            if (timeOfDay >= ranges[i] && timeOfDay <= ranges[i + 1]) {
                return true;
            }
        }
        return false;
    }

    // Computes representable transitions in maxYear via java.time in epoch seconds, omitting
    // transitions past Long.MAX_VALUE instead of overflowing into negative timestamps.
    private Transition[] computeBoundaryTransitions(int year) {
        assert year == maxYear;
        final long maxEpochSecond = Long.MAX_VALUE / multiplier;
        final Transition[] transitions = new Transition[ruleCount];
        int count = 0;
        for (int i = 0; i < ruleCount; i++) {
            final ZoneOffsetTransition tr = lastRules[i].createTransition(year);
            final long epochSecond = tr.toEpochSecond();
            if (epochSecond <= maxEpochSecond) {
                transitions[count++] = new Transition(
                        tr.getOffsetBefore().getTotalSeconds() * multiplier,
                        tr.getOffsetAfter().getTotalSeconds() * multiplier,
                        epochSecond * multiplier
                );
            }
        }
        if (count == 0) {
            return EMPTY_TRANSITIONS;
        }
        return count == ruleCount ? transitions : Arrays.copyOf(transitions, count);
    }

    // Walks every clock change of the zone: the historic ones, which the wall offsets either side
    // of each historic transition describe, as offsetFromHistory() reads them, and those of the
    // rules, which change the clocks at the same local times every year. The rules of three years
    // give the gaps: those after the last historic transition in its year follow the last historic
    // repeat, and two more years show the gaps from one year to the next.
    private Repeats computeRepeats() {
        final LongList ranges = new LongList();
        // triples of the transition, repeatLo and repeatHi, see addRepeat()
        final LongList repeats = new LongList();
        long minGap = Long.MAX_VALUE;
        if (standardOffset == Long.MIN_VALUE) {
            final long day = DAY_SECONDS * multiplier;
            for (int i = 0, n = historicTransitions.size(); i < n; i++) {
                final long transition = historicTransitions.getQuick(i);
                addRepeat(
                        ranges,
                        repeats,
                        transition,
                        transition + wallOffsets[i + 1] * multiplier,
                        transition + wallOffsets[i] * multiplier,
                        day
                );
            }
            if (ruleCount > 0) {
                final int cutoffYear = getYear(cutoffTransition);
                for (int year = cutoffYear; year <= cutoffYear + 2; year++) {
                    final Transition[] transitions = getTransitions(year);
                    for (int i = 0, n = transitions.length; i < n; i++) {
                        final Transition tr = transitions[i];
                        if (tr.transition > cutoffTransition) {
                            addRepeat(ranges, repeats, tr.transition, tr.transition + tr.offsetAfter, tr.transition + tr.offsetBefore, day);
                        }
                    }
                }
            }
            // from the end of each repeat to the start of every later one
            for (int i = 0, n = repeats.size(); i < n; i += 3) {
                for (int j = 0; j < n; j += 3) {
                    if (repeats.getQuick(j) > repeats.getQuick(i)) {
                        minGap = Math.min(minGap, repeats.getQuick(j + 1) - repeats.getQuick(i + 2));
                    }
                }
            }
            if (ruleCount > 0) {
                // the rules set the clocks back every year, so the three years above hold two repeats
                assert minGap != Long.MAX_VALUE : "rules that never set the clocks back";
                minGap -= RULE_GAP_SLACK_DAYS * day;
            }
        }
        final long[] timesOfDay = new long[ranges.size()];
        for (int i = 0, n = timesOfDay.length; i < n; i++) {
            timesOfDay[i] = ranges.getQuick(i);
        }
        return new Repeats(minGap, timesOfDay);
    }

    private Transition[] computeTransitions(int year) {
        if (year == maxYear) {
            return computeBoundaryTransitions(year);
        }
        assert year < maxYear;
        final Transition[] transitions = new Transition[ruleCount];
        final boolean leap = isLeapYear(year);

        for (int i = 0; i < ruleCount; i++) {
            final TransitionRule zr = rules[i];
            final int offsetBefore = zr.offsetBefore;

            final int dom = zr.dom;
            final int month = zr.month;

            final int dow = zr.dow;
            long timestamp;
            if (dom < 0) {
                timestamp = toEpoch(
                        year,
                        leap,
                        month,
                        getDaysPerMonth(month, leap) + 1 + dom,
                        zr.hour,
                        zr.minute
                ) + zr.second * multiplier;
                if (dow > -1) {
                    timestamp = previousOrSameDayOfWeek(timestamp, dow);
                }
            } else {
                assert month > 0;
                timestamp = toEpoch(year, leap, month, dom, zr.hour, zr.minute) + zr.second * multiplier;
                if (dow > -1) {
                    timestamp = nextOrSameDayOfWeek(timestamp, dow);
                }
            }

            if (zr.midnightEOD) {
                timestamp = addDays(timestamp, 1);
            }

            switch (zr.timeDef) {
                case TransitionRule.UTC:
                    timestamp += (offsetBefore - ZoneOffset.UTC.getTotalSeconds()) * multiplier;
                    break;
                case TransitionRule.STANDARD:
                    timestamp += (offsetBefore - zr.standardOffset) * multiplier;
                    break;
                default: // WALL
                    break;
            }

            transitions[i] = new Transition(
                    zr.offsetBefore * multiplier,
                    zr.offsetAfter * multiplier,
                    timestamp - offsetBefore * multiplier // go back to epoch
            );
        }
        return transitions;
    }

    private long dstFromHistory(long utcEpoch) {
        int index = historicTransitions.binarySearch(utcEpoch, Vect.BIN_SEARCH_SCAN_UP);
        if (index == -1) {
            // utcEpoch precedes the first transition, which is therefore the next one
            return historicTransitions.size() > 0 ? historicTransitions.getQuick(0) : Long.MAX_VALUE;
        }

        if (index < 0) {
            index = -index - 2;
        }
        return historicTransitions.getQuick(index + 1);
    }

    private long dstFromRules(long utcEpoch, int year) {
        final Transition[] transitions = getTransitions(year);
        for (int i = 0, n = transitions.length; i < n; i++) {
            final long date = transitions[i].transition;
            if (utcEpoch < date) {
                return date;
            }
        }

        if (year < maxYear) {
            final Transition[] nextTransitions = getTransitions(year + 1);
            for (int i = 0, n = nextTransitions.length; i < n; i++) {
                final long date = nextTransitions[i].transition;
                if (utcEpoch < date) {
                    return date;
                }
            }
        }

        return Long.MAX_VALUE;
    }

    private long gapOffsetFromHistory(long localEpoch) {
        int index = localHistoricTransitions.binarySearch(localEpoch, Vect.BIN_SEARCH_SCAN_UP);
        if (index == -1) {
            return 0; // no offset switches, no gaps
        }

        if (index < 0) {
            index = -index - 2;
        }

        // check if the timestamp is within transition boundaries
        if ((index & 1) == 0) {
            // check if it's a gap transition
            int offsetBefore = wallOffsets[index / 2];
            int offsetAfter = wallOffsets[(index / 2) + 1];
            if (offsetBefore < offsetAfter) {
                return localEpoch - localHistoricTransitions.get(index);
            }
        }
        return 0;
    }

    private long gapOffsetFromRules(long localEpoch) {
        final int year = getYear(localEpoch);
        final Transition[] transitions = getTransitions(year);
        for (int i = 0, n = transitions.length; i < n; i++) {
            final Transition tr = transitions[i];
            if (tr.offsetAfter <= tr.offsetBefore) {
                continue;
            }
            if (tr.offsetBefore > 0 && tr.transition > Long.MAX_VALUE - tr.offsetBefore) {
                continue;
            }
            final long localBefore = tr.transition + tr.offsetBefore;
            if (localEpoch < localBefore) {
                continue;
            }
            if (tr.offsetAfter > 0 && tr.transition > Long.MAX_VALUE - tr.offsetAfter) {
                return localEpoch - localBefore;
            }
            final long localAfter = tr.transition + tr.offsetAfter;
            if (localEpoch < localAfter) {
                return localEpoch - localBefore;
            }
        }
        return 0;
    }

    private Repeats getRepeats() {
        Repeats repeats = this.repeats;
        if (repeats == null) {
            // threads that race here compute the same repeats, and the volatile write publishes them whole
            this.repeats = repeats = computeRepeats();
        }
        return repeats;
    }

    private Transition[] getTransitions(int year) {
        if (transitionsL1Cache != null && year >= L1_CACHE_YEAR_LO && year < L1_CACHE_YEAR_HI) {
            final Transition[] transitions = transitionsL1Cache[year - L1_CACHE_YEAR_LO];
            if (transitions != null) {
                return transitions;
            }
        }
        if (year > maxYear) {
            return EMPTY_TRANSITIONS;
        }

        final Transition[] transitions = transitionsL2Cache.get(year);
        if (transitions != null) {
            return transitions;
        }
        return transitionsL2Cache.computeIfAbsent(year, computeTransitionsRef);
    }

    private long localOffsetFromHistory(long localEpoch) {
        int index = localHistoricTransitions.binarySearch(localEpoch, Vect.BIN_SEARCH_SCAN_UP);
        if (index == -1) {
            return firstWall;
        }

        if (index < 0) {
            index = -index - 2;
        }

        // (index + 1) & ~0x1 aligns the index to 2, similar to how it's done in Bytes#align2b()
        index = (index + 1) & ~0x1;
        return wallOffsets[index / 2] * multiplier;
    }

    private long localOffsetFromRules(long localEpoch, int year) {
        final Transition[] transitions = getTransitions(year);
        long offsetAfter = firstRuleOffsetBefore;
        for (int i = 0, n = transitions.length; i < n; i++) {
            final Transition tr = transitions[i];
            // in case of gap transition, e.g. +01:00 to +02:00, use the "before" offset
            // for non-existing local timestamps
            final long maxOffset = Math.max(tr.offsetBefore, tr.offsetAfter);
            if (maxOffset > 0 && tr.transition > Long.MAX_VALUE - maxOffset) {
                return tr.offsetBefore;
            }
            if (localEpoch < tr.transition + maxOffset) {
                return tr.offsetBefore;
            }
            offsetAfter = tr.offsetAfter;
        }
        return offsetAfter;
    }

    private boolean localTransitionFreeRangeFromHistory(long localEpoch, long[] out) {
        final int index = localHistoricTransitions.binarySearch(localEpoch, Vect.BIN_SEARCH_SCAN_UP);
        if (index == -1) {
            return writeSafeRange(localEpoch, Long.MIN_VALUE, localHistoricTransitions.getQuick(0), firstWall, out);
        }
        final int slot = index < 0 ? -index - 2 : index;
        if ((slot & 1) == 0) {
            // Even slot: localEpoch falls inside a historic gap, fall-back repeat, or transition boundary.
            return false;
        }
        final int nextSlot = slot + 1;
        if (nextSlot >= localHistoricTransitions.size()) {
            // localEpoch equals localCutoffTransition; the slow path handles this exact cutoff tick.
            return false;
        }
        final long rawLo = localHistoricTransitions.getQuick(slot);
        final long rawHi = localHistoricTransitions.getQuick(nextSlot);
        final long offset = wallOffsets[nextSlot >>> 1] * multiplier;
        return writeSafeRange(localEpoch, rawLo, rawHi, offset, out);
    }

    private boolean localTransitionFreeRangeFromRules(long localEpoch, int year, long afterCutoff, long[] out) {
        final Transition[] transitions = getTransitions(year);
        final int n = transitions.length;
        long offset = firstRuleOffsetBefore;
        long rawLo = afterCutoff;
        long rawHi = Long.MAX_VALUE;
        int idx = 0;
        for (; idx < n; idx++) {
            final Transition tr = transitions[idx];
            final long trLo = addOffsetSaturatingMax(tr.transition, Math.min(tr.offsetBefore, tr.offsetAfter));
            if (localEpoch < trLo) {
                offset = tr.offsetBefore;
                rawHi = trLo;
                break;
            }
            final long trHi = addOffsetSaturatingMax(tr.transition, Math.max(tr.offsetBefore, tr.offsetAfter));
            if (localEpoch < trHi) {
                // localEpoch falls inside this rule transition's gap or fall-back repeat.
                return false;
            }
            offset = tr.offsetAfter;
            rawLo = Math.max(afterCutoff, trHi);
        }
        if (idx == 0) {
            final Transition[] prevTransitions = getTransitions(year - 1);
            for (int i = prevTransitions.length - 1; i >= 0; i--) {
                final Transition tr = prevTransitions[i];
                if (tr.transition > cutoffTransition) {
                    rawLo = Math.max(rawLo, addOffsetSaturatingMax(tr.transition, Math.max(tr.offsetBefore, tr.offsetAfter)));
                    break;
                }
            }
        }
        if (idx == n && year < maxYear) {
            final Transition[] nextTransitions = getTransitions(year + 1);
            if (nextTransitions.length > 0) {
                final Transition tr = nextTransitions[0];
                rawHi = addOffsetSaturatingMax(tr.transition, Math.min(tr.offsetBefore, tr.offsetAfter));
            }
        }
        return writeSafeRange(localEpoch, rawLo, rawHi, offset, out);
    }

    private long offsetFromHistory(long utcEpoch) {
        int index = historicTransitions.binarySearch(utcEpoch, Vect.BIN_SEARCH_SCAN_UP);
        if (index == -1) {
            return firstWall;
        }

        if (index < 0) {
            index = -index - 2;
        }
        return wallOffsets[index + 1] * multiplier;
    }

    private long offsetFromRules(long utcEpoch, int year) {
        final Transition[] transitions = getTransitions(year);
        long offsetAfter = firstRuleOffsetBefore;
        for (int i = 0, n = transitions.length; i < n; i++) {
            final Transition tr = transitions[i];
            if (utcEpoch < tr.transition) {
                return tr.offsetBefore;
            }
            offsetAfter = tr.offsetAfter;
        }
        return offsetAfter;
    }

    protected abstract long addDays(long epoch, int days);

    protected abstract int getDaysPerMonth(int month, boolean leapYear);

    protected abstract int getYear(long epoch);

    protected abstract boolean isLeapYear(int year);

    protected abstract long nextOrSameDayOfWeek(long epoch, int dow);

    protected abstract long previousOrSameDayOfWeek(long epoch, int dow);

    protected abstract long toEpoch(int year, boolean leapYear, int month, int day, int hour, int min);

    private static final class Repeats {
        // see getMinRepeatGap()
        private final long minGap;
        // the times of day that lie strictly inside the local times that a clock change repeats, as
        // closed ranges [lo, hi], see isRepeatedTimeOfDay()
        private final long[] timesOfDay;

        private Repeats(long minGap, long[] timesOfDay) {
            this.minGap = minGap;
            this.timesOfDay = timesOfDay;
        }
    }
}
