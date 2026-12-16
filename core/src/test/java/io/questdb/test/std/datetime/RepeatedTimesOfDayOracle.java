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

package io.questdb.test.std.datetime;

import io.questdb.std.LongList;
import io.questdb.std.datetime.TimeZoneRules;
import org.junit.Assert;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneOffsetTransitionRule;
import java.time.zone.ZoneRules;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.function.Function;

/**
 * Checks {@link TimeZoneRules#isRepeatedTimeOfDay(long)} and
 * {@link TimeZoneRules#hasRepeatedTimesOfDay()} against the clock changes that java.time reports
 * for a zone: its historic transitions, and a transition of each rule that recurs every year,
 * which repeats the same local times every year.
 */
public final class RepeatedTimesOfDayOracle {
    // a week-day rule moves a clock change by up to six days from one year to the next, so the gaps
    // between the repeats of the rules differ by up to two weeks from one pair of years to another
    private static final long RULE_GAP_SLACK_SECONDS = 15 * 86_400L;
    // any year makes a rule repeat the same local times
    private static final int RULE_YEAR = 2100;

    private RepeatedTimesOfDayOracle() {
    }

    /**
     * Checks {@link TimeZoneRules#getMinRepeatGap()} of every zone against the shortest gap between
     * the local times that two of its clock changes repeat from 1700 to 2300, measured from the end of
     * the earlier repeat to the start of the later one: no longer than that, and within the slack of
     * the rules below it.
     *
     * @param newRules       creates the rules under test from those of java.time
     * @param unitsPerSecond the resolution of the rules
     * @return the number of zones that repeat local times at two clock changes or more
     */
    public static int assertMinRepeatGapMatchesJavaTime(Function<ZoneRules, TimeZoneRules> newRules, long unitsPerSecond) {
        final Instant from = Instant.parse("1700-01-01T00:00:00Z");
        final Instant to = Instant.parse("2301-01-01T00:00:00Z");
        int zonesWithGaps = 0;
        for (String id : new TreeSet<>(ZoneId.getAvailableZoneIds())) {
            final ZoneRules zoneRules = ZoneId.of(id).getRules();
            // in seconds, which the local times of 2300 do not overflow in any resolution
            final LongList repeats = new LongList();
            for (ZoneOffsetTransition t = zoneRules.nextTransition(from); t != null && t.getInstant().isBefore(to); t = zoneRules.nextTransition(t.getInstant())) {
                if (t.isOverlap()) {
                    repeats.add(t.getDateTimeAfter().toEpochSecond(ZoneOffset.UTC), t.getDateTimeBefore().toEpochSecond(ZoneOffset.UTC));
                }
            }
            long minGapSeconds = Long.MAX_VALUE;
            for (int j = 2, n = repeats.size(); j < n; j += 2) {
                for (int i = 0; i < j; i += 2) {
                    minGapSeconds = Math.min(minGapSeconds, repeats.getQuick(j) - repeats.getQuick(i + 1));
                }
            }
            final long gap = newRules.apply(zoneRules).getMinRepeatGap();
            if (minGapSeconds == Long.MAX_VALUE) {
                Assert.assertEquals(id, Long.MAX_VALUE, gap);
            } else {
                zonesWithGaps++;
                final long minGap = minGapSeconds * unitsPerSecond;
                Assert.assertTrue(id + ": " + gap + " above " + minGap, gap <= minGap);
                Assert.assertTrue(id + ": " + gap + " far below " + minGap, gap >= minGap - RULE_GAP_SLACK_SECONDS * unitsPerSecond);
            }
        }
        return zonesWithGaps;
    }

    /**
     * Checks the rules of every zone, at the edges of the local times that each of its clock
     * changes repeats, one unit either side of them, and every 15 minutes of the day.
     *
     * @param newRules       creates the rules under test from those of java.time
     * @param unitsPerSecond the resolution of the rules
     * @return the number of zones whose clocks ever went back
     */
    public static int assertMatchesJavaTime(Function<ZoneRules, TimeZoneRules> newRules, long unitsPerSecond) {
        final long day = 86_400L * unitsPerSecond;
        int zonesWithRepeatedTimes = 0;
        for (String id : new TreeSet<>(ZoneId.getAvailableZoneIds())) {
            final ZoneRules zoneRules = ZoneId.of(id).getRules();
            final TimeZoneRules rules = newRules.apply(zoneRules);
            // the local times [repeatLo, repeatHi) that each clock change repeats
            final LongList repeats = repeatedLocalTimes(zoneRules, unitsPerSecond);
            final LongList probes = new LongList();
            for (int i = 0, n = repeats.size(); i < n; i++) {
                for (long delta = -1; delta <= 1; delta++) {
                    probes.add(Math.floorMod(repeats.getQuick(i) + delta, day));
                }
            }
            for (long t = 0; t < day; t += 900L * unitsPerSecond) {
                probes.add(t);
            }
            probes.add(day - 1);
            for (int i = 0, n = probes.size(); i < n; i++) {
                final long timeOfDay = probes.getQuick(i);
                Assert.assertEquals(
                        id + " at " + timeOfDay,
                        isRepeated(repeats, timeOfDay, day),
                        rules.isRepeatedTimeOfDay(timeOfDay)
                );
            }
            final boolean hasRepeatedTimes = repeats.size() > 0;
            Assert.assertEquals(id, hasRepeatedTimes, rules.hasRepeatedTimesOfDay());
            if (hasRepeatedTimes) {
                zonesWithRepeatedTimes++;
            }
        }
        return zonesWithRepeatedTimes;
    }

    /**
     * Returns the local times that the clock changes of the zone repeat, as pairs of local epochs
     * [repeatLo, repeatHi) in the given resolution: the clocks went back from repeatHi to repeatLo.
     */
    public static LongList repeatedLocalTimes(ZoneRules zoneRules, long unitsPerSecond) {
        final List<ZoneOffsetTransition> transitions = new ArrayList<>(zoneRules.getTransitions());
        for (ZoneOffsetTransitionRule rule : zoneRules.getTransitionRules()) {
            transitions.add(rule.createTransition(RULE_YEAR));
        }
        final LongList repeats = new LongList();
        for (int i = 0, n = transitions.size(); i < n; i++) {
            final ZoneOffsetTransition transition = transitions.get(i);
            if (transition.isOverlap()) {
                repeats.add(
                        transition.getDateTimeAfter().toEpochSecond(ZoneOffset.UTC) * unitsPerSecond,
                        transition.getDateTimeBefore().toEpochSecond(ZoneOffset.UTC) * unitsPerSecond
                );
            }
        }
        return repeats;
    }

    // Whether some date puts the time of day strictly inside a repeat: the first local time after
    // repeatLo at that time of day comes before repeatHi.
    private static boolean isRepeated(LongList repeats, long timeOfDay, long day) {
        for (int i = 0, n = repeats.size(); i < n; i += 2) {
            final long repeatLo = repeats.getQuick(i);
            final long first = repeatLo + 1 + Math.floorMod(timeOfDay - (repeatLo + 1), day);
            if (first < repeats.getQuick(i + 1)) {
                return true;
            }
        }
        return false;
    }
}
