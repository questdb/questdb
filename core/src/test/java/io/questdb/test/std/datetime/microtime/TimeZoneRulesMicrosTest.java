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

package io.questdb.test.std.datetime.microtime;

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.NumericException;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.FixedTimeZoneRule;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.microtime.TimeZoneRulesMicros;
import io.questdb.test.std.datetime.RepeatedTimesOfDayOracle;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.time.DayOfWeek;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Month;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneOffsetTransitionRule;
import java.time.zone.ZoneRules;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

public class TimeZoneRulesMicrosTest {
    private static final Log LOG = LogFactory.getLog(TimeZoneRulesMicrosTest.class);

    @Test
    public void testCompatibility() {
        Set<String> allZones = ZoneId.getAvailableZoneIds();
        List<String> zoneList = new ArrayList<>(allZones);
        Collections.sort(zoneList);
        List<ZoneId> zones = new ArrayList<>(zoneList.size());
        List<TimeZoneRulesMicros> zoneRules = new ArrayList<>(zoneList.size());

        for (String z : zoneList) {
            ZoneId zone = ZoneId.of(z);
            zones.add(zone);
            zoneRules.add(new TimeZoneRulesMicros(zone.getRules()));
        }

        long micros = Micros.toMicros(1900, 1, 1, 0, 0);
        long deadline = Micros.toMicros(2115, 12, 31, 0, 0);

        while (micros < deadline) {
            final int y = Micros.getYear(micros);

            Instant dt = Instant.ofEpochMilli(micros / 1000);

            for (int i = 0, n = zones.size(); i < n; i++) {
                ZoneId zone = zones.get(i);
                TimeZoneRulesMicros rules = zoneRules.get(i);

                ZonedDateTime zdt = dt.atZone(zone);

                long expected = zdt.getOffset().getTotalSeconds();
                // find out how much algo added to datetime itself
                long offset = rules.getOffset(micros, y);

                try {
                    Assert.assertEquals(expected, offset / Micros.SECOND_MICROS);
                } catch (Throwable e) {
                    System.out.println(zone.getId() + "; " + zdt + "; " + Micros.toString(micros + offset));
                    System.out.println("e: " + expected + "; a: " + offset);
                    System.out.println(dt);
                    System.out.println(Micros.toString(micros));
                    throw e;
                }
            }
            micros += Micros.DAY_MICROS;
        }
    }

    @Test
    public void testGapDuration() throws NumericException {
        final ZoneId zone = ZoneId.of("Europe/Berlin");
        final TimeZoneRulesMicros rules = new TimeZoneRulesMicros(zone.getRules());

        Assert.assertEquals(0, rules.getDstGapOffset(0));
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("1888-05-12T23:45:51.045Z")));

        // DST
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("2021-03-28T01:00:00.000Z")));
        Assert.assertEquals(0L, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("2021-03-28T02:00:00.000Z")));
        Assert.assertEquals(60001000L, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("2021-03-28T02:01:00.001Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("2021-03-28T03:00:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("2021-03-28T03:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("2021-10-31T01:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("2021-10-31T02:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("2021-10-31T03:01:00.000Z")));

        // historical
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("1997-03-30T01:01:00.000Z")));
        Assert.assertEquals(0L, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("1997-03-30T02:00:00.000Z")));
        Assert.assertEquals(60000001L, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("1997-03-30T02:01:00.000001Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("1997-03-30T03:00:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("1997-03-30T03:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("1997-10-26T01:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("1997-10-26T02:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(MicrosFormatUtils.parseTimestamp("1997-10-26T03:01:00.000Z")));
    }

    @Test
    public void testGetLocalTransitionFreeRange() {
        final long[] out = new long[3];
        final long hour = Micros.HOUR_MICROS;
        final long minute = Micros.MINUTE_MICROS;

        // 1. FixedTimeZoneRule: positive, negative, and zero offsets, plus Long sentinel boundaries.
        final FixedTimeZoneRule plusTwo = new FixedTimeZoneRule(2 * hour);
        Assert.assertTrue(plusTwo.getLocalTransitionFreeRange(0L, out));
        Assert.assertEquals(Long.MIN_VALUE + 1 + 2 * hour, out[0]);
        Assert.assertEquals(Long.MAX_VALUE, out[1]);
        Assert.assertEquals(2 * hour, out[2]);
        assertRangeFalseLeavesOutUnchanged(plusTwo, Long.MIN_VALUE, out);
        assertRangeFalseLeavesOutUnchanged(plusTwo, Long.MIN_VALUE + 2 * hour, out);
        assertRangeFalseLeavesOutUnchanged(plusTwo, Long.MAX_VALUE, out);

        final FixedTimeZoneRule minusFive = new FixedTimeZoneRule(-5 * hour);
        Assert.assertTrue(minusFive.getLocalTransitionFreeRange(0L, out));
        Assert.assertEquals(Long.MIN_VALUE + 1, out[0]);
        Assert.assertEquals(Long.MAX_VALUE - 5 * hour, out[1]);
        Assert.assertEquals(-5 * hour, out[2]);
        assertRangeFalseLeavesOutUnchanged(minusFive, Long.MIN_VALUE, out);
        assertRangeFalseLeavesOutUnchanged(minusFive, Long.MAX_VALUE - 5 * hour, out);
        assertRangeFalseLeavesOutUnchanged(minusFive, Long.MAX_VALUE, out);

        // 2. Fixed IANA zone (standardOffset != Long.MIN_VALUE in AbstractTimeZoneRules).
        final TimeZoneRulesMicros utc = new TimeZoneRulesMicros(ZoneId.of("UTC").getRules());
        Assert.assertTrue(utc.getLocalTransitionFreeRange(0L, out));
        Assert.assertEquals(Long.MIN_VALUE + 1, out[0]);
        Assert.assertEquals(Long.MAX_VALUE, out[1]);
        Assert.assertEquals(0L, out[2]);
        assertRangeFalseLeavesOutUnchanged(utc, Long.MIN_VALUE, out);
        assertRangeFalseLeavesOutUnchanged(utc, Long.MAX_VALUE, out);

        // 3. Asia/Tokyo (historic transitions, no future DST rules: ruleCount == 0).
        final ZoneRules tokyoZr = ZoneId.of("Asia/Tokyo").getRules();
        final TimeZoneRulesMicros tokyo = new TimeZoneRulesMicros(tokyoZr);
        final List<ZoneOffsetTransition> tokyoHist = tokyoZr.getTransitions();
        final ZoneOffsetTransition tokyoFirst = tokyoHist.get(0);
        final long tokyoFirstLo = tokyoFirst.toEpochSecond() * Micros.SECOND_MICROS
                + Math.min(tokyoFirst.getOffsetBefore().getTotalSeconds(), tokyoFirst.getOffsetAfter().getTotalSeconds()) * Micros.SECOND_MICROS;
        // Before first historic transition (index == -1).
        Assert.assertTrue(tokyo.getLocalTransitionFreeRange(tokyoFirstLo - Micros.DAY_MICROS, out));
        Assert.assertEquals(tokyoFirstLo, out[1]);
        Assert.assertEquals(tokyoFirst.getOffsetBefore().getTotalSeconds() * Micros.SECOND_MICROS, out[2]);
        // Exact last historic transition end (localCutoffTransition) returns false; +1us succeeds.
        final ZoneOffsetTransition tokyoLast = tokyoHist.get(tokyoHist.size() - 1);
        final long tokyoCutoff = tokyoLast.toEpochSecond() * Micros.SECOND_MICROS
                + Math.max(tokyoLast.getOffsetBefore().getTotalSeconds(), tokyoLast.getOffsetAfter().getTotalSeconds()) * Micros.SECOND_MICROS;
        assertRangeFalseLeavesOutUnchanged(tokyo, tokyoCutoff, out);
        Assert.assertTrue(tokyo.getLocalTransitionFreeRange(tokyoCutoff + 1, out));
        Assert.assertEquals(tokyoCutoff + 1, out[0]);
        Assert.assertEquals(Long.MAX_VALUE, out[1]);
        Assert.assertEquals(9 * hour, out[2]);

        // 4. Recurring-DST zone (Europe/Berlin): gap, fall-back repeat, Jan (idx == 0), Jul (0 < idx < n),
        // Dec (idx == n), historic odd/even slots, and maxYear.
        final TimeZoneRulesMicros berlin = new TimeZoneRulesMicros(ZoneId.of("Europe/Berlin").getRules());
        final long springGapStart = Micros.toMicros(2024, true, 3, 31, 2, 0);
        final long springGapEnd = Micros.toMicros(2024, true, 3, 31, 3, 0);
        final long fallRepeatStart = Micros.toMicros(2024, true, 10, 27, 2, 0);
        final long fallRepeatEnd = Micros.toMicros(2024, true, 10, 27, 3, 0);
        final long prevFallEnd = Micros.toMicros(2023, false, 10, 29, 3, 0);
        final long nextSpringStart = Micros.toMicros(2025, false, 3, 30, 2, 0);

        // Jan (idx == 0): [2023-10-29 03:00, 2024-03-31 02:00) with +1h
        Assert.assertTrue(berlin.getLocalTransitionFreeRange(Micros.toMicros(2024, true, 1, 15, 12, 0), out));
        Assert.assertEquals(prevFallEnd, out[0]);
        Assert.assertEquals(springGapStart, out[1]);
        Assert.assertEquals(hour, out[2]);
        // Inside spring gap -> false
        assertRangeFalseLeavesOutUnchanged(berlin, springGapStart, out);
        assertRangeFalseLeavesOutUnchanged(berlin, springGapStart + 30 * minute, out);
        assertRangeFalseLeavesOutUnchanged(berlin, springGapEnd - 1, out);
        // Summer (0 < idx < n): [2024-03-31 03:00, 2024-10-27 02:00) with +2h
        Assert.assertTrue(berlin.getLocalTransitionFreeRange(springGapEnd, out));
        Assert.assertEquals(springGapEnd, out[0]);
        Assert.assertEquals(fallRepeatStart, out[1]);
        Assert.assertEquals(2 * hour, out[2]);
        // Inside fall-back repeat -> false
        assertRangeFalseLeavesOutUnchanged(berlin, fallRepeatStart, out);
        assertRangeFalseLeavesOutUnchanged(berlin, fallRepeatStart + 30 * minute, out);
        assertRangeFalseLeavesOutUnchanged(berlin, fallRepeatEnd - 1, out);
        // Dec (idx == n): [2024-10-27 03:00, 2025-03-30 02:00) with +1h
        Assert.assertTrue(berlin.getLocalTransitionFreeRange(fallRepeatEnd, out));
        Assert.assertEquals(fallRepeatEnd, out[0]);
        Assert.assertEquals(nextSpringStart, out[1]);
        Assert.assertEquals(hour, out[2]);

        // Max year (year == maxYear, idx == n skips year + 1 lookup).
        final int maxYear = Micros.getYear(Long.MAX_VALUE);
        final long lateMaxYear = Micros.toMicros(maxYear, false, 12, 15, 0, 0);
        if (lateMaxYear > 0 && lateMaxYear < Long.MAX_VALUE) {
            verifyLocalTransitionFreeRangeAt("Europe/Berlin(maxYear)", berlin, lateMaxYear, out);
        }

        // 5. Exhaustive check across every available IANA zone around first/last historic transition,
        // cutoff year + 1, 2024 rule transitions, and extreme boundaries.
        final List<String> allZones = new ArrayList<>(ZoneId.getAvailableZoneIds());
        Collections.sort(allZones);
        for (String id : allZones) {
            final ZoneRules zr = ZoneId.of(id).getRules();
            final TimeZoneRulesMicros rules = new TimeZoneRulesMicros(zr);
            final List<ZoneOffsetTransition> hist = zr.getTransitions();
            if (!hist.isEmpty()) {
                final ZoneOffsetTransition[] histEdges = {hist.get(0), hist.get(hist.size() - 1)};
                for (ZoneOffsetTransition tr : histEdges) {
                    final long t = tr.toEpochSecond() * Micros.SECOND_MICROS;
                    final long ob = tr.getOffsetBefore().getTotalSeconds() * Micros.SECOND_MICROS;
                    final long oa = tr.getOffsetAfter().getTotalSeconds() * Micros.SECOND_MICROS;
                    final long lLo = t + Math.min(ob, oa);
                    final long lHi = t + Math.max(ob, oa);
                    verifyLocalTransitionFreeRangeAt(id, rules, lLo - Micros.DAY_MICROS, out);
                    verifyLocalTransitionFreeRangeAt(id, rules, lLo - 1, out);
                    verifyLocalTransitionFreeRangeAt(id, rules, lLo, out);
                    verifyLocalTransitionFreeRangeAt(id, rules, lHi - 1, out);
                    verifyLocalTransitionFreeRangeAt(id, rules, lHi, out);
                    verifyLocalTransitionFreeRangeAt(id, rules, lHi + 1, out);
                    verifyLocalTransitionFreeRangeAt(id, rules, lHi + Micros.DAY_MICROS, out);
                    final int nextYear = Micros.getYear(lHi) + 1;
                    if (nextYear < maxYear) {
                        verifyLocalTransitionFreeRangeAt(id, rules, Micros.toMicros(nextYear, false, 1, 15, 0, 0), out);
                    }
                }
            }
            verifyLocalTransitionFreeRangeAt(id, rules, Micros.toMicros(2024, true, 1, 15, 0, 0), out);
            verifyLocalTransitionFreeRangeAt(id, rules, Micros.toMicros(2024, true, 7, 15, 0, 0), out);
            verifyLocalTransitionFreeRangeAt(id, rules, Micros.toMicros(2024, true, 12, 15, 0, 0), out);
            verifyLocalTransitionFreeRangeAt(id, rules, Long.MIN_VALUE, out);
            verifyLocalTransitionFreeRangeAt(id, rules, Long.MIN_VALUE + 1, out);
            verifyLocalTransitionFreeRangeAt(id, rules, Long.MAX_VALUE - 1, out);
            verifyLocalTransitionFreeRangeAt(id, rules, Long.MAX_VALUE, out);
        }
    }

    @Test
    public void testGetLocalTransitionFreeRangeSparseL1Cache() {
        final ZoneOffset offM5 = ZoneOffset.ofHours(-5);
        final ZoneOffset offM4 = ZoneOffset.ofHours(-4);
        final ZoneOffset offM3 = ZoneOffset.ofHours(-3);
        final ZoneOffset offM1 = ZoneOffset.ofHours(-1);
        final ZoneOffset off0 = ZoneOffset.UTC;
        final ZoneOffset off1 = ZoneOffset.ofHours(1);
        final ZoneOffsetTransitionRule spring = ZoneOffsetTransitionRule.of(
                Month.MARCH, 25, DayOfWeek.SUNDAY, LocalTime.of(1, 0), false,
                ZoneOffsetTransitionRule.TimeDefinition.UTC, off0, off0, off1
        );
        final ZoneOffsetTransitionRule autumn = ZoneOffsetTransitionRule.of(
                Month.OCTOBER, 25, DayOfWeek.SUNDAY, LocalTime.of(1, 0), false,
                ZoneOffsetTransitionRule.TimeDefinition.UTC, off0, off1, off0
        );
        final long[] out = new long[3];

        // 1. cutoffYear inside [2001, 2050] with historic transition before the year's first rule:
        //    probing before the first rule invokes getTransitions(cutoffYear - 1), whose L1 slot is null.
        final ZoneRules cutoff2025 = ZoneRules.of(
                off0,
                off0,
                List.of(),
                List.of(ZoneOffsetTransition.of(LocalDateTime.of(2025, 1, 10, 0, 0), offM1, off0)),
                List.of(spring, autumn)
        );
        final TimeZoneRulesMicros rules2025 = new TimeZoneRulesMicros(cutoff2025);
        final long feb2025 = Micros.toMicros(2025, false, 2, 1, 0, 0);
        Assert.assertTrue(rules2025.getLocalTransitionFreeRange(feb2025, out));
        Assert.assertEquals(Micros.toMicros(2025, false, 1, 10, 1, 0) + 1L, out[0]);
        Assert.assertEquals(Micros.toMicros(2025, false, 3, 30, 1, 0), out[1]);
        Assert.assertEquals(0L, out[2]);
        verifyLocalTransitionFreeRangeAt("synthetic-cutoff-2025", rules2025, feb2025, out);

        // 2. cutoffYear == 2051 leaves transitionsL1Cache null; probing early 2051 calls getTransitions(2050).
        final ZoneRules cutoff2051 = ZoneRules.of(
                off0,
                off0,
                List.of(),
                List.of(ZoneOffsetTransition.of(LocalDateTime.of(2051, 1, 10, 0, 0), offM1, off0)),
                List.of(spring, autumn)
        );
        final TimeZoneRulesMicros rules2051 = new TimeZoneRulesMicros(cutoff2051);
        final long feb2051 = Micros.toMicros(2051, false, 2, 1, 0, 0);
        Assert.assertTrue(rules2051.getLocalTransitionFreeRange(feb2051, out));
        Assert.assertEquals(Micros.toMicros(2051, false, 1, 10, 1, 0) + 1L, out[0]);
        Assert.assertEquals(Micros.toMicros(2051, false, 3, 26, 1, 0), out[1]);
        Assert.assertEquals(0L, out[2]);
        verifyLocalTransitionFreeRangeAt("synthetic-cutoff-2051", rules2051, feb2051, out);

        // 3. Negative-offset cutoff on Jan 1 UTC has localCutoffTransition in Dec of cutoffYear - 1,
        //    so a post-cutoff local timestamp in Dec of cutoffYear - 1 queries getTransitions(cutoffYear - 1).
        final ZoneOffsetTransitionRule springNeg = ZoneOffsetTransitionRule.of(
                Month.MARCH, 25, DayOfWeek.SUNDAY, LocalTime.of(6, 0), false,
                ZoneOffsetTransitionRule.TimeDefinition.UTC, offM4, offM4, offM3
        );
        final ZoneOffsetTransitionRule autumnNeg = ZoneOffsetTransitionRule.of(
                Month.OCTOBER, 25, DayOfWeek.SUNDAY, LocalTime.of(6, 0), false,
                ZoneOffsetTransitionRule.TimeDefinition.UTC, offM4, offM3, offM4
        );
        final ZoneRules yearBoundaryNeg = ZoneRules.of(
                offM4,
                offM4,
                List.of(),
                List.of(ZoneOffsetTransition.of(LocalDateTime.of(2024, 12, 31, 20, 0), offM5, offM4)),
                List.of(springNeg, autumnNeg)
        );
        final TimeZoneRulesMicros rulesNeg = new TimeZoneRulesMicros(yearBoundaryNeg);
        final long dec31Late = Micros.toMicros(2024, true, 12, 31, 22, 0);
        Assert.assertEquals(-4 * Micros.HOUR_MICROS, rulesNeg.getLocalOffset(dec31Late));
        Assert.assertEquals(0L, rulesNeg.getDstGapOffset(dec31Late));
        Assert.assertTrue(rulesNeg.getLocalTransitionFreeRange(dec31Late, out));
        Assert.assertEquals(Micros.toMicros(2024, true, 12, 31, 21, 0) + 1L, out[0]);
        Assert.assertEquals(Micros.toMicros(2025, false, 3, 30, 2, 0), out[1]);
        Assert.assertEquals(-4 * Micros.HOUR_MICROS, out[2]);
        verifyLocalTransitionFreeRangeAt("synthetic-neg-year-boundary", rulesNeg, dec31Late, out);
    }

    @Test
    public void testGetNextDSTBeforeFirstTransition() {
        // Antarctica/Troll's first-ever DST transition is after 1970 (2005); for an instant before
        // it, getNextDST must return that transition, not Long.MAX_VALUE ("no more transitions").
        final ZoneId zone = ZoneId.of("Antarctica/Troll");
        final TimeZoneRulesMicros rules = new TimeZoneRulesMicros(zone.getRules());
        final long beforeFirst = Micros.toMicros(2000, 1, 1, 0, 0);
        final long next = rules.getNextDST(beforeFirst);
        Assert.assertNotEquals(Long.MAX_VALUE, next);
        Assert.assertTrue(next > beforeFirst);
        // the offset genuinely changes at that transition
        Assert.assertNotEquals(rules.getOffset(beforeFirst), rules.getOffset(next));
    }

    @Test
    public void testMaxYearBoundariesMatchJavaTime() {
        final Set<String> allZones = ZoneId.getAvailableZoneIds();
        final List<String> zoneList = new ArrayList<>(allZones);
        Collections.sort(zoneList);

        final long maxMicrosSec = Long.MAX_VALUE / Micros.SECOND_MICROS;
        final long[] sampleTimestamps = {
                Micros.toMicros(294_246, false, 11, 1, 0, 0),
                Micros.toMicros(294_246, false, 12, 31, 23, 59),
                Micros.toMicros(294_247, false, 1, 1, 0, 0),
                Micros.toMicros(294_247, false, 1, 10, 0, 0),
                Long.MAX_VALUE
        };

        for (int i = 0, n = zoneList.size(); i < n; i++) {
            final String tz = zoneList.get(i);
            final ZoneRules zr = ZoneId.of(tz).getRules();
            final TimeZoneRulesMicros rules = new TimeZoneRulesMicros(zr);

            for (long ts : sampleTimestamps) {
                final Instant inst = Instant.ofEpochSecond(
                        Math.floorDiv(ts, Micros.SECOND_MICROS),
                        Math.floorMod(ts, Micros.SECOND_MICROS) * 1_000L
                );
                final long expectedOffset = zr.getOffset(inst).getTotalSeconds() * Micros.SECOND_MICROS;
                Assert.assertEquals(tz + " getOffset at " + inst, expectedOffset, rules.getOffset(ts));

                final ZoneOffsetTransition nextTr = zr.nextTransition(inst);
                final long expectedNextDst = (nextTr == null || nextTr.toEpochSecond() > maxMicrosSec)
                        ? Long.MAX_VALUE
                        : nextTr.toEpochSecond() * Micros.SECOND_MICROS;
                Assert.assertEquals(tz + " getNextDST at " + inst, expectedNextDst, rules.getNextDST(ts));

                final LocalDateTime ldt = LocalDateTime.ofInstant(inst, ZoneOffset.UTC);
                final ZoneOffsetTransition localTr = zr.getTransition(ldt);
                final long expectedLocalOffset = (localTr != null
                        ? localTr.getOffsetBefore().getTotalSeconds()
                        : zr.getOffset(ldt).getTotalSeconds()) * Micros.SECOND_MICROS;
                Assert.assertEquals(tz + " getLocalOffset at " + ldt, expectedLocalOffset, rules.getLocalOffset(ts));

                final long expectedGap = (localTr != null && localTr.isGap())
                        ? Duration.between(localTr.getDateTimeBefore(), ldt).toNanos() / 1_000L
                        : 0L;
                Assert.assertEquals(tz + " getDstGapOffset at " + ldt, expectedGap, rules.getDstGapOffset(ts));
            }
        }
    }

    @Test
    public void testMinRepeatGap() {
        // London repeated 02:00 to 03:00 on 1945-07-15, when it left double summer time, and again on
        // 1945-10-07, 2015 hours after the first repeat ended, when it left summer time. Its rules
        // set the clocks back once a year, so the gap keeps two weeks of slack for their week days.
        final TimeZoneRulesMicros london = new TimeZoneRulesMicros(ZoneId.of("Europe/London").getRules());
        Assert.assertEquals((2015 - 14 * 24) * Micros.HOUR_MICROS, london.getMinRepeatGap());
        // Addis Ababa set its clocks back once, from local mean time, and Dubai never did.
        Assert.assertEquals(Long.MAX_VALUE, new TimeZoneRulesMicros(ZoneId.of("Africa/Addis_Ababa").getRules()).getMinRepeatGap());
        Assert.assertEquals(Long.MAX_VALUE, new TimeZoneRulesMicros(ZoneId.of("Asia/Dubai").getRules()).getMinRepeatGap());
        Assert.assertEquals(Long.MAX_VALUE, new TimeZoneRulesMicros(ZoneId.of("UTC").getRules()).getMinRepeatGap());
        Assert.assertEquals(Long.MAX_VALUE, new FixedTimeZoneRule(Micros.HOUR_MICROS).getMinRepeatGap());
    }

    @Test
    public void testMinRepeatGapMatchesJavaTime() {
        final int zoneCount = RepeatedTimesOfDayOracle.assertMinRepeatGapMatchesJavaTime(TimeZoneRulesMicros::new, Micros.SECOND_MICROS);
        // most zones set their clocks back more than once, if only for summer time in the wars
        Assert.assertTrue(String.valueOf(zoneCount), zoneCount > 300);
    }

    @Test
    public void testPerformance() {
        Set<String> allZones = ZoneId.getAvailableZoneIds();
        List<String> zoneList = new ArrayList<>(allZones);
        Collections.sort(zoneList);
        List<ZoneId> zones = new ArrayList<>(zoneList.size());
        List<TimeZoneRulesMicros> zoneRules = new ArrayList<>(zoneList.size());

        for (String z : zoneList) {
            ZoneId zone = ZoneId.of(z);
            zones.add(zone);
            zoneRules.add(new TimeZoneRulesMicros(zone.getRules()));
        }

        long millis = Micros.toMicros(1900, 1, 1, 0, 0);
        long deadline = Micros.toMicros(2615, 12, 31, 0, 0);

        while (millis < deadline) {
            for (int i = 0, n = zones.size(); i < n; i++) {
                zoneRules.get(i).getOffset(millis);
            }
            millis += Micros.DAY_MICROS;
        }
    }

    @Test
    public void testRepeatedTimesOfDay() {
        // London repeats 01:00 to 02:00 when it leaves summer time, as it has since 1981, and
        // repeated 02:00 to 03:00 from 1916 to 1980. A time of day where a repeat starts or ends is
        // not strictly inside it.
        final TimeZoneRulesMicros london = new TimeZoneRulesMicros(ZoneId.of("Europe/London").getRules());
        Assert.assertTrue(london.hasRepeatedTimesOfDay());
        Assert.assertFalse(london.isRepeatedTimeOfDay(0));
        Assert.assertFalse(london.isRepeatedTimeOfDay(Micros.HOUR_MICROS - 1));
        Assert.assertFalse(london.isRepeatedTimeOfDay(Micros.HOUR_MICROS));
        Assert.assertTrue(london.isRepeatedTimeOfDay(Micros.HOUR_MICROS + 1));
        Assert.assertTrue(london.isRepeatedTimeOfDay(Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS));
        Assert.assertTrue(london.isRepeatedTimeOfDay(2 * Micros.HOUR_MICROS - 1));
        Assert.assertFalse(london.isRepeatedTimeOfDay(2 * Micros.HOUR_MICROS));
        Assert.assertTrue(london.isRepeatedTimeOfDay(2 * Micros.HOUR_MICROS + 1));
        Assert.assertTrue(london.isRepeatedTimeOfDay(3 * Micros.HOUR_MICROS - 1));
        Assert.assertFalse(london.isRepeatedTimeOfDay(3 * Micros.HOUR_MICROS));
        Assert.assertFalse(london.isRepeatedTimeOfDay(9 * Micros.HOUR_MICROS));
        Assert.assertFalse(london.isRepeatedTimeOfDay(Micros.DAY_MICROS - 1));

        // New York set its clocks back from 12:03:58 to 12:00 when it took up standard time on
        // 1883-11-18.
        final TimeZoneRulesMicros newYork = new TimeZoneRulesMicros(ZoneId.of("America/New_York").getRules());
        final long noon = 12 * Micros.HOUR_MICROS;
        Assert.assertFalse(newYork.isRepeatedTimeOfDay(noon));
        Assert.assertTrue(newYork.isRepeatedTimeOfDay(noon + 1));
        Assert.assertTrue(newYork.isRepeatedTimeOfDay(noon + 3 * Micros.MINUTE_MICROS + 58 * Micros.SECOND_MICROS - 1));
        Assert.assertFalse(newYork.isRepeatedTimeOfDay(noon + 3 * Micros.MINUTE_MICROS + 58 * Micros.SECOND_MICROS));

        // Juneau repeated a whole day from 15:33:32 on 1867-10-18, when Alaska moved to the American
        // side of the date line, so every other time of day lies strictly inside that repeat.
        final TimeZoneRulesMicros juneau = new TimeZoneRulesMicros(ZoneId.of("America/Juneau").getRules());
        final long juneauRepeatLo = 15 * Micros.HOUR_MICROS + 33 * Micros.MINUTE_MICROS + 32 * Micros.SECOND_MICROS;
        Assert.assertFalse(juneau.isRepeatedTimeOfDay(juneauRepeatLo));
        Assert.assertTrue(juneau.isRepeatedTimeOfDay(juneauRepeatLo - 1));
        Assert.assertTrue(juneau.isRepeatedTimeOfDay(juneauRepeatLo + 1));
        Assert.assertTrue(juneau.isRepeatedTimeOfDay(0));
        Assert.assertTrue(juneau.isRepeatedTimeOfDay(9 * Micros.HOUR_MICROS));
        Assert.assertTrue(juneau.isRepeatedTimeOfDay(Micros.DAY_MICROS - 1));

        // St. John's went back from 00:01 to 23:01 in the autumns of 1987 to 2010, a repeat across
        // midnight.
        final TimeZoneRulesMicros stJohns = new TimeZoneRulesMicros(ZoneId.of("America/St_Johns").getRules());
        Assert.assertTrue(stJohns.isRepeatedTimeOfDay(0));
        Assert.assertTrue(stJohns.isRepeatedTimeOfDay(Micros.MINUTE_MICROS - 1));
        Assert.assertFalse(stJohns.isRepeatedTimeOfDay(Micros.MINUTE_MICROS));
        Assert.assertTrue(stJohns.isRepeatedTimeOfDay(Micros.DAY_MICROS - 1));

        // Dubai only ever set its clocks forward, from local mean time to +04:00.
        final TimeZoneRulesMicros dubai = new TimeZoneRulesMicros(ZoneId.of("Asia/Dubai").getRules());
        Assert.assertFalse(dubai.hasRepeatedTimesOfDay());
        Assert.assertFalse(dubai.isRepeatedTimeOfDay(Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS));

        // A zone without clock changes, and a fixed offset.
        final TimeZoneRulesMicros utc = new TimeZoneRulesMicros(ZoneId.of("UTC").getRules());
        Assert.assertFalse(utc.hasRepeatedTimesOfDay());
        Assert.assertFalse(utc.isRepeatedTimeOfDay(Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS));
        final FixedTimeZoneRule fixed = new FixedTimeZoneRule(Micros.HOUR_MICROS);
        Assert.assertFalse(fixed.hasRepeatedTimesOfDay());
        Assert.assertFalse(fixed.isRepeatedTimeOfDay(Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS));
    }

    @Test
    public void testRepeatedTimesOfDayMatchJavaTime() {
        final int zoneCount = RepeatedTimesOfDayOracle.assertMatchesJavaTime(TimeZoneRulesMicros::new, Micros.SECOND_MICROS);
        // most zones moved their clocks back at some point, from local mean time if not later
        Assert.assertTrue(String.valueOf(zoneCount), zoneCount > 400);
    }

    @Test
    public void testRepeatedTimesOfDayOnConcurrentFirstUse() throws Exception {
        // The rules find the repeated times of day when first asked, and the threads of concurrent
        // queries may ask at once. Each round starts the threads on fresh rules together.
        final ZoneId zone = ZoneId.of("Europe/London");
        final int threadCount = 4;
        final long repeated = Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS;
        final long notRepeated = 9 * Micros.HOUR_MICROS;
        final long minRepeatGap = (2015 - 14 * 24) * Micros.HOUR_MICROS;
        for (int round = 0; round < 20; round++) {
            final TimeZoneRulesMicros rules = new TimeZoneRulesMicros(zone.getRules());
            final CyclicBarrier barrier = new CyclicBarrier(threadCount);
            final AtomicInteger mismatches = new AtomicInteger();
            final AtomicInteger failures = new AtomicInteger();
            final Thread[] threads = new Thread[threadCount];
            for (int i = 0; i < threadCount; i++) {
                final int firstAsk = i % 3;
                threads[i] = new Thread(() -> {
                    try {
                        barrier.await();
                        final boolean hasRepeatedTimes;
                        switch (firstAsk) {
                            case 0 -> hasRepeatedTimes = rules.hasRepeatedTimesOfDay();
                            case 1 -> hasRepeatedTimes = rules.isRepeatedTimeOfDay(repeated);
                            default ->
                                    hasRepeatedTimes = rules.getMinRepeatGap() == minRepeatGap && rules.hasRepeatedTimesOfDay();
                        }
                        if (!hasRepeatedTimes
                                || !rules.isRepeatedTimeOfDay(repeated)
                                || rules.isRepeatedTimeOfDay(notRepeated)
                                || rules.getMinRepeatGap() != minRepeatGap) {
                            mismatches.incrementAndGet();
                        }
                    } catch (Throwable e) {
                        LOG.error().$(e).$();
                        failures.incrementAndGet();
                    }
                });
                threads[i].start();
            }
            for (Thread thread : threads) {
                thread.join();
            }
            Assert.assertEquals("round " + round, 0, failures.get());
            Assert.assertEquals("round " + round, 0, mismatches.get());
        }
    }

    @Test
    public void testSingle() {
        ZoneId zone = ZoneId.of("GMT");
        TimeZoneRulesMicros rules = new TimeZoneRulesMicros(zone.getRules());

        int y = 2017;
        int m = 3;
        int d = 29;

        LocalDateTime dt = LocalDateTime.of(y, m, d, 0, 0);
        long millis = Micros.toMicros(y, m, d, 0, 0);

        ZonedDateTime zdt = dt.atZone(zone);
        long expected = zdt.getOffset().getTotalSeconds();

        // find out how much algo added to datetime itself
        long changed = Micros.toMicros(zdt.getYear(), zdt.getMonthValue(), zdt.getDayOfMonth(), zdt.getHour(), zdt.getMinute()) + zdt.getSecond() * 1000L;
        // add any extra time
        expected += (changed - millis) / 1000;
        long offset = rules.getOffset(millis, y);

        try {
            Assert.assertEquals(expected, offset / 1000);
        } catch (Throwable e) {
            System.out.println(zone.getId() + "; " + zdt + "; " + Micros.toString(millis + offset));
            throw e;
        }
    }

    @Test
    public void testToUtcCompatibility() {
        final Rnd rnd = TestUtils.generateRandom(LOG);

        final Set<String> allZones = ZoneId.getAvailableZoneIds();
        final List<String> zoneList = new ArrayList<>(allZones);
        Collections.sort(zoneList);
        final List<ZoneId> zones = new ArrayList<>(zoneList.size());
        final List<TimeZoneRulesMicros> zoneRules = new ArrayList<>(zoneList.size());

        for (String z : zoneList) {
            ZoneId zone = ZoneId.of(z);
            zones.add(zone);
            zoneRules.add(new TimeZoneRulesMicros(zone.getRules()));
        }

        final DateTimeFormatter localDateTimeFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'.000Z'");
        long micros = Micros.toMicros(1900, 1, 1, 0, 0);
        final long deadline = Micros.toMicros(2115, 12, 31, 0, 0);
        final long step = Math.max(1, rnd.nextLong(30)) * Micros.DAY_MICROS;
        LocalDateTime dt;
        while (micros < deadline) {
            try {
                dt = LocalDateTime.parse(Micros.toString(micros), localDateTimeFormat);
            } catch (Throwable e) {
                System.out.println(micros);
                throw e;
            }

            for (int i = 0, n = zones.size(); i < n; i++) {
                ZoneId zone = zones.get(i);
                TimeZoneRulesMicros rules = zoneRules.get(i);

                ZonedDateTime zdt = dt.atZone(zone);

                long expected = zdt.toInstant().toEpochMilli() * Micros.MILLI_MICROS;
                // find out how much algo added to datetime itself
                long offset = rules.getLocalOffset(dt.toInstant(ZoneOffset.UTC).toEpochMilli() * Micros.MILLI_MICROS);
                long actual = micros - offset;

                try {
                    Assert.assertEquals(expected, actual);
                } catch (Throwable e) {
                    System.out.println(micros);
                    System.out.println(zone.getId() + "; " + zdt + "; " + Micros.toString(actual));
                    System.out.println("e: " + expected + "; a: " + actual);
                    System.out.println(dt);
                    System.out.println(Micros.toString(micros));
                    throw e;
                }
            }
            micros += step;
        }
    }

    private static void assertRangeFalseLeavesOutUnchanged(TimeZoneRules rules, long localEpoch, long[] out) {
        out[0] = 111L;
        out[1] = 222L;
        out[2] = 333L;
        Assert.assertFalse(rules.getLocalTransitionFreeRange(localEpoch, out));
        Assert.assertEquals(111L, out[0]);
        Assert.assertEquals(222L, out[1]);
        Assert.assertEquals(333L, out[2]);
    }

    private static void verifyLocalTransitionFreeRangeAt(String zone, TimeZoneRules rules, long x, long[] out) {
        out[0] = 111L;
        out[1] = 222L;
        out[2] = 333L;
        if (!rules.getLocalTransitionFreeRange(x, out)) {
            Assert.assertEquals(111L, out[0]);
            Assert.assertEquals(222L, out[1]);
            Assert.assertEquals(333L, out[2]);
            return;
        }
        final long lo = out[0];
        final long hi = out[1];
        final long off = out[2];
        Assert.assertTrue(zone + ": x not in [lo, hi)", x >= lo && x < hi);
        Assert.assertTrue(zone + ": lo must exclude Long.MIN_VALUE", lo > Long.MIN_VALUE);
        final long[] probes = {lo, x, hi - 1};
        for (long p : probes) {
            final long u = Math.subtractExact(p, off);
            Assert.assertEquals(zone + ": getLocalOffset mismatch at " + p, off, rules.getLocalOffset(p));
            Assert.assertEquals(zone + ": getOffset mismatch at " + u, off, rules.getOffset(u));
            final long nextDst = rules.getNextDST(u);
            if (nextDst != Long.MAX_VALUE) {
                final long offAfter = rules.getOffset(nextDst);
                Assert.assertFalse(
                        zone + ": repeated local time inside safe range at " + p,
                        offAfter < off && p - offAfter >= nextDst
                );
            }
        }
    }
}
