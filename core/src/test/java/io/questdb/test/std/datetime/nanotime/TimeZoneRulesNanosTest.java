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

package io.questdb.test.std.datetime.nanotime;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.griffin.engine.groupby.SimpleTimestampSampler;
import io.questdb.griffin.engine.groupby.TimezoneFloorTimestampSampler;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.NumericException;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.FixedTimeZoneRule;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.datetime.nanotime.TimeZoneRulesNanos;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Month;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneOffsetTransitionRule;
import java.time.zone.ZoneRules;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

public class TimeZoneRulesNanosTest {
    private static final Log LOG = LogFactory.getLog(TimeZoneRulesNanosTest.class);

    private static void assertFirstInstant(String zone, ZoneRules zoneRules, TimeZoneRulesNanos rules, long local) {
        final LocalDateTime ldt = LocalDateTime.ofEpochSecond(Math.floorDiv(local, Nanos.SECOND_NANOS), (int) Math.floorMod(local, Nanos.SECOND_NANOS), ZoneOffset.UTC);
        final List<ZoneOffset> offsets = zoneRules.getValidOffsets(ldt);
        final long expected = offsets.isEmpty()
                ? zoneRules.getTransition(ldt).getInstant().getEpochSecond() * Nanos.SECOND_NANOS
                : local - Math.max(offsets.get(0).getTotalSeconds(), offsets.get(offsets.size() - 1).getTotalSeconds()) * Nanos.SECOND_NANOS;
        Assert.assertEquals(zone + " " + ldt, expected, rules.getFirstInstantAtOrAfter(local));
    }

    private static void assertHighWater(String zone, ZoneRules zoneRules, TimeZoneRulesNanos rules, long utc) {
        final Instant instant = Instant.ofEpochSecond(Math.floorDiv(utc, Nanos.SECOND_NANOS), Math.floorMod(utc, Nanos.SECOND_NANOS));
        long expected = utc + zoneRules.getOffset(instant).getTotalSeconds() * Nanos.SECOND_NANOS;
        final ZoneOffsetTransition previous = zoneRules.previousTransition(instant.plusNanos(1));
        if (previous != null && previous.isOverlap()) {
            final long localBefore = previous.getDateTimeBefore().toEpochSecond(ZoneOffset.UTC) * Nanos.SECOND_NANOS;
            expected = Math.max(expected, localBefore - 1);
        }
        Assert.assertEquals(zone + " " + instant, expected, rules.getWallClockHighWater(utc));
    }

    @Test
    public void testCompatibility() {
        Set<String> allZones = ZoneId.getAvailableZoneIds();
        List<String> zoneList = new ArrayList<>(allZones);
        Collections.sort(zoneList);
        List<ZoneId> zones = new ArrayList<>(zoneList.size());
        List<TimeZoneRulesNanos> zoneRules = new ArrayList<>(zoneList.size());

        for (String z : zoneList) {
            ZoneId zone = ZoneId.of(z);
            zones.add(zone);
            zoneRules.add(new TimeZoneRulesNanos(zone.getRules()));
        }

        long nanos = Nanos.toNanos(1900, 1, 1, 0, 0);
        long deadline = Nanos.toNanos(2115, 12, 31, 0, 0);

        while (nanos < deadline) {
            final int y = Nanos.getYear(nanos);

            Instant dt = Instant.ofEpochMilli(nanos / 1000_000);

            for (int i = 0, n = zones.size(); i < n; i++) {
                ZoneId zone = zones.get(i);
                TimeZoneRulesNanos rules = zoneRules.get(i);
                ZonedDateTime zdt = dt.atZone(zone);
                long expected = zdt.getOffset().getTotalSeconds();
                // find out how much algo added to datetime itself
                long offset = rules.getOffset(nanos, y);

                try {
                    Assert.assertEquals(expected, offset / Nanos.SECOND_NANOS);
                } catch (Throwable e) {
                    System.out.println(zone.getId() + "; " + zdt + "; " + Nanos.toString(nanos + offset));
                    System.out.println("e: " + expected + "; a: " + offset);
                    System.out.println(dt);
                    System.out.println(Nanos.toString(nanos));
                    throw e;
                }
            }
            nanos += Nanos.DAY_NANOS;
        }
    }

    @Test
    public void testCutoffYearCacheAndFallbackBoundary() {
        final ZoneOffset stdNeg = ZoneOffset.ofHours(-5);
        final ZoneOffset dstNeg = ZoneOffset.ofHours(-4);
        final List<ZoneOffsetTransitionRule> negRules = List.of(
                ZoneOffsetTransitionRule.of(
                        Month.MARCH, 8, DayOfWeek.SUNDAY, LocalTime.of(2, 0), false,
                        ZoneOffsetTransitionRule.TimeDefinition.WALL, stdNeg, stdNeg, dstNeg
                ),
                ZoneOffsetTransitionRule.of(
                        Month.NOVEMBER, 1, DayOfWeek.SUNDAY, LocalTime.of(2, 0), false,
                        ZoneOffsetTransitionRule.TimeDefinition.WALL, stdNeg, dstNeg, stdNeg
                )
        );

        // cutoffYear = 2025 with Jan-1 UTC cutoff in a negative-offset zone (localCutoffTransition in Dec 31, 2024).
        final ZoneRules cutoff2025 = ZoneRules.of(
                stdNeg,
                dstNeg,
                Collections.emptyList(),
                List.of(ZoneOffsetTransition.of(LocalDateTime.of(2024, 12, 31, 20, 0), dstNeg, stdNeg)),
                negRules
        );
        final TimeZoneRulesNanos rules2025 = new TimeZoneRulesNanos(cutoff2025);
        final long cutoff2025HighWater = Nanos.toNanos(2024, 12, 31, 20, 0) - 1;
        Assert.assertEquals(cutoff2025HighWater, rules2025.getWallClockHighWater(Nanos.toNanos(2025, 1, 1, 0, 0)));
        Assert.assertEquals(cutoff2025HighWater, rules2025.getWallClockHighWater(Nanos.toNanos(2025, 1, 1, 0, 30) + 123));
        Assert.assertEquals(TimeZoneRules.wallClockHighWater(rules2025, Nanos.toNanos(2025, 1, 1, 0, 30) + 123),
                rules2025.getWallClockHighWater(Nanos.toNanos(2025, 1, 1, 0, 30) + 123));
        assertHighWater("cutoff2025", cutoff2025, rules2025, Nanos.toNanos(2025, 1, 1, 1, 0));
        assertHighWater("cutoff2025", cutoff2025, rules2025, Nanos.toNanos(2025, 1, 15, 12, 0) + 777);
        for (long local : new long[]{
                Nanos.toNanos(2024, 12, 31, 19, 30) + 456,
                Nanos.toNanos(2024, 12, 31, 20, 0),
                Nanos.toNanos(2024, 12, 31, 21, 0) + 999,
                Nanos.toNanos(2025, 1, 1, 0, 30)
        }) {
            assertFirstInstant("cutoff2025", cutoff2025, rules2025, local);
            Assert.assertEquals(0, rules2025.getDstGapOffset(local));
        }

        // Non-null previous rule transition <= cutoffTransition: mid-year and post-rule historic fall-backs.
        final ZoneOffset stdPos = ZoneOffset.ofHours(1);
        final ZoneOffset dstPos = ZoneOffset.ofHours(2);
        final ZoneRules midYearCutoff = ZoneRules.of(
                stdPos,
                dstPos,
                Collections.emptyList(),
                List.of(ZoneOffsetTransition.of(LocalDateTime.of(2025, 6, 15, 3, 0), dstPos, stdPos)),
                List.of(
                        ZoneOffsetTransitionRule.of(
                                Month.MARCH, 25, DayOfWeek.SUNDAY, LocalTime.of(2, 0), false,
                                ZoneOffsetTransitionRule.TimeDefinition.WALL, stdPos, dstPos, stdPos
                        ),
                        ZoneOffsetTransitionRule.of(
                                Month.OCTOBER, 25, DayOfWeek.SUNDAY, LocalTime.of(2, 0), false,
                                ZoneOffsetTransitionRule.TimeDefinition.WALL, stdPos, stdPos, dstPos
                        )
                )
        );
        final TimeZoneRulesNanos midYearRules = new TimeZoneRulesNanos(midYearCutoff);
        Assert.assertEquals(Nanos.toNanos(2025, 6, 15, 3, 0) - 1, midYearRules.getWallClockHighWater(Nanos.toNanos(2025, 6, 15, 1, 30) + 123));
        Assert.assertEquals(TimeZoneRules.wallClockHighWater(midYearRules, Nanos.toNanos(2025, 6, 15, 1, 30) + 123),
                midYearRules.getWallClockHighWater(Nanos.toNanos(2025, 6, 15, 1, 30) + 123));
        Assert.assertEquals(Nanos.toNanos(2025, 6, 15, 3, 0), midYearRules.getWallClockHighWater(Nanos.toNanos(2025, 6, 15, 2, 0)));

        final ZoneRules postRuleCutoff = ZoneRules.of(
                stdPos,
                dstPos,
                Collections.emptyList(),
                List.of(ZoneOffsetTransition.of(LocalDateTime.of(2025, 11, 15, 3, 0), dstPos, stdPos)),
                List.of(
                        ZoneOffsetTransitionRule.of(
                                Month.MARCH, 25, DayOfWeek.SUNDAY, LocalTime.of(2, 0), false,
                                ZoneOffsetTransitionRule.TimeDefinition.WALL, stdPos, stdPos, dstPos
                        ),
                        ZoneOffsetTransitionRule.of(
                                Month.OCTOBER, 25, DayOfWeek.SUNDAY, LocalTime.of(3, 0), false,
                                ZoneOffsetTransitionRule.TimeDefinition.WALL, stdPos, dstPos, stdPos
                        )
                )
        );
        final TimeZoneRulesNanos postRuleRules = new TimeZoneRulesNanos(postRuleCutoff);
        Assert.assertEquals(Nanos.toNanos(2025, 11, 15, 3, 0) - 1, postRuleRules.getWallClockHighWater(Nanos.toNanos(2025, 11, 15, 1, 30) + 123));
        Assert.assertEquals(TimeZoneRules.wallClockHighWater(postRuleRules, Nanos.toNanos(2025, 11, 15, 1, 30) + 123),
                postRuleRules.getWallClockHighWater(Nanos.toNanos(2025, 11, 15, 1, 30) + 123));
        Assert.assertEquals(Nanos.toNanos(2025, 11, 15, 3, 0), postRuleRules.getWallClockHighWater(Nanos.toNanos(2025, 11, 15, 2, 0)));

        // cutoffYear = 2051 -> transitionsL1Cache == null; queries touching year 2050 must fall through to L2.
        final ZoneRules cutoff2051 = ZoneRules.of(
                stdNeg,
                dstNeg,
                Collections.emptyList(),
                List.of(ZoneOffsetTransition.of(LocalDateTime.of(2050, 12, 31, 20, 0), dstNeg, stdNeg)),
                negRules
        );
        final TimeZoneRulesNanos rules2051 = new TimeZoneRulesNanos(cutoff2051);
        Assert.assertEquals(Nanos.toNanos(2050, 12, 31, 20, 0) - 1, rules2051.getWallClockHighWater(Nanos.toNanos(2051, 1, 1, 0, 30) + 321));
        assertHighWater("cutoff2051", cutoff2051, rules2051, Nanos.toNanos(2051, 1, 15, 12, 0));
        assertFirstInstant("cutoff2051", cutoff2051, rules2051, Nanos.toNanos(2050, 12, 31, 21, 0) + 654);
        Assert.assertEquals(0, rules2051.getDstGapOffset(Nanos.toNanos(2050, 12, 31, 21, 0) + 654));
    }

    @Test
    public void testDomainExtremesClampWithoutOverflow() {
        final TimeZoneRulesNanos berlin = new TimeZoneRulesNanos(ZoneId.of("Europe/Berlin").getRules());
        final TimeZoneRulesNanos kolkata = new TimeZoneRulesNanos(ZoneId.of("Asia/Kolkata").getRules());
        final TimeZoneRulesNanos newYork = new TimeZoneRulesNanos(ZoneId.of("America/New_York").getRules());
        final TimeZoneRulesNanos fixedPos = new TimeZoneRulesNanos(ZoneRules.of(ZoneOffset.ofHours(5)));
        final TimeZoneRulesNanos fixedNeg = new TimeZoneRulesNanos(ZoneRules.of(ZoneOffset.ofHours(-5)));
        final TimeZoneRulesNanos fixedZero = new TimeZoneRulesNanos(ZoneRules.of(ZoneOffset.UTC));
        final FixedTimeZoneRule fixedRulePos = new FixedTimeZoneRule(5 * Nanos.HOUR_NANOS);
        final FixedTimeZoneRule fixedRuleNeg = new FixedTimeZoneRule(-5 * Nanos.HOUR_NANOS);

        // Positive-offset zones clamp upward at Long.MAX_VALUE for wallClockHighWater and downward at Long.MIN_VALUE + 1 for firstInstantAtOrAfter.
        Assert.assertEquals(Long.MAX_VALUE, berlin.getWallClockHighWater(Long.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, berlin.getWallClockHighWater(Long.MAX_VALUE - Nanos.HOUR_NANOS));
        Assert.assertEquals(Long.MAX_VALUE - 2 * Nanos.HOUR_NANOS, berlin.getFirstInstantAtOrAfter(Long.MAX_VALUE));
        Assert.assertEquals(Long.MIN_VALUE + 1, berlin.getFirstInstantAtOrAfter(Long.MIN_VALUE + 1));
        Assert.assertEquals(Long.MIN_VALUE + 1 + berlin.getOffset(Long.MIN_VALUE + 1), berlin.getWallClockHighWater(Long.MIN_VALUE + 1));

        Assert.assertEquals(Long.MAX_VALUE, kolkata.getWallClockHighWater(Long.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, kolkata.getWallClockHighWater(Long.MAX_VALUE - Nanos.HOUR_NANOS));
        Assert.assertEquals(Long.MAX_VALUE - (5 * Nanos.HOUR_NANOS + 30 * Nanos.MINUTE_NANOS), kolkata.getFirstInstantAtOrAfter(Long.MAX_VALUE));
        Assert.assertEquals(Long.MIN_VALUE + 1, kolkata.getFirstInstantAtOrAfter(Long.MIN_VALUE + 1));
        Assert.assertEquals(Long.MIN_VALUE + 1 + kolkata.getOffset(Long.MIN_VALUE + 1), kolkata.getWallClockHighWater(Long.MIN_VALUE + 1));

        // Negative-offset zones clamp downward at Long.MIN_VALUE + 1 for wallClockHighWater and upward at Long.MAX_VALUE for firstInstantAtOrAfter.
        Assert.assertEquals(Long.MAX_VALUE - 4 * Nanos.HOUR_NANOS, newYork.getWallClockHighWater(Long.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, newYork.getFirstInstantAtOrAfter(Long.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, newYork.getFirstInstantAtOrAfter(Long.MAX_VALUE - Nanos.HOUR_NANOS));
        Assert.assertEquals(Long.MIN_VALUE + 1, newYork.getWallClockHighWater(Long.MIN_VALUE + 1));
        Assert.assertEquals(Long.MIN_VALUE + 1, newYork.getWallClockHighWater(Long.MIN_VALUE + Nanos.HOUR_NANOS));
        Assert.assertEquals(Long.MIN_VALUE + 1 - newYork.getLocalOffset(Long.MIN_VALUE + 1), newYork.getFirstInstantAtOrAfter(Long.MIN_VALUE + 1));

        // Fixed-offset rules clamp symmetrically and never return Long.MIN_VALUE (Numbers.LONG_NULL).
        for (TimeZoneRules r : new TimeZoneRules[]{fixedPos, fixedRulePos}) {
            Assert.assertEquals(Long.MAX_VALUE, r.getWallClockHighWater(Long.MAX_VALUE));
            Assert.assertEquals(Long.MAX_VALUE - 5 * Nanos.HOUR_NANOS, r.getFirstInstantAtOrAfter(Long.MAX_VALUE));
            Assert.assertEquals(Long.MIN_VALUE + 1, r.getFirstInstantAtOrAfter(Long.MIN_VALUE + 1));
            Assert.assertEquals(Long.MIN_VALUE + 1 + 5 * Nanos.HOUR_NANOS, r.getWallClockHighWater(Long.MIN_VALUE + 1));
        }
        for (TimeZoneRules r : new TimeZoneRules[]{fixedNeg, fixedRuleNeg}) {
            Assert.assertEquals(Long.MAX_VALUE - 5 * Nanos.HOUR_NANOS, r.getWallClockHighWater(Long.MAX_VALUE));
            Assert.assertEquals(Long.MAX_VALUE, r.getFirstInstantAtOrAfter(Long.MAX_VALUE));
            Assert.assertEquals(Long.MIN_VALUE + 1, r.getWallClockHighWater(Long.MIN_VALUE + 1));
            Assert.assertEquals(Long.MIN_VALUE + 1 + 5 * Nanos.HOUR_NANOS, r.getFirstInstantAtOrAfter(Long.MIN_VALUE + 1));
        }
        Assert.assertEquals(Long.MAX_VALUE, fixedZero.getWallClockHighWater(Long.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, fixedZero.getFirstInstantAtOrAfter(Long.MAX_VALUE));
        Assert.assertEquals(Long.MIN_VALUE + 1, fixedZero.getWallClockHighWater(Long.MIN_VALUE + 1));
        Assert.assertEquals(Long.MIN_VALUE + 1, fixedZero.getFirstInstantAtOrAfter(Long.MIN_VALUE + 1));

        // Upper-range overlap where utcEpoch + offset does not overflow, while nextDst + firstOffset - 1 does.
        final ZoneOffset nearMaxStd = ZoneOffset.ofHours(1);
        final ZoneOffset nearMaxDst = ZoneOffset.ofHours(3);
        final ZoneRules nearMaxFallback = ZoneRules.of(
                nearMaxStd,
                nearMaxDst,
                Collections.emptyList(),
                List.of(ZoneOffsetTransition.of(LocalDateTime.of(2025, 4, 12, 0, 30), nearMaxDst, nearMaxStd)),
                List.of(
                        ZoneOffsetTransitionRule.of(
                                Month.JANUARY, 1, null, LocalTime.of(0, 0), false,
                                ZoneOffsetTransitionRule.TimeDefinition.UTC, nearMaxStd, nearMaxStd, nearMaxDst
                        ),
                        ZoneOffsetTransitionRule.of(
                                Month.APRIL, 11, null, LocalTime.of(21, 30), false,
                                ZoneOffsetTransitionRule.TimeDefinition.UTC, nearMaxStd, nearMaxDst, nearMaxStd
                        )
                )
        );
        final TimeZoneRulesNanos nearMaxRules = new TimeZoneRulesNanos(nearMaxFallback);
        Assert.assertEquals(Long.MAX_VALUE, nearMaxRules.getWallClockHighWater(Nanos.toNanos(2262, 4, 11, 22, 0)));

        // Upper-range overlap in Europe/Berlin (Oct 2261) preserves exact nanosecond high-water mark.
        final ZoneRules berlinZoneRules = ZoneId.of("Europe/Berlin").getRules();
        final ZoneOffsetTransition berlinFall2261 = berlinZoneRules.nextTransition(Instant.parse("2261-10-01T00:00:00Z"));
        final long fallTransition = berlinFall2261.getInstant().getEpochSecond() * Nanos.SECOND_NANOS;
        assertHighWater("Europe/Berlin", berlinZoneRules, berlin, fallTransition - 1);
        assertHighWater("Europe/Berlin", berlinZoneRules, berlin, fallTransition);
        assertHighWater("Europe/Berlin", berlinZoneRules, berlin, fallTransition + 123);
        assertHighWater("Europe/Berlin", berlinZoneRules, berlin, fallTransition + Nanos.HOUR_NANOS - 1);
        assertHighWater("Europe/Berlin", berlinZoneRules, berlin, fallTransition + Nanos.HOUR_NANOS);

        // Never return Long.MIN_VALUE across extreme probes, and TimezoneFloorTimestampSampler must not spin.
        final long[] extremes = {
                Long.MIN_VALUE + 1,
                Long.MIN_VALUE + 2,
                Long.MIN_VALUE + Nanos.HOUR_NANOS,
                Long.MAX_VALUE - Nanos.HOUR_NANOS,
                Long.MAX_VALUE - 1,
                Long.MAX_VALUE
        };
        for (TimeZoneRules tz : new TimeZoneRules[]{berlin, kolkata, newYork, fixedPos, fixedNeg, fixedZero, fixedRulePos, fixedRuleNeg}) {
            for (long t : extremes) {
                Assert.assertNotEquals(Long.MIN_VALUE, tz.getWallClockHighWater(t));
                Assert.assertNotEquals(Long.MIN_VALUE, tz.getFirstInstantAtOrAfter(t));
            }
            final TimezoneFloorTimestampSampler sampler = new TimezoneFloorTimestampSampler(
                    new SimpleTimestampSampler(Nanos.DAY_NANOS, ColumnType.TIMESTAMP_NANO),
                    tz,
                    'd'
            );
            Assert.assertEquals(Long.MAX_VALUE, sampler.nextTimestamp(Long.MAX_VALUE));
            Assert.assertEquals(Long.MAX_VALUE, sampler.nextTimestamp(Long.MAX_VALUE - Nanos.HOUR_NANOS));
            Assert.assertTrue(sampler.round(Long.MAX_VALUE) > 0);
            sampler.setLocalAnchor(Long.MIN_VALUE + 1);
            Assert.assertEquals(Long.MIN_VALUE, sampler.previousTimestamp(Long.MIN_VALUE + 1));
        }
    }

    @Test
    public void testFirstInstantAndWallClockHighWaterAroundTransitions() {
        final String[] zones = {
                "Europe/Berlin", "America/New_York", "Australia/Sydney", "Australia/Lord_Howe", "Europe/Dublin",
                "America/Havana", "Pacific/Apia", "America/Sao_Paulo", "Asia/Tehran", "UTC"
        };
        final long minute = Nanos.MINUTE_NANOS;
        final long[] fractions = {0, 1, 999, 1_000, 123_456_789, Nanos.SECOND_NANOS - 1};
        for (String id : zones) {
            final ZoneRules zoneRules = ZoneId.of(id).getRules();
            final TimeZoneRulesNanos rules = new TimeZoneRulesNanos(zoneRules);
            ZoneOffsetTransition tr = zoneRules.nextTransition(Instant.parse("1970-01-01T00:00:00Z"));
            while (tr != null && tr.getInstant().isBefore(Instant.parse("2045-01-01T00:00:00Z"))) {
                final long transition = tr.getInstant().getEpochSecond() * Nanos.SECOND_NANOS;
                final long localBefore = tr.getDateTimeBefore().toEpochSecond(ZoneOffset.UTC) * Nanos.SECOND_NANOS;
                final long localAfter = tr.getDateTimeAfter().toEpochSecond(ZoneOffset.UTC) * Nanos.SECOND_NANOS;
                for (long d = -26 * 60; d <= 26 * 60; d += 7) {
                    final long fraction = fractions[(int) Math.floorMod(d, fractions.length)];
                    assertHighWater(id, zoneRules, rules, transition + d * minute + fraction);
                    assertFirstInstant(id, zoneRules, rules, localBefore + d * minute + fraction);
                }
                final long repeatEnd = transition + localBefore - localAfter;
                for (long edge : new long[]{transition - 1, transition, transition + 1, transition + 1_000, repeatEnd - 1_001, repeatEnd - 1_000, repeatEnd - 999, repeatEnd - 1, repeatEnd}) {
                    assertHighWater(id, zoneRules, rules, edge);
                }
                for (long edge : new long[]{localBefore - 1, localBefore, localBefore + 1, localAfter - 1_001, localAfter - 1, localAfter, localAfter + 1}) {
                    assertFirstInstant(id, zoneRules, rules, edge);
                }
                tr = zoneRules.nextTransition(tr.getInstant());
            }
        }
    }

    @Test
    public void testGapDuration() throws NumericException {
        final ZoneId zone = ZoneId.of("Europe/Berlin");
        final TimeZoneRulesNanos rules = new TimeZoneRulesNanos(zone.getRules());

        Assert.assertEquals(0, rules.getDstGapOffset(0));
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("1888-05-12T23:45:51.045Z")));

        // DST
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("2021-03-28T01:00:00.000Z")));
        Assert.assertEquals(0L, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("2021-03-28T02:00:00.000Z")));
        Assert.assertEquals(60001000000L, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("2021-03-28T02:01:00.001Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("2021-03-28T03:00:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("2021-03-28T03:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("2021-10-31T01:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("2021-10-31T02:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("2021-10-31T03:01:00.000Z")));

        // historical
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("1997-03-30T01:01:00.000Z")));
        Assert.assertEquals(0L, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("1997-03-30T02:00:00.000Z")));
        Assert.assertEquals(60000001000L, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("1997-03-30T02:01:00.000001Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("1997-03-30T03:00:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("1997-03-30T03:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("1997-10-26T01:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("1997-10-26T02:01:00.000Z")));
        Assert.assertEquals(0, rules.getDstGapOffset(NanosTimestampDriver.INSTANCE.parseFloorLiteral("1997-10-26T03:01:00.000Z")));
    }

    @Test
    public void testGapNanosecondPrecision() throws NumericException {
        assertGapNanosecondPrecision("Europe/Berlin", "1893-04-01T00:00:00Z", 392 * Nanos.SECOND_NANOS);
        assertGapNanosecondPrecision("Europe/Berlin", "2021-03-28T02:00:00Z", Nanos.HOUR_NANOS);
        final ZoneId zone = ZoneId.of("America/New_York");
        final LocalDateTime gapStart = zone.getRules().nextTransition(Instant.parse("2262-01-01T00:00:00Z")).getDateTimeBefore();
        assertGapNanosecondPrecision(zone.getId(), gapStart.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME) + "Z", Nanos.HOUR_NANOS);
    }

    @Test
    public void testNegativeTransitionNanosecondPrecision() throws NumericException {
        final TimeZoneRulesNanos rules = new TimeZoneRulesNanos(ZoneId.of("Europe/Berlin").getRules());
        final long transition = NanosTimestampDriver.INSTANCE.parseFloorLiteral("1893-03-31T23:06:32Z");
        Assert.assertEquals(3208 * Nanos.SECOND_NANOS, rules.getOffset(transition - 1));
        Assert.assertEquals(Nanos.HOUR_NANOS, rules.getOffset(transition));
        Assert.assertEquals(transition, rules.getNextDST(transition - 1));
        final long gapEnd = NanosTimestampDriver.INSTANCE.parseFloorLiteral("1893-04-01T00:06:32Z");
        Assert.assertEquals(3208 * Nanos.SECOND_NANOS, rules.getLocalOffset(gapEnd - 1));
        Assert.assertEquals(Nanos.HOUR_NANOS, rules.getLocalOffset(gapEnd));
    }

    @Test
    public void testRangeBoundaryCompatibility() {
        final List<String> zones = new ArrayList<>(ZoneId.getAvailableZoneIds());
        Collections.sort(zones);
        for (String zoneName : zones) {
            final ZoneId zone = ZoneId.of(zoneName);
            final TimeZoneRulesNanos rules = new TimeZoneRulesNanos(zone.getRules());
            for (long epoch : new long[]{Long.MIN_VALUE + 1, Long.MAX_VALUE}) {
                final Instant instant = Instant.ofEpochSecond(Math.floorDiv(epoch, Nanos.SECOND_NANOS), Math.floorMod(epoch, Nanos.SECOND_NANOS));
                final LocalDateTime local = LocalDateTime.ofInstant(instant, ZoneOffset.UTC);
                final long offset = zone.getRules().getOffset(instant).getTotalSeconds() * Nanos.SECOND_NANOS;
                Assert.assertEquals(zoneName, offset, rules.getOffset(epoch));
                Assert.assertEquals(zoneName, offset, rules.getOffset(epoch, local.getYear()));
                final List<ZoneOffset> validOffsets = zone.getRules().getValidOffsets(local);
                final ZoneOffset localOffset = validOffsets.isEmpty() ? zone.getRules().getTransition(local).getOffsetBefore() : validOffsets.get(0);
                Assert.assertEquals(zoneName, localOffset.getTotalSeconds() * Nanos.SECOND_NANOS, rules.getLocalOffset(epoch));
                Assert.assertEquals(zoneName, localOffset.getTotalSeconds() * Nanos.SECOND_NANOS, rules.getLocalOffset(epoch, local.getYear()));
            }
        }
    }

    @Test
    public void testPerformance() {
        Set<String> allZones = ZoneId.getAvailableZoneIds();
        List<String> zoneList = new ArrayList<>(allZones);
        Collections.sort(zoneList);
        List<ZoneId> zones = new ArrayList<>(zoneList.size());
        List<TimeZoneRulesNanos> zoneRules = new ArrayList<>(zoneList.size());

        for (String z : zoneList) {
            ZoneId zone = ZoneId.of(z);
            zones.add(zone);
            zoneRules.add(new TimeZoneRulesNanos(zone.getRules()));
        }

        long nanos = Nanos.toNanos(1900, 1, 1, 0, 0);
        long deadline = Nanos.toNanos(2615, 12, 31, 0, 0);

        while (nanos < deadline) {
            for (int i = 0, n = zones.size(); i < n; i++) {
                zoneRules.get(i).getOffset(nanos);
            }
            nanos += Nanos.DAY_NANOS;
        }
    }

    @Test
    public void testSingle() {
        ZoneId zone = ZoneId.of("GMT");
        TimeZoneRulesNanos rules = new TimeZoneRulesNanos(zone.getRules());

        int y = 2017;
        int m = 3;
        int d = 29;

        LocalDateTime dt = LocalDateTime.of(y, m, d, 0, 0);
        long nanos = Nanos.toNanos(y, m, d, 0, 0);

        ZonedDateTime zdt = dt.atZone(zone);
        long expected = zdt.getOffset().getTotalSeconds();

        // find out how much algo added to datetime itself
        long changed = Nanos.toNanos(zdt.getYear(), zdt.getMonthValue(), zdt.getDayOfMonth(), zdt.getHour(), zdt.getMinute()) + zdt.getSecond() * 1000L;
        // add any extra time
        expected += (changed - nanos) / 1000;
        long offset = rules.getOffset(nanos, y);

        try {
            Assert.assertEquals(expected, offset / 1000);
        } catch (Throwable e) {
            System.out.println(zone.getId() + "; " + zdt + "; " + Nanos.toString(nanos + offset));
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
        final List<TimeZoneRulesNanos> zoneRules = new ArrayList<>(zoneList.size());

        for (String z : zoneList) {
            ZoneId zone = ZoneId.of(z);
            zones.add(zone);
            zoneRules.add(new TimeZoneRulesNanos(zone.getRules()));
        }

        final DateTimeFormatter localDateTimeFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'.000Z'");
        long nanos = Nanos.toNanos(1900, 1, 1, 0, 0);
        final long deadline = Nanos.toNanos(2115, 12, 31, 0, 0);
        final long step = Math.max(1, rnd.nextLong(30)) * Nanos.DAY_NANOS;
        LocalDateTime dt;
        while (nanos < deadline) {
            try {
                dt = LocalDateTime.parse(Nanos.toString(nanos), localDateTimeFormat);
            } catch (Throwable e) {
                System.out.println(nanos);
                throw e;
            }

            for (int i = 0, n = zones.size(); i < n; i++) {
                ZoneId zone = zones.get(i);
                TimeZoneRulesNanos rules = zoneRules.get(i);

                ZonedDateTime zdt = dt.atZone(zone);

                long expected = zdt.toInstant().toEpochMilli() * Nanos.MILLI_NANOS;
                // find out how much algo added to datetime itself
                long offset = rules.getLocalOffset(dt.toInstant(ZoneOffset.UTC).toEpochMilli() * Nanos.MILLI_NANOS);
                long actual = nanos - offset;

                try {
                    Assert.assertEquals(expected, actual);
                } catch (Throwable e) {
                    System.out.println(nanos);
                    System.out.println(zone.getId() + "; " + zdt + "; " + Nanos.toString(actual));
                    System.out.println("e: " + expected + "; a: " + actual);
                    System.out.println(dt);
                    System.out.println(Nanos.toString(nanos));
                    throw e;
                }
            }
            nanos += step;
        }
    }

    @Test
    public void testUpperRangeLocalOffset() {
        final TimeZoneRulesNanos rules = new TimeZoneRulesNanos(ZoneId.of("America/New_York").getRules());
        final long local = Nanos.toNanos(2262, 4, 9, 0, 0);
        Assert.assertEquals(-4 * Nanos.HOUR_NANOS, rules.getLocalOffset(local));
        Assert.assertEquals(-4 * Nanos.HOUR_NANOS, rules.getLocalOffset(local, 2262));
    }

    @Test
    public void testUpperRangeNextDST() {
        final ZoneId zone = ZoneId.of("America/New_York");
        final TimeZoneRulesNanos rules = new TimeZoneRulesNanos(zone.getRules());
        final long transition = zone.getRules().nextTransition(Instant.parse("2262-01-01T00:00:00Z")).toEpochSecond() * Nanos.SECOND_NANOS;
        Assert.assertEquals(transition, rules.getNextDST(transition - 1));
        Assert.assertEquals(transition, rules.getNextDST(transition - 1, 2262));
        Assert.assertEquals(Long.MAX_VALUE, rules.getNextDST(transition));
        Assert.assertEquals(Long.MAX_VALUE, rules.getNextDST(transition, 2262));
        Assert.assertEquals(Long.MAX_VALUE, rules.getNextDST(Long.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, new TimeZoneRulesNanos(ZoneId.of("GMT").getRules()).getNextDST(0));
    }

    @Test
    public void testUpperRangeOffset() {
        final TimeZoneRulesNanos rules = new TimeZoneRulesNanos(ZoneId.of("America/New_York").getRules());
        final long utc = Nanos.toNanos(2262, 4, 9, 6, 0);
        Assert.assertEquals(-4 * Nanos.HOUR_NANOS, rules.getOffset(utc));
        Assert.assertEquals(-4 * Nanos.HOUR_NANOS, rules.getOffset(utc, 2262));
    }

    private static void assertGapNanosecondPrecision(String zoneName, String localStart, long duration) throws NumericException {
        final TimeZoneRulesNanos rules = new TimeZoneRulesNanos(ZoneId.of(zoneName).getRules());
        final long start = NanosTimestampDriver.INSTANCE.parseFloorLiteral(localStart);
        Assert.assertEquals(0, rules.getDstGapOffset(start - 1));
        Assert.assertEquals(0, rules.getDstGapOffset(start));
        Assert.assertEquals(1, rules.getDstGapOffset(start + 1));
        Assert.assertEquals(999, rules.getDstGapOffset(start + 999));
        Assert.assertEquals(1000, rules.getDstGapOffset(start + 1000));
        Assert.assertEquals(123456789, rules.getDstGapOffset(start + 123456789));
        Assert.assertEquals(duration - 1, rules.getDstGapOffset(start + duration - 1));
        Assert.assertEquals(0, rules.getDstGapOffset(start + duration));
        Assert.assertEquals(0, rules.getDstGapOffset(start + duration + 1));
    }
}
