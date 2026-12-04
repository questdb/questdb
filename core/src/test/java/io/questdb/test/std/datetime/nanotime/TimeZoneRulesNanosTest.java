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

import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.NumericException;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.FixedTimeZoneRule;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.datetime.nanotime.TimeZoneRulesNanos;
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

public class TimeZoneRulesNanosTest {
    private static final Log LOG = LogFactory.getLog(TimeZoneRulesNanosTest.class);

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
    public void testGetLocalTransitionFreeRangeSparseL1Cache() {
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

        final ZoneRules cutoff2025 = ZoneRules.of(
                off0,
                off0,
                List.of(),
                List.of(ZoneOffsetTransition.of(LocalDateTime.of(2025, 1, 10, 0, 0), offM1, off0)),
                List.of(spring, autumn)
        );
        final TimeZoneRulesNanos rules2025 = new TimeZoneRulesNanos(cutoff2025);
        final long feb2025 = Nanos.toNanos(2025, false, 2, 1, 0, 0);
        Assert.assertTrue(rules2025.getLocalTransitionFreeRange(feb2025, out));
        Assert.assertEquals(Nanos.toNanos(2025, false, 1, 10, 1, 0) + 1L, out[0]);
        Assert.assertEquals(Nanos.toNanos(2025, false, 3, 30, 1, 0), out[1]);
        Assert.assertEquals(0L, out[2]);

        final ZoneRules cutoff2051 = ZoneRules.of(
                off0,
                off0,
                List.of(),
                List.of(ZoneOffsetTransition.of(LocalDateTime.of(2051, 1, 10, 0, 0), offM1, off0)),
                List.of(spring, autumn)
        );
        final TimeZoneRulesNanos rules2051 = new TimeZoneRulesNanos(cutoff2051);
        final long feb2051 = Nanos.toNanos(2051, false, 2, 1, 0, 0);
        Assert.assertTrue(rules2051.getLocalTransitionFreeRange(feb2051, out));
        Assert.assertEquals(Nanos.toNanos(2051, false, 1, 10, 1, 0) + 1L, out[0]);
        Assert.assertEquals(Nanos.toNanos(2051, false, 3, 26, 1, 0), out[1]);
        Assert.assertEquals(0L, out[2]);
    }

    @Test
    public void testMaxYearBoundariesMatchJavaTime() {
        final Set<String> allZones = ZoneId.getAvailableZoneIds();
        final List<String> zoneList = new ArrayList<>(allZones);
        Collections.sort(zoneList);

        final long maxNanosSec = Long.MAX_VALUE / Nanos.SECOND_NANOS;
        final long[] sampleTimestamps = {
                Nanos.toNanos(2261, false, 10, 28, 0, 0),
                Nanos.toNanos(2261, false, 11, 1, 0, 0),
                Nanos.toNanos(2261, false, 12, 31, 23, 59),
                Nanos.toNanos(2262, false, 1, 1, 0, 0),
                Nanos.toNanos(2262, false, 3, 9, 0, 0),
                Nanos.toNanos(2262, false, 3, 30, 0, 30),
                Nanos.toNanos(2262, false, 3, 30, 1, 30),
                Nanos.toNanos(2262, false, 4, 6, 2, 30),
                Nanos.toNanos(2262, false, 4, 11, 0, 0),
                Long.MAX_VALUE
        };

        for (int i = 0, n = zoneList.size(); i < n; i++) {
            final String tz = zoneList.get(i);
            final ZoneRules zr = ZoneId.of(tz).getRules();
            final TimeZoneRulesNanos rules = new TimeZoneRulesNanos(zr);

            for (long ts : sampleTimestamps) {
                final Instant inst = Instant.ofEpochSecond(
                        Math.floorDiv(ts, Nanos.SECOND_NANOS),
                        Math.floorMod(ts, Nanos.SECOND_NANOS)
                );
                final long expectedOffset = zr.getOffset(inst).getTotalSeconds() * Nanos.SECOND_NANOS;
                Assert.assertEquals(tz + " getOffset at " + inst, expectedOffset, rules.getOffset(ts));

                final ZoneOffsetTransition nextTr = zr.nextTransition(inst);
                final long expectedNextDst = (nextTr == null || nextTr.toEpochSecond() > maxNanosSec)
                        ? Long.MAX_VALUE
                        : nextTr.toEpochSecond() * Nanos.SECOND_NANOS;
                Assert.assertEquals(tz + " getNextDST at " + inst, expectedNextDst, rules.getNextDST(ts));

                final LocalDateTime ldt = LocalDateTime.ofInstant(inst, ZoneOffset.UTC);
                final ZoneOffsetTransition localTr = zr.getTransition(ldt);
                final long expectedLocalOffset = (localTr != null
                        ? localTr.getOffsetBefore().getTotalSeconds()
                        : zr.getOffset(ldt).getTotalSeconds()) * Nanos.SECOND_NANOS;
                Assert.assertEquals(tz + " getLocalOffset at " + ldt, expectedLocalOffset, rules.getLocalOffset(ts));

                final long expectedGap = (localTr != null && localTr.isGap())
                        ? Duration.between(localTr.getDateTimeBefore(), ldt).toNanos()
                        : 0L;
                Assert.assertEquals(tz + " getDstGapOffset at " + ldt, expectedGap, rules.getDstGapOffset(ts));
            }

            // Year past maxYear must not overflow or pollute L2 cache.
            Assert.assertEquals(tz + " getNextDST year > maxYear", Long.MAX_VALUE, rules.getNextDST(Long.MAX_VALUE, 2263));
        }
    }

    @Test
    public void testMaxYearBoundaryConcurrentAccess() throws Exception {
        final ZoneRules londonRules = ZoneId.of("Europe/London").getRules();
        final ZoneRules cairoRules = ZoneId.of("Africa/Cairo").getRules();
        final long t2262 = Nanos.toNanos(2262, false, 4, 6, 12, 0);
        final long t2261 = Nanos.toNanos(2261, false, 12, 1, 12, 0);
        final int threadCount = 4;

        for (int round = 0; round < 10; round++) {
            final TimeZoneRulesNanos london = new TimeZoneRulesNanos(londonRules);
            final TimeZoneRulesNanos cairo = new TimeZoneRulesNanos(cairoRules);
            final CyclicBarrier barrier = new CyclicBarrier(threadCount);
            final AtomicInteger mismatches = new AtomicInteger();
            final AtomicInteger failures = new AtomicInteger();
            final Thread[] threads = new Thread[threadCount];

            for (int i = 0; i < threadCount; i++) {
                threads[i] = new Thread(() -> {
                    try {
                        barrier.await();
                        for (int j = 0; j < 2_000; j++) {
                            final long[] range = new long[3];
                            if (london.getOffset(t2262) != Nanos.HOUR_NANOS
                                    || london.getLocalOffset(t2262) != Nanos.HOUR_NANOS
                                    || london.getNextDST(t2262) != Long.MAX_VALUE
                                    || !london.getLocalTransitionFreeRange(t2262, range)
                                    || range[2] != Nanos.HOUR_NANOS
                                    || cairo.getOffset(t2261) != 2 * Nanos.HOUR_NANOS
                                    || cairo.getNextDST(t2261) != Long.MAX_VALUE
                                    || !cairo.getLocalTransitionFreeRange(t2261, range)
                                    || range[2] != 2 * Nanos.HOUR_NANOS
                                    || cairo.getOffset(t2262) != 2 * Nanos.HOUR_NANOS
                                    || cairo.getNextDST(t2262) != Long.MAX_VALUE
                                    || !cairo.getLocalTransitionFreeRange(t2262, range)
                                    || range[2] != 2 * Nanos.HOUR_NANOS) {
                                mismatches.incrementAndGet();
                            }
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
    public void testMaxYearSyntheticBoundaryRules() {
        final ZoneOffset off0 = ZoneOffset.UTC;
        final ZoneOffset off1 = ZoneOffset.ofHours(1);
        final ZoneOffset off2 = ZoneOffset.ofHours(2);
        final ZoneOffset off3 = ZoneOffset.ofHours(3);
        final ZoneOffset offM2 = ZoneOffset.ofHours(-2);
        final ZoneOffset offM1 = ZoneOffset.ofHours(-1);
        final ZoneOffset off12 = ZoneOffset.ofHours(12);
        final ZoneOffset off13 = ZoneOffset.ofHours(13);

        // (a) UTC transition fits (2262-04-11T22:30Z), while localBefore (2262-04-12T00:30) overflows Long.MAX_VALUE.
        final ZoneRules utcFitsLocalOverflows = ZoneRules.of(
                off2,
                off2,
                List.of(),
                List.of(
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 4, 12, 0, 30), off2, off3),
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 10, 12, 1, 30), off3, off2)
                ),
                List.of(
                        ZoneOffsetTransitionRule.of(Month.APRIL, 11, null, LocalTime.of(22, 30), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, off2, off2, off3),
                        ZoneOffsetTransitionRule.of(Month.OCTOBER, 11, null, LocalTime.of(22, 30), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, off2, off3, off2)
                )
        );
        final TimeZoneRulesNanos rulesA = new TimeZoneRulesNanos(utcFitsLocalOverflows);
        final long t2200 = Nanos.toNanos(2262, false, 4, 11, 22, 0);
        final long t2230 = Nanos.toNanos(2262, false, 4, 11, 22, 30);
        final long t2330 = Nanos.toNanos(2262, false, 4, 11, 23, 30);
        Assert.assertEquals(2 * Nanos.HOUR_NANOS, rulesA.getOffset(t2200));
        Assert.assertEquals(3 * Nanos.HOUR_NANOS, rulesA.getOffset(t2230));
        Assert.assertEquals(3 * Nanos.HOUR_NANOS, rulesA.getOffset(t2330));
        Assert.assertEquals(t2230, rulesA.getNextDST(t2200));
        Assert.assertEquals(Long.MAX_VALUE, rulesA.getNextDST(t2230));
        Assert.assertEquals(2 * Nanos.HOUR_NANOS, rulesA.getLocalOffset(t2330));
        Assert.assertEquals(0L, rulesA.getDstGapOffset(t2330));

        // (b) Spring-forward gap straddles Long.MAX_VALUE: 2262-04-11T23:00Z, 0 -> +1h.
        final ZoneRules springStraddles = ZoneRules.of(
                off0,
                off0,
                List.of(),
                List.of(
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 4, 11, 23, 0), off0, off1),
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 10, 12, 0, 0), off1, off0)
                ),
                List.of(
                        ZoneOffsetTransitionRule.of(Month.APRIL, 11, null, LocalTime.of(23, 0), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, off0, off0, off1),
                        ZoneOffsetTransitionRule.of(Month.OCTOBER, 11, null, LocalTime.of(23, 0), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, off0, off1, off0)
                )
        );
        final TimeZoneRulesNanos rulesB = new TimeZoneRulesNanos(springStraddles);
        Assert.assertEquals(0L, rulesB.getLocalOffset(t2230));
        Assert.assertEquals(0L, rulesB.getLocalOffset(t2330));
        Assert.assertEquals(0L, rulesB.getDstGapOffset(t2230));
        Assert.assertEquals(30 * Nanos.MINUTE_NANOS, rulesB.getDstGapOffset(t2330));

        // (c) Fall-back straddles Long.MAX_VALUE: 2262-04-11T23:00Z, +1h -> 0.
        final ZoneRules fallStraddles = ZoneRules.of(
                off0,
                off0,
                List.of(),
                List.of(
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 4, 12, 0, 0), off1, off0),
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 10, 11, 23, 0), off0, off1)
                ),
                List.of(
                        ZoneOffsetTransitionRule.of(Month.APRIL, 11, null, LocalTime.of(23, 0), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, off0, off1, off0),
                        ZoneOffsetTransitionRule.of(Month.OCTOBER, 11, null, LocalTime.of(23, 0), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, off0, off0, off1)
                )
        );
        final TimeZoneRulesNanos rulesC = new TimeZoneRulesNanos(fallStraddles);
        Assert.assertEquals(Nanos.HOUR_NANOS, rulesC.getOffset(t2230));
        Assert.assertEquals(0L, rulesC.getOffset(t2330));
        Assert.assertEquals(Nanos.HOUR_NANOS, rulesC.getLocalOffset(t2330));
        Assert.assertEquals(0L, rulesC.getDstGapOffset(t2330));

        // getLocalTransitionFreeRange() on synthetic maxYear boundary rules:
        // (a) utcFitsLocalOverflows: transition at 2262-04-11T22:30Z (+2h -> +3h), localBefore overflows Long.MAX_VALUE.
        final long[] out = new long[3];
        Assert.assertTrue(rulesA.getLocalTransitionFreeRange(t2200, out));
        Assert.assertEquals(Long.MAX_VALUE, out[1]);
        Assert.assertEquals(2 * Nanos.HOUR_NANOS, out[2]);
        // (b) springStraddles: 2262-04-11T23:00Z (0 -> +1h), trLo = 23:00 fits, trHi overflows Long.MAX_VALUE.
        Assert.assertTrue(rulesB.getLocalTransitionFreeRange(t2230, out));
        Assert.assertEquals(Nanos.toNanos(2262, false, 4, 11, 23, 0), out[1]);
        Assert.assertEquals(0L, out[2]);
        Assert.assertFalse(rulesB.getLocalTransitionFreeRange(t2330, out));
        // (c) fallStraddles: 2262-04-11T23:00Z (+1h -> 0), trLo = 23:00 fits, trHi overflows Long.MAX_VALUE.
        Assert.assertTrue(rulesC.getLocalTransitionFreeRange(t2230, out));
        Assert.assertEquals(Nanos.toNanos(2262, false, 4, 11, 23, 0), out[1]);
        Assert.assertEquals(Nanos.HOUR_NANOS, out[2]);
        Assert.assertFalse(rulesC.getLocalTransitionFreeRange(t2330, out));

        // (d) First rule in maxYear is 10 minutes past Long.MAX_VALUE (2262-04-11T23:57Z): count == 0.
        final ZoneRules pastMaxValue = ZoneRules.of(
                offM2,
                offM2,
                List.of(),
                List.of(
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 4, 11, 21, 57), offM2, offM1),
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 10, 11, 22, 57), offM1, offM2)
                ),
                List.of(
                        ZoneOffsetTransitionRule.of(Month.APRIL, 11, null, LocalTime.of(23, 57), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, offM2, offM2, offM1),
                        ZoneOffsetTransitionRule.of(Month.OCTOBER, 11, null, LocalTime.of(23, 57), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, offM2, offM1, offM2)
                )
        );
        final TimeZoneRulesNanos rulesD = new TimeZoneRulesNanos(pastMaxValue);
        Assert.assertEquals(-2 * Nanos.HOUR_NANOS, rulesD.getOffset(Long.MAX_VALUE));
        Assert.assertEquals(-2 * Nanos.HOUR_NANOS, rulesD.getLocalOffset(Long.MAX_VALUE));
        // rulesD has empty transitions in maxYear (idx == 0 && idx == n): maxSafe = Long.MAX_VALUE - 2h.
        final long tJan2262 = Nanos.toNanos(2262, false, 1, 15, 0, 0);
        Assert.assertTrue(rulesD.getLocalTransitionFreeRange(tJan2262, out));
        Assert.assertEquals(Long.MAX_VALUE - 2 * Nanos.HOUR_NANOS, out[1]);
        Assert.assertEquals(-2 * Nanos.HOUR_NANOS, out[2]);
        Assert.assertFalse(rulesD.getLocalTransitionFreeRange(Long.MAX_VALUE - 2 * Nanos.HOUR_NANOS, out));

        // (e) Europe/London and America/New_York nanosecond fall-back/gap boundaries and concurrent access.
        final TimeZoneRulesNanos london = new TimeZoneRulesNanos(ZoneId.of("Europe/London").getRules());
        final long lonFallStart = Nanos.toNanos(2024, true, 10, 27, 1, 0);
        final long lonFallEnd = Nanos.toNanos(2024, true, 10, 27, 2, 0);
        Assert.assertTrue(london.getLocalTransitionFreeRange(lonFallStart - 1, out));
        Assert.assertEquals(lonFallStart, out[1]);
        Assert.assertEquals(Nanos.HOUR_NANOS, out[2]);
        Assert.assertFalse(london.getLocalTransitionFreeRange(lonFallStart, out));
        Assert.assertFalse(london.getLocalTransitionFreeRange(lonFallEnd - 1, out));
        Assert.assertTrue(london.getLocalTransitionFreeRange(lonFallEnd, out));
        Assert.assertEquals(lonFallEnd, out[0]);
        Assert.assertEquals(0L, out[2]);
        Assert.assertEquals(Long.MAX_VALUE, rulesD.getNextDST(Nanos.toNanos(2262, false, 4, 11, 0, 0)));

        // (e) Both rules fit inside maxYear (Jan 15 and Feb 15, 2262): count == ruleCount.
        final ZoneRules bothFit = ZoneRules.of(
                off0,
                off0,
                List.of(),
                List.of(
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 1, 15, 1, 0), off0, off1),
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 2, 15, 2, 0), off1, off0)
                ),
                List.of(
                        ZoneOffsetTransitionRule.of(Month.JANUARY, 15, null, LocalTime.of(1, 0), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, off0, off0, off1),
                        ZoneOffsetTransitionRule.of(Month.FEBRUARY, 15, null, LocalTime.of(1, 0), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, off0, off1, off0)
                )
        );
        final TimeZoneRulesNanos rulesE = new TimeZoneRulesNanos(bothFit);
        final long jan20 = Nanos.toNanos(2262, false, 1, 20, 0, 0);
        final long feb15 = Nanos.toNanos(2262, false, 2, 15, 1, 0);
        final long mar01 = Nanos.toNanos(2262, false, 3, 1, 0, 0);
        Assert.assertEquals(Nanos.HOUR_NANOS, rulesE.getOffset(jan20));
        Assert.assertEquals(feb15, rulesE.getNextDST(jan20));
        Assert.assertEquals(0L, rulesE.getOffset(mar01));
        Assert.assertEquals(Long.MAX_VALUE, rulesE.getNextDST(mar01));

        // (f) Jan 1 02:00 WALL at UTC+12 puts year+1 rule 0 on Dec 31 14:00Z of the prior year;
        // getNextDST(Dec 31 15:00Z) must skip that earlier transition and return the next one.
        final ZoneRules crossYearBoundary = ZoneRules.of(
                off12,
                off12,
                List.of(),
                List.of(
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 1, 1, 2, 0), off12, off13),
                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 7, 1, 2, 0), off13, off12)
                ),
                List.of(
                        ZoneOffsetTransitionRule.of(Month.JANUARY, 1, null, LocalTime.of(2, 0), false, ZoneOffsetTransitionRule.TimeDefinition.WALL, off12, off12, off13),
                        ZoneOffsetTransitionRule.of(Month.JULY, 1, null, LocalTime.of(2, 0), false, ZoneOffsetTransitionRule.TimeDefinition.WALL, off12, off13, off12)
                )
        );
        final TimeZoneRulesNanos rulesF = new TimeZoneRulesNanos(crossYearBoundary);
        final long dec31_15z = Nanos.toNanos(2025, false, 12, 31, 15, 0);
        final long jul1_2026_utc = Nanos.toNanos(2026, false, 6, 30, 13, 0);
        Assert.assertEquals(jul1_2026_utc, rulesF.getNextDST(dec31_15z));
        Assert.assertEquals(Long.MAX_VALUE, rulesF.getNextDST(Nanos.toNanos(2261, false, 12, 31, 15, 0)));

        // Tail offset bounds across fixed-offset, historic-only, recurring DST (excluding 19th-century LMT),
        // and synthetic rules with historic transitions within 48h of Long.MAX_VALUE.
        final FixedTimeZoneRule fixedNeg = new FixedTimeZoneRule(-5 * Nanos.HOUR_NANOS);
        Assert.assertEquals(-5 * Nanos.HOUR_NANOS, fixedNeg.getMinTailOffset());
        Assert.assertEquals(-5 * Nanos.HOUR_NANOS, fixedNeg.getMaxTailOffset());

        final TimeZoneRulesNanos utcRules = new TimeZoneRulesNanos(ZoneId.of("Etc/UTC").getRules());
        Assert.assertEquals(0L, utcRules.getMinTailOffset());
        Assert.assertEquals(0L, utcRules.getMaxTailOffset());

        Assert.assertEquals(0L, london.getMinTailOffset());
        Assert.assertEquals(Nanos.HOUR_NANOS, london.getMaxTailOffset());

        final TimeZoneRulesNanos newYork = new TimeZoneRulesNanos(ZoneId.of("America/New_York").getRules());
        Assert.assertEquals(-5 * Nanos.HOUR_NANOS, newYork.getMinTailOffset());
        Assert.assertEquals(-4 * Nanos.HOUR_NANOS, newYork.getMaxTailOffset());

        final TimeZoneRulesNanos kiritimati = new TimeZoneRulesNanos(ZoneId.of("Pacific/Kiritimati").getRules());
        Assert.assertEquals(14 * Nanos.HOUR_NANOS, kiritimati.getMinTailOffset());
        Assert.assertEquals(14 * Nanos.HOUR_NANOS, kiritimati.getMaxTailOffset());

        // Synthetic historic transition within 48h of Long.MAX_VALUE (2262-04-11T23:47:16.854775807Z):
        // falls back to scanning wallOffsets[] so pre-cutoff offsets are included.
        final ZoneRules historicNearUtcMax = ZoneRules.of(
                offM2,
                offM2,
                List.of(),
                List.of(
                        ZoneOffsetTransition.of(LocalDateTime.of(2262, 4, 10, 12, 0), offM2, off1)
                ),
                List.of()
        );
        final TimeZoneRulesNanos nearUtcMaxRules = new TimeZoneRulesNanos(historicNearUtcMax);
        Assert.assertEquals(-2 * Nanos.HOUR_NANOS, nearUtcMaxRules.getMinTailOffset());
        Assert.assertEquals(Nanos.HOUR_NANOS, nearUtcMaxRules.getMaxTailOffset());

        // Synthetic historic transition whose UTC cutoff is > 48h before Long.MAX_VALUE, but whose
        // positive offset (+12h) pushes localCutoffTransition within 48h of Long.MAX_VALUE.
        final ZoneRules historicNearLocalMax = ZoneRules.of(
                off12,
                off12,
                List.of(),
                List.of(
                        ZoneOffsetTransition.of(LocalDateTime.of(2262, 4, 10, 6, 0), off12, off13)
                ),
                List.of()
        );
        final TimeZoneRulesNanos nearLocalMaxRules = new TimeZoneRulesNanos(historicNearLocalMax);
        Assert.assertEquals(12 * Nanos.HOUR_NANOS, nearLocalMaxRules.getMinTailOffset());
        Assert.assertEquals(13 * Nanos.HOUR_NANOS, nearLocalMaxRules.getMaxTailOffset());
    }

    @Test
    public void testMinRepeatGapMatchesJavaTime() {
        final int zoneCount = RepeatedTimesOfDayOracle.assertMinRepeatGapMatchesJavaTime(TimeZoneRulesNanos::new, Nanos.SECOND_NANOS);
        // most zones set their clocks back more than once, if only for summer time in the wars
        Assert.assertTrue(String.valueOf(zoneCount), zoneCount > 300);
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
    public void testRepeatedTimesOfDayMatchJavaTime() {
        final int zoneCount = RepeatedTimesOfDayOracle.assertMatchesJavaTime(TimeZoneRulesNanos::new, Nanos.SECOND_NANOS);
        // most zones moved their clocks back at some point, from local mean time if not later
        Assert.assertTrue(String.valueOf(zoneCount), zoneCount > 400);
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
}
