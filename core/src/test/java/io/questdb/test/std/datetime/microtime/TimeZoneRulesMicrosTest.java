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
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.microtime.TimeZoneRulesMicros;
import io.questdb.test.std.datetime.RepeatedTimesOfDayOracle;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.zone.ZoneOffsetTransition;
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
}
