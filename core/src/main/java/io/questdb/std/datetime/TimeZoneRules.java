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

public interface TimeZoneRules {

    static long addClamped(long a, long b) {
        final long r = a + b;
        if (((a ^ r) & (b ^ r)) < 0) {
            return b < 0 ? Long.MIN_VALUE + 1 : Long.MAX_VALUE;
        }
        return r == Long.MIN_VALUE ? Long.MIN_VALUE + 1 : r;
    }

    static long firstInstantAtOrAfter(TimeZoneRules rules, long localEpoch) {
        return subClamped(localEpoch, rules.getDstGapOffset(localEpoch) + rules.getLocalOffset(localEpoch));
    }

    static long subClamped(long a, long b) {
        final long r = a - b;
        if (((a ^ b) & (a ^ r)) < 0) {
            return b > 0 ? Long.MIN_VALUE + 1 : Long.MAX_VALUE;
        }
        return r == Long.MIN_VALUE ? Long.MIN_VALUE + 1 : r;
    }

    static long wallClockHighWater(TimeZoneRules rules, long utcEpoch) {
        final long offset = rules.getOffset(utcEpoch);
        final long local = utcEpoch + offset;
        if (((utcEpoch ^ local) & (offset ^ local)) < 0) {
            return offset < 0 ? Long.MIN_VALUE + 1 : Long.MAX_VALUE;
        }
        if (local == Long.MIN_VALUE) {
            return Long.MIN_VALUE + 1;
        }
        final long firstOffset = rules.getLocalOffset(local);
        if (firstOffset > offset) {
            final long nextDst = rules.getNextDST(subClamped(local, firstOffset));
            return nextDst == Long.MAX_VALUE ? Long.MAX_VALUE : addClamped(nextDst, firstOffset - 1);
        }
        return local;
    }

    /**
     * If the local epoch is a Daylight Saving Transition gap in forward time shift,
     * this method returns the offset of the timestamp to the beginning of the gap.
     */
    long getDstGapOffset(long localEpoch);

    /**
     * Returns the first instant at which the local wall clock reads the local time or later: the instant of the
     * local time, its first occurrence when a backward shift repeats it, and the shift itself when a forward
     * shift skips it.
     */
    default long getFirstInstantAtOrAfter(long localEpoch) {
        return firstInstantAtOrAfter(this, localEpoch);
    }

    long getLocalOffset(long localEpoch);

    long getLocalOffset(long localEpoch, int year);

    /**
     * Returns the greatest common divisor, in the rules' units, of the differences between the UTC offsets by which
     * {@link #getFirstInstantAtOrAfter} converts a local time with the time of day of {@code localTime} at or after the
     * instant: every wall-clock offset the zone takes from then on, and, for a forward shift that skips that time of
     * day, the local time less the shift instant. Zero when one offset converts every such local time.
     */
    long getLocalTimeOffsetGcd(long utcEpoch, long localTime);

    /**
     * Computes UTC epoch time for the next Daylight Saving Transition.
     *
     * @param utcEpoch arbitrary point in time, UTC epoch time
     * @return UTC epoch
     */
    long getNextDST(long utcEpoch);

    long getNextDST(long utcEpoch, int year);

    long getOffset(long utcEpoch);

    long getOffset(long utcEpoch, int year);

    /**
     * Returns the standard (non-DST) UTC offset for this timezone. This is
     * the base offset without any daylight saving adjustment, i.e. the
     * "winter time" offset for most timezones.
     */
    long getStandardOffset();

    /**
     * Returns the latest local wall-clock time shown at or before the instant. During the interval a backward
     * shift repeats, it is the reading just before the shift.
     */
    default long getWallClockHighWater(long utcEpoch) {
        return wallClockHighWater(this, utcEpoch);
    }

    boolean hasFixedOffset();
}
