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

    /**
     * If the local epoch is a Daylight Saving Transition gap in forward time shift,
     * this method returns the offset of the timestamp to the beginning of the gap.
     */
    long getDstGapOffset(long localEpoch);

    long getLocalOffset(long localEpoch);

    long getLocalOffset(long localEpoch, int year);

    /**
     * Returns a span of local time no longer than the shortest one from the end of the local times
     * that a clock change of the zone repeats to the start of those that a later one repeats, or
     * {@code Long.MAX_VALUE} when the zone repeats local times at one clock change at most. A local
     * interval no longer than that cannot start strictly inside the local times that one clock change
     * repeats and end right before a local time strictly inside those of another, see
     * {@link #isRepeatedTimeOfDay(long)}.
     */
    long getMinRepeatGap();

    /**
     * Computes UTC epoch time for the next Daylight Saving Transition.
     *
     * @param utcEpoch arbitrary point in time, UTC epoch time
     * @return UTC epoch of the next representable transition strictly after {@code utcEpoch},
     * or {@code Long.MAX_VALUE} when no further representable transition exists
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

    boolean hasFixedOffset();

    /**
     * Returns whether {@link #isRepeatedTimeOfDay(long)} holds for some time of day, that is, whether
     * the clocks of the zone ever went back by more than one unit of these rules.
     */
    boolean hasRepeatedTimesOfDay();

    /**
     * Returns whether, on some date, the local time at {@code timeOfDay} lies strictly inside the
     * local times that a clock change of the zone repeats. Where the clocks go back from local time B
     * to local time A, the local times from A up to B occur twice. Between the two occurrences of a
     * local time strictly between A and B lie instants whose local time is earlier and instants
     * whose local time is later, so a local interval that starts at it, or ends right before it,
     * covers both occurrences but not every instant in between. The clock changes are the historic
     * ones and those of the rules that recur every year.
     *
     * @param timeOfDay the time since local midnight, in the resolution of these rules, from zero up
     *                  to one day, exclusive
     */
    boolean isRepeatedTimeOfDay(long timeOfDay);
}
