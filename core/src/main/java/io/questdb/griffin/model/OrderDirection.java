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

package io.questdb.griffin.model;

/**
 * Helpers for the direction integer of the query model. Bit 0 is DESC, as in
 * {@link IQueryModel#ORDER_DIRECTION_DESCENDING}. Bit 1 is a written NULLS FIRST and bit 2 is a
 * written NULLS LAST. The values are therefore 0 (ASC), 1 (DESC), 2 (ASC NULLS FIRST),
 * 3 (DESC NULLS FIRST), 4 (ASC NULLS LAST) and 5 (DESC NULLS LAST).
 */
public final class OrderDirection {
    public static final int NULLS_FIRST = 2;
    public static final int NULLS_LAST = 4;

    private OrderDirection() {
    }

    public static boolean hasNullOrder(int direction) {
        return (direction & (NULLS_FIRST | NULLS_LAST)) != 0;
    }

    public static boolean isDescending(int direction) {
        return (direction & 1) != 0;
    }

    public static boolean isNullsFirst(int direction) {
        return (direction & NULLS_FIRST) != 0;
    }

    /**
     * Returns the direction that yields the reverse row order: the DESC bit flips and, for a
     * written placement, FIRST and LAST swap, because reversing the rows moves the NULLs to the
     * opposite end. A reversed ASC NULLS FIRST is DESC NULLS LAST.
     */
    public static int reverse(int direction) {
        return hasNullOrder(direction) ? direction ^ 7 : direction ^ 1;
    }

    /**
     * Drops a written placement that equals the plain direction: ASC NULLS FIRST becomes 0 and
     * DESC NULLS LAST becomes 1. Every other value is returned unchanged, including the
     * placements that differ from the plain direction.
     * <p>
     * This is correct only for a column whose NULL sorts lowest, as in every timestamp and
     * symbol column. For a column whose NULL sorts elsewhere the placement is not redundant.
     */
    public static int toPlain(int direction) {
        if (direction == NULLS_FIRST) {
            return 0;
        }
        if (direction == (NULLS_LAST | 1)) {
            return 1;
        }
        return direction;
    }
}
