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

package io.questdb.griffin.engine.orderby;

import io.questdb.std.IntList;

/**
 * Helpers for an entry of a sort column filter. A plain entry is the column index plus one,
 * negative for DESC. A written NULLS FIRST adds bit 29 to the magnitude and a written NULLS LAST
 * adds bit 30, before the negation.
 */
public final class SortColumn {
    private static final int NULLS_FIRST_BIT = 1 << 29;
    private static final int NULLS_LAST_BIT = 1 << 30;
    private static final int PLACEMENT_MASK = NULLS_FIRST_BIT | NULLS_LAST_BIT;

    private SortColumn() {
    }

    public static int columnIndex(int encoded) {
        return (Math.abs(encoded) & ~PLACEMENT_MASK) - 1;
    }

    public static int encode(int columnIndex, boolean isDesc) {
        final int magnitude = columnIndex + 1;
        return isDesc ? -magnitude : magnitude;
    }

    public static int encode(int columnIndex, boolean isDesc, boolean isNullsFirst) {
        final int magnitude = (columnIndex + 1) | (isNullsFirst ? NULLS_FIRST_BIT : NULLS_LAST_BIT);
        return isDesc ? -magnitude : magnitude;
    }

    public static boolean hasNullOrder(int encoded) {
        return (Math.abs(encoded) & PLACEMENT_MASK) != 0;
    }

    public static boolean hasNullOrder(IntList sortColumnFilter) {
        for (int i = 0, n = sortColumnFilter.size(); i < n; i++) {
            if (hasNullOrder(sortColumnFilter.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    public static boolean isDesc(int encoded) {
        return encoded < 0;
    }

    public static boolean isNullsFirst(int encoded) {
        return (Math.abs(encoded) & NULLS_FIRST_BIT) != 0;
    }
}
