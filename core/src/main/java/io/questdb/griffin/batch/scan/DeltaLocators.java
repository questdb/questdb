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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.CairoException;
import io.questdb.std.Rows;

/**
 * Packs 64-bit Delta {@code SourceRowRef} values into the 44-bit local row ID of
 * {@link Rows#toRowID(int, long)} so retained-row consumers (TopK, Sort, Window, LatestOn)
 * group and sort locators per partition with PhysicalBase rows first and Run rows second.
 * <ul>
 *     <li>Bit 43 == 0: PhysicalBase row {@code [0 .. 2^43 - 1]}, matching standard
 *         {@link IoRowFetch} native/Parquet base addressing directly.</li>
 *     <li>Bit 43 == 1: Delta Run row {@code [bit43=1][bits28..42=15-bit runSlot][bits0..27=28-bit runRow]}.</li>
 * </ul>
 */
public final class DeltaLocators {
    public static final long RUN_LOCATOR_BIT = 1L << 43;
    private static final long MAX_BASE_ROW = RUN_LOCATOR_BIT - 1L;
    private static final long RUN_ROW_MASK = (1L << 28) - 1L;
    private static final long RUN_SLOT_MASK = 0x7FFFL;
    private static final int RUN_SLOT_SHIFT = 28;
    private static final long SOURCE_REF_RUN_ROW_MASK = 0xFFFF_FFFF_FFFFL;
    private static final int SOURCE_REF_RUN_SLOT_SHIFT = 48;

    private DeltaLocators() {
    }

    /**
     * Decodes a 44-bit local locator back to a 64-bit Delta {@code SourceRowRef}.
     */
    public static long decodeSourceRowRef(long localRowId) {
        if ((localRowId & RUN_LOCATOR_BIT) == 0) {
            return localRowId;
        }
        final long runSlot = (localRowId >>> RUN_SLOT_SHIFT) & RUN_SLOT_MASK;
        final long runRow = localRowId & RUN_ROW_MASK;
        return Long.MIN_VALUE | (runSlot << SOURCE_REF_RUN_SLOT_SHIFT) | runRow;
    }

    /**
     * Encodes a 64-bit Delta {@code SourceRowRef} into a 44-bit local row ID.
     */
    public static long encodeLocalRowId(long sourceRowRef) {
        if (sourceRowRef >= 0) {
            if (sourceRowRef > MAX_BASE_ROW) {
                throw CairoException.critical(0)
                        .put("delta base row exceeds locator range [row=").put(sourceRowRef).put(']');
            }
            return sourceRowRef;
        }
        final long runSlot = (sourceRowRef >>> SOURCE_REF_RUN_SLOT_SHIFT) & RUN_SLOT_MASK;
        final long runRow = sourceRowRef & SOURCE_REF_RUN_ROW_MASK;
        if (runRow > RUN_ROW_MASK) {
            throw CairoException.critical(0)
                    .put("delta run row exceeds locator range [slot=").put(runSlot)
                    .put(", row=").put(runRow).put(']');
        }
        return RUN_LOCATOR_BIT | (runSlot << RUN_SLOT_SHIFT) | runRow;
    }

    /**
     * Encodes a partition index (0-based) and 64-bit {@code SourceRowRef} into a full row ID.
     */
    public static long encodeRowId(int partitionIndex, long sourceRowRef) {
        return Rows.toRowID(partitionIndex + 1, encodeLocalRowId(sourceRowRef));
    }

    /**
     * Whether a 44-bit local row ID addresses a Delta Run row rather than a PhysicalBase row.
     */
    public static boolean isRunLocator(long localRowId) {
        return (localRowId & RUN_LOCATOR_BIT) != 0;
    }
}
