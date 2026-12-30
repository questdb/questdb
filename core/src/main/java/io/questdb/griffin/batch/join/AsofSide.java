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

package io.questdb.griffin.batch.join;

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The left side of an ASOF or LT join as the kernels read it, see {@link NativeTimeJoins}, and how far a match may lie from
 * its row.
 */
public record AsofSide(RecordMetadata metadata, int checkColumn, boolean isLt, long tolerance, Reach before,
                       @Nullable PairLayout pairs) {

    /**
     * {@code metadata}: the rows of the side with what the join reads of them. {@code checkColumn}: see
     * {@link TimeRight#checkColumn()}. {@code tolerance}: in the units of the more precise timestamp, or
     * {@link Numbers#LONG_NULL} for any distance. {@code before}: how far before the time of a row its match is looked for.
     * {@code pairs}: the filter over both sides that a match has to pass, for a join with a table, or null.
     */
    public AsofSide {
    }

    /**
     * The description, for the constructor of a driver.
     */
    Description describe() {
        return new Description(this);
    }

    static final class Description implements QuietCloseable {
        final long address;
        private final long size;

        private Description(AsofSide side) {
            final PairColumns pairs = side.pairs != null ? side.pairs.getColumns() : null;
            final int masterCount = pairs != null ? pairs.getMasterColumns().size() : -1;
            final int slaveCount = pairs != null ? pairs.getSlaveColumns().size() : 0;
            final long masterOffset = NativeTimeJoins.ASOF_SIZE;
            final long slaveOffset = masterOffset + (long) Math.max(masterCount, 0) * Integer.BYTES;
            size = slaveOffset + NativeColumns.columnsSize(slaveCount);
            address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
            NativeColumns.putValueColumn(address + NativeTimeJoins.ASOF_TIME_OFFSET, side.metadata, side.metadata.getTimestampIndex());
            Unsafe.putInt(address + NativeTimeJoins.ASOF_IS_BEFORE_OFFSET, side.isLt ? 1 : 0);
            Unsafe.putInt(address + NativeTimeJoins.ASOF_CHECK_OFFSET, side.checkColumn);
            Unsafe.putLong(address + NativeTimeJoins.ASOF_TOLERANCE_OFFSET, side.tolerance);
            side.before.put(address + NativeTimeJoins.ASOF_BEFORE_OFFSET);
            Unsafe.putLong(address + NativeTimeJoins.ASOF_PAIR_LEFT_OFFSET, address + masterOffset);
            Unsafe.putLong(address + NativeTimeJoins.ASOF_PAIR_LEFT_COUNT_OFFSET, masterCount);
            Unsafe.putLong(address + NativeTimeJoins.ASOF_PAIR_RIGHT_OFFSET, address + slaveOffset);
            Unsafe.putLong(address + NativeTimeJoins.ASOF_PAIR_RIGHT_COUNT_OFFSET, slaveCount);
            for (int i = 0; i < masterCount; i++) {
                Unsafe.putInt(address + masterOffset + (long) i * Integer.BYTES, pairs.getMasterColumns().getQuick(i));
            }
            for (int i = 0; i < slaveCount; i++) {
                NativeColumns.putColumn(
                        address + slaveOffset + (long) i * NativeColumns.COLUMN_SIZE,
                        pairs.getSlaveColumns().getQuick(i),
                        pairs.getMetadata().getColumnType(masterCount + i)
                );
            }
        }

        @Override
        public void close() {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }
}
