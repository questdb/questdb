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

package io.questdb.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.StringTypeDriver;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;

final class BatchVariableColumnCopy {

    static void append(ColumnView source, int lo, int hi, int type, MemoryCARW aux, MemoryCARW data, @Nullable Utf8SplitString varchar) {
        if (hi <= lo) {
            return;
        }
        if (source.getLayout() == ColumnView.LAYOUT_UNREAD) {
            throw ColumnView.unreadColumnError();
        }
        if (source.isAuxOnlyVarchar()) {
            final long sourceAux = source.getAuxAddress();
            if (source.getLayout() == ColumnView.LAYOUT_VARCHAR_SLICE) {
                for (int row = lo; row < hi; ) {
                    final long first = source.physicalRow(row);
                    final int count = source.physicalRunLength(row, hi, first);
                    final long bytes = (long) count << 4;
                    final long target = aux.appendAddressFor(bytes);
                    for (int i = 0; i < count; i++) {
                        final long off = (long) i << 4;
                        long header = Unsafe.getLong(sourceAux + ((first + i) << 4));
                        if ((header & 4L) == 0) {
                            // Convert VARCHAR_SLICE aux-only header to LAYOUT_VARCHAR aux-only format:
                            // empty string -> inlined empty (0x3); non-empty -> out-of-line (clear bit 0).
                            header = (header >>> 4) == 0 ? 3L : (header & ~1L);
                        }
                        Unsafe.putLong(target + off, header);
                        Unsafe.putLong(target + off + 8, 0L);
                    }
                    row += count;
                }
                return;
            }
            for (int row = lo; row < hi; ) {
                final long first = source.physicalRow(row);
                final int count = source.physicalRunLength(row, hi, first);
                final long bytes = (long) count << 4;
                final long target = aux.appendAddressFor(bytes);
                Vect.memcpy(target, sourceAux + (first << 4), bytes);
                row += count;
            }
            return;
        }
        if (source.getLayout() == ColumnView.LAYOUT_VARCHAR_SLICE || source.getLayout() == ColumnView.LAYOUT_DICT) {
            assert varchar != null;
            for (int row = lo; row < hi; row++) {
                VarcharTypeDriver.appendValue(aux, data, source.varchar(row, varchar));
            }
            return;
        }
        final ColumnTypeDriver driver = type == ColumnType.ARRAY_STRING ? StringTypeDriver.INSTANCE : ColumnType.getDriver(type);
        if (driver.getAuxVectorSize(0) != 0 && aux.getAppendOffset() == 0) {
            aux.putLong(0);
        }
        if (source.getLayout() == ColumnView.LAYOUT_ABSENT) {
            final int count = hi - lo;
            final long minSize = driver.getDataVectorMinEntrySize();
            final long offset = data.getAppendOffset();
            if (minSize > 0) {
                driver.setDataVectorEntriesToNull(data.appendAddressFor(count * minSize), count);
            }
            driver.setPartAuxVectorNull(aux.appendAddressFor(driver.auxRowsToBytes(count)), offset + minSize, count);
        } else {
            for (int row = lo; row < hi; ) {
                final long first = source.physicalRow(row);
                final int count = source.physicalRunLength(row, hi, first);
                copyRun(source, driver, first, count, aux, data);
                row += count;
            }
        }
    }

    private static void copyRun(ColumnView source, ColumnTypeDriver driver, long first, int count, MemoryCARW aux, MemoryCARW data) {
        final long sourceAux = source.getAuxAddress();
        final long last = first + count - 1;
        final long start = driver.getDataVectorOffset(sourceAux, first);
        final long size = driver.getDataVectorSizeAt(sourceAux, last) - start;
        final long shift = start - data.getAppendOffset();
        if (size > 0) {
            assert source.getDataAddress() != 0 : "cannot copy variable column data from null address";
            data.putBlockOfBytes(source.getDataAddress() + start, size);
        }
        final long target = aux.appendAddressFor(driver.auxRowsToBytes(count)) - driver.getAuxVectorSize(0);
        driver.shiftCopyAuxVector(shift, sourceAux, first, last, target, driver.getAuxVectorSize(count));
    }
}
