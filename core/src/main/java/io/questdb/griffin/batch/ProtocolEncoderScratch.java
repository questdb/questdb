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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.expr.NativeDictionary;
import io.questdb.griffin.batch.kernel.NativeEncode;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * Shared off-heap scratch buffers and symbol dictionary caches used by both
 * {@link BatchProtocolEncoder} and {@link DriverProtocolEncoder}.
 */
final class ProtocolEncoderScratch implements QuietCloseable {
    private final ObjList<NativeDictionary> dictionaries = new ObjList<>();
    private long descriptorsAddress;
    private int descriptorsCapacity;
    private long resultAddress;
    private long specsAddress;
    private int specsCapacity;

    @Override
    public void close() {
        Throwable failure = NativeDictionary.releaseAll(dictionaries, null);
        failure = Misc.freeObjListBestEffort(failure, dictionaries);
        dictionaries.clear();
        try {
            if (descriptorsAddress != 0) {
                descriptorsAddress = Unsafe.free(
                        descriptorsAddress,
                        (long) descriptorsCapacity * NativeExpressions.COLUMN_DESC_SIZE,
                        MemoryTag.NATIVE_DEFAULT
                );
                descriptorsCapacity = 0;
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        } finally {
            try {
                if (specsAddress != 0) {
                    specsAddress = Unsafe.free(
                            specsAddress,
                            (long) specsCapacity * NativeEncode.COL_SPEC_SIZE,
                            MemoryTag.NATIVE_DEFAULT
                    );
                    specsCapacity = 0;
                }
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            } finally {
                try {
                    if (resultAddress != 0) {
                        resultAddress = Unsafe.free(resultAddress, NativeEncode.RESULT_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                    }
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    boolean describeColumn(
            BatchView batch,
            RecordMetadata metadata,
            int rowCount,
            int colIndex,
            @Nullable MemoryTracker tracker
    ) {
        final ColumnView column = batch.getColumn(colIndex);
        final int type = metadata.getColumnType(colIndex);
        final long desc = descriptorsAddress + (long) colIndex * NativeExpressions.COLUMN_DESC_SIZE;
        column.describe(desc, type);
        if (ColumnType.isSymbol(type) && column.getLayout() != ColumnView.LAYOUT_ABSENT) {
            if (column.getSymbolTable() == null) {
                return false;
            }
            final NativeDictionary dict = getOrCreateDictionary(colIndex);
            final long symbolsAddr = dict.describe(column, rowCount, tracker);
            if (symbolsAddr == 0) {
                return false;
            }
            Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET, symbolsAddr);
        }
        return true;
    }

    void ensureBuffers(int descriptorCount, int specCount) {
        ensureDescriptors(descriptorCount);
        ensureResultBuffer();
        ensureSpecs(specCount);
    }

    long getDescriptorsAddress() {
        return descriptorsAddress;
    }

    long getResultAddress() {
        return resultAddress;
    }

    long getSpecsAddress() {
        return specsAddress;
    }

    void putColSpec(int specIndex, int colIndex, int flags) {
        NativeEncode.putColSpec(specsAddress + (long) specIndex * NativeEncode.COL_SPEC_SIZE, colIndex, flags);
    }

    @Nullable Throwable releaseDictionaries(@Nullable Throwable failure) {
        return NativeDictionary.releaseAll(dictionaries, failure);
    }

    private void ensureDescriptors(int count) {
        final int needed = Math.max(1, count);
        if (descriptorsCapacity >= needed) {
            return;
        }
        final long newSize = (long) needed * NativeExpressions.COLUMN_DESC_SIZE;
        if (descriptorsAddress == 0) {
            descriptorsAddress = Unsafe.calloc(newSize, MemoryTag.NATIVE_DEFAULT);
        } else {
            final long oldSize = (long) descriptorsCapacity * NativeExpressions.COLUMN_DESC_SIZE;
            descriptorsAddress = Unsafe.realloc(
                    descriptorsAddress,
                    oldSize,
                    newSize,
                    MemoryTag.NATIVE_DEFAULT
            );
            Vect.memset(descriptorsAddress + oldSize, newSize - oldSize, 0);
        }
        descriptorsCapacity = needed;
    }

    private void ensureResultBuffer() {
        if (resultAddress == 0) {
            resultAddress = Unsafe.malloc(NativeEncode.RESULT_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private void ensureSpecs(int count) {
        final int needed = Math.max(1, count);
        if (specsCapacity >= needed) {
            return;
        }
        final long newSize = (long) needed * NativeEncode.COL_SPEC_SIZE;
        if (specsAddress == 0) {
            specsAddress = Unsafe.malloc(newSize, MemoryTag.NATIVE_DEFAULT);
        } else {
            specsAddress = Unsafe.realloc(
                    specsAddress,
                    (long) specsCapacity * NativeEncode.COL_SPEC_SIZE,
                    newSize,
                    MemoryTag.NATIVE_DEFAULT
            );
        }
        specsCapacity = needed;
    }

    private NativeDictionary getOrCreateDictionary(int columnIndex) {
        while (dictionaries.size() <= columnIndex) {
            dictionaries.add(null);
        }
        NativeDictionary dict = dictionaries.getQuick(columnIndex);
        if (dict == null) {
            dict = new NativeDictionary();
            dictionaries.setQuick(columnIndex, dict);
        }
        return dict;
    }
}
