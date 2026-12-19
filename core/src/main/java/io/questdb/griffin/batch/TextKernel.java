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
import io.questdb.std.BinarySequence;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

/**
 * The text value of each row of a kernel or an operand: a STRING, VARCHAR or SYMBOL value, which reads in either
 * encoding, or a BINARY value, which reads as bytes. A text kernel holds one encoding and derives the other through
 * {@link Utf16Result} or {@link Utf8Result}; a BINARY kernel extends {@link BinaryResult}. A SYMBOL kernel also
 * implements {@link BatchSymbolKeys}, whose keys its dictionary resolves.
 * <p>
 * {@code secondary} reads the value into the second of two buffers: a value read with it stays valid while a read
 * without it reads another row, as the A and B getters of a function do.
 */
public interface TextKernel extends BatchKernel {
    @Override
    default void append(int row, ColumnBuffer output) {
        switch (output.getType()) {
            case ColumnType.BINARY -> output.appendBinary(binary(row));
            case ColumnType.VARCHAR -> output.appendVarchar(varchar(row, false));
            default -> output.appendStr(string(row, false));
        }
    }

    /**
     * The text as the parsers of numbers, addresses and hexadecimal values read it, which accept ASCII alone: UTF-8
     * text reads as its bytes, undecoded.
     */
    default @Nullable CharSequence ascii(int row) {
        return string(row, false);
    }

    /** The bytes of a BINARY value, or null for NULL. */
    @Nullable BinarySequence binary(int row);

    /** The size of the value in UTF-8 bytes, of a BINARY value in bytes, or {@code TableUtils.NULL_LEN} for NULL. */
    long byteLength(int row);

    /** The length of the value in UTF-16 characters, or {@code TableUtils.NULL_LEN} for NULL. */
    int length(int row);

    /** A string consumed before another operand or row is read. */
    default @Nullable CharSequence borrowedString(int row) {
        return string(row, false);
    }

    @Nullable CharSequence string(int row, boolean secondary);

    @Nullable Utf8Sequence varchar(int row, boolean secondary);
}
