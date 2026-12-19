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

import io.questdb.cairo.TableUtils;
import io.questdb.std.BinarySequence;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * A text kernel that holds UTF-16 text: it derives the UTF-8 text by encoding, into a buffer of its own for each of
 * the A and B reads. A kernel that computes its text writes it into {@link #sink}. The buffers exist from the start,
 * so that no row allocates one.
 */
public abstract class Utf16Result implements TextKernel {
    private final Utf8StringSink encodedA = new Utf8StringSink();
    private final Utf8StringSink encodedB = new Utf8StringSink();
    private final StringSink sinkA = new StringSink();
    private final StringSink sinkB = new StringSink();

    @Override
    public @Nullable BinarySequence binary(int row) {
        throw new UnsupportedOperationException("text is not BINARY");
    }

    @Override
    public long byteLength(int row) {
        final Utf8Sequence value = varchar(row, false);
        return value == null ? TableUtils.NULL_LEN : value.size();
    }

    @Override
    public int length(int row) {
        return TableUtils.lengthOf(string(row, false));
    }

    @Override
    public abstract @Nullable CharSequence string(int row, boolean secondary);

    @Override
    public @Nullable Utf8Sequence varchar(int row, boolean secondary) {
        final CharSequence value = string(row, secondary);
        if (value == null) {
            return null;
        }
        final Utf8StringSink sink = secondary ? encodedB : encodedA;
        sink.clear();
        sink.put(value);
        return sink;
    }

    /** The buffer of a computed value of an A read, or with {@code secondary} of a B read. */
    protected final StringSink sink(boolean secondary) {
        return secondary ? sinkB : sinkA;
    }
}
