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

package io.questdb.cutlass.http.ex;

import io.questdb.cutlass.http.HttpException;
import io.questdb.std.FiberLocal;
import io.questdb.std.Trimmable;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

public class NotEnoughLinesException extends HttpException {
    private static final FiberLocal<NotEnoughLinesException> tlException = new FiberLocal<>(NotEnoughLinesException::new);

    public static NotEnoughLinesException $(CharSequence message) {
        NotEnoughLinesException te = tlException.get();
        StringSink sink = te.message;
        sink.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        sink.put(message);
        return te;
    }

    @Override
    public NotEnoughLinesException put(@Nullable CharSequence cs) {
        super.put(cs);
        return this;
    }

    @Override
    public NotEnoughLinesException put(@Nullable Utf8Sequence us) {
        super.put(us);
        return this;
    }

    @Override
    public NotEnoughLinesException put(char c) {
        super.put(c);
        return this;
    }

    @Override
    public NotEnoughLinesException put(int value) {
        super.put(value);
        return this;
    }

    @Override
    public NotEnoughLinesException put(long value) {
        super.put(value);
        return this;
    }
}
