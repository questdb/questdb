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

package io.questdb.griffin.batch.kernel;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TickCalendarService;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.bytes.DirectByteSink;

/**
 * Hands the trading sessions that a {@link TickCalendarService} knows to the Rust expression engine, which reads the
 * exchange after the {@code #} of a tick expression by itself when the text of an IN changes from row to row.
 */
public final class NativeTickCalendars {
    /**
     * The number that stands for no calendars.
     */
    public static final int NONE = -1;

    private NativeTickCalendars() {
    }

    /**
     * The number the programs of the Rust engine name the calendars of {@code service} by.
     */
    public static int idOf(TickCalendarService service) {
        final ObjList<String> exchanges = service.getExchanges();
        if (exchanges == null) {
            throw CairoException.nonCritical().put("the tick calendar service does not name its exchanges");
        }
        final int count = exchanges.size();
        if (count == 0) {
            return NONE;
        }
        try (DirectByteSink sink = new DirectByteSink(64 * 1024, MemoryTag.NATIVE_DEFAULT)) {
            sink.putInt(count);
            for (int i = 0; i < count; i++) {
                final String exchange = exchanges.getQuick(i);
                NativeDateLocales.putText(sink, exchange);
                final LongList schedule = service.getSchedule(exchange);
                final int size = schedule == null ? 0 : schedule.size();
                sink.putInt(size / 2);
                for (int j = 0; j < size; j++) {
                    sink.putLong(schedule.getQuick(j));
                }
            }
            return NativeExpressions.registerTickCalendars(sink.ptr(), sink.size());
        }
    }
}
