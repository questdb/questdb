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

package io.questdb.cairo.lv;

import io.questdb.std.str.Utf8Sequence;

/**
 * Receives every {@link LiveViewEvent} a live view logs, on the thread that logs it and before
 * that thread's log call returns. Production installs none; a test installs one through
 * {@link LiveViewEvent#setListener} to assert what live view code reported without reading the
 * asynchronous, lossy log.
 */
@FunctionalInterface
public interface LiveViewEventListener {

    /**
     * @param event   the event the log line reports
     * @param level   the line's {@code LogLevel} value
     * @param message the line's text, without the timestamp, level and logger prefix; valid only
     *                for the duration of the call
     */
    void onEvent(LiveViewEvent event, int level, Utf8Sequence message);
}
