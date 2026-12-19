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

package io.questdb.cairo.read;

/**
 * Receives the outcome of a {@link FileRead} submitted to a {@link FileReadPool}.
 */
@FunctionalInterface
public interface FileReadListener {

    /**
     * Called exactly once per {@link FileReadPool#submit(FileRead)} that {@link FileReadPool#cancel(FileRead)} does not
     * take back, on the thread that executed the read: a pool worker, or the submitting thread when the pool has no
     * workers or is closed. The pool no longer touches {@code read} by the time this runs, so the listener may hand it
     * back to its owner for reuse. On a worker the listener holds up every queued read, so it should only wake the
     * driver that waits for {@code read}, or, for the last read of a window its owner released, hand the window's
     * memory back to its owner and close the files the read kept open, see {@link ColumnWindow#release}.
     */
    void onReadComplete(FileRead read);
}
