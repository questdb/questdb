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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.std.Chars;
import org.jetbrains.annotations.Nullable;

/**
 * Effective three-state read mode of a batch engine scan: mapped page frames ({@link #MMAP}),
 * buffered explicit I/O ({@link #IO}), or direct explicit I/O ({@link #DIRECT_IO}).
 */
public enum ScanReadMode {
    MMAP("mmap"),
    IO("io"),
    DIRECT_IO("direct_io");

    private static final ScanReadMode[] MODES = values();
    private final String name;

    ScanReadMode(String name) {
        this.name = name;
    }

    public static ScanReadMode fromConfiguration(CairoConfiguration configuration) {
        if (configuration.getBatchReadMode() != ColumnReadMode.IO) {
            return MMAP;
        }
        return configuration.isBatchReadDirectIoEnabled() ? DIRECT_IO : IO;
    }

    public static @Nullable ScanReadMode of(@Nullable CharSequence name) {
        if (name == null) {
            return null;
        }
        for (ScanReadMode mode : MODES) {
            if (Chars.equalsLowerCaseAscii(name, mode.name)) {
                return mode;
            }
        }
        return null;
    }

    public String getName() {
        return name;
    }

    public boolean isDirectIo() {
        return this == DIRECT_IO;
    }

    public boolean isExplicit() {
        return this != MMAP;
    }
}
