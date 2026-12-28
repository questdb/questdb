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

import io.questdb.std.Chars;
import org.jetbrains.annotations.Nullable;

/**
 * How the batch engine reads the files of a partition, the column files of a native one or the file of a Parquet one:
 * through the mappings of the table reader, or with explicit reads into buffers of its own.
 */
public enum ColumnReadMode {
    MMAP("mmap"),
    IO("io");

    private final String name;

    ColumnReadMode(String name) {
        this.name = name;
    }

    public static @Nullable ColumnReadMode of(@Nullable CharSequence name) {
        for (ColumnReadMode mode : values()) {
            if (Chars.equalsIgnoreCaseNc(mode.name, name)) {
                return mode;
            }
        }
        return null;
    }

    public String getName() {
        return name;
    }
}
