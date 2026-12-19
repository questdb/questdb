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

import io.questdb.std.Decimal256;

/**
 * The kernel of a DECIMAL value. A DECIMAL128 or DECIMAL256 result implements it, and so does every decimal operation,
 * at every width: the compiler reads the bits of a narrower result through {@link FixedWidthKernel}.
 */
public interface DecimalKernel extends BatchKernel {
    @Override
    default void append(int row, ColumnBuffer output) {
        output.appendDecimal(row, this);
    }

    /** Loads the value of {@code row} into {@code sink}. */
    void load(int row, Decimal256 sink);
}
