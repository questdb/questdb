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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.FunctionFactory;

/**
 * The factory of a function that the batch engine calls row by row, since no kernel of its own computes it, such as
 * an extension's.
 */
public interface HostFunctionFactory extends FunctionFactory {
    /**
     * Whether a batch can call the function ahead of the consumer: no call fails or has an effect others observe. One
     * thread evaluates a predicate, a projection or an UNNEST that calls any other function, row by row and for the rows
     * that the consumer reads. A predicate that draws random numbers as well evaluates the rows of a frame at once, as
     * LEGACY does. Several threads evaluate a predicate next to the scan where an operator above it, such as a GROUP BY,
     * reads all of its rows.
     */
    default boolean canReadAhead() {
        return false;
    }
}
