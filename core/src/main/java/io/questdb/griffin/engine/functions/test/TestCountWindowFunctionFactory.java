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

package io.questdb.griffin.engine.functions.test;

import io.questdb.griffin.engine.functions.window.CountDoubleWindowFunctionFactory;

/**
 * count() of the finite DOUBLE values of a window under a name of its own, whose factory declares no window family: a
 * window that calls it runs every call through legacy's window functions, which keeps the batch engine's rule for a
 * window with a call that has no kernel tested while every production window factory has one.
 */
public class TestCountWindowFunctionFactory extends CountDoubleWindowFunctionFactory {
    @Override
    public String getSignature() {
        return "test_count(D)";
    }

    /**
     * A name of its own declares nothing the binder knows of count().
     */
    @Override
    public boolean isNonNullRowCount() {
        return false;
    }
}
