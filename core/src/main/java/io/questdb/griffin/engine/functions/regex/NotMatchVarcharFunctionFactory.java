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

package io.questdb.griffin.engine.functions.regex;

import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

/**
 * This is tactical implementation of regex not match over varchar column.
 * It exploits the ability of a varchar column to return a CharSequence view of the sequence.
 */
public class NotMatchVarcharFunctionFactory extends NotMatchStrFunctionFactory {
    /**
     * A NULL pattern matches nothing, and a NULL value matches no pattern, so it does not match it.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return argValues.getQuick(1) == NullValue.NULL ? NullValue.FALSE : argValues.getQuick(0) == NullValue.NULL ? NullValue.TRUE : NullValue.UNKNOWN;
    }

    @Override
    public String getSignature() {
        return "!~(Øs)";
    }
}
