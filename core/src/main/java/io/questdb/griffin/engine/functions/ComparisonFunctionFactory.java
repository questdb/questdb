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

package io.questdb.griffin.engine.functions;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.plan.logical.NullValue;

/**
 * Declared by a factory of a comparison whose value over NULL arguments follows a rule of {@link NullValue}: equality,
 * see {@link EqualityFunctionFactory}, order, see {@link OrderingFunctionFactory}, or membership, see
 * {@link MembershipFunctionFactory}.
 */
public interface ComparisonFunctionFactory extends FunctionFactory {

    /**
     * The type the call reads the values it compares as, parsing text for one, so that text that parses to NULL reads
     * as NULL; {@link ColumnType#UNDEFINED} when it reads each value as its own type.
     */
    default short getComparedType() {
        return ColumnType.UNDEFINED;
    }
}
