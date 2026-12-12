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

package io.questdb.griffin.engine.functions.groupby;

import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

/**
 * Declares the vector implementations of the group by functions of this package, see
 * {@link BoundExpression#VECTOR_AGGREGATE}: a factory whose function a vector implementation computes over a column of
 * some type ORs {@link #over} for that type into its group by flags.
 */
final class VectorAggregateFlags {

    private VectorAggregateFlags() {
    }

    /**
     * {@link BoundExpression#VECTOR_AGGREGATE} when the first argument of the call has exactly the given type, the type
     * of a column a vector implementation of the function reads, 0 otherwise.
     */
    static int over(@Transient ObjList<BoundExpression> args, int type) {
        return args.getQuick(0).getDataType() == type ? BoundExpression.VECTOR_AGGREGATE : 0;
    }
}
