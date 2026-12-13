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

import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.engine.groupby.vect.VectorAggregateConstructors;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

/**
 * Declares the vector implementations of the group by functions of this package, see
 * {@link BoundExpression#VECTOR_AGGREGATE}: a factory whose function a vector implementation may compute ORs {@link #of}
 * into its group by flags.
 */
final class VectorAggregateFlags {

    private VectorAggregateFlags() {
    }

    /**
     * {@link BoundExpression#VECTOR_AGGREGATE} when {@link VectorAggregateConstructors} holds a vector implementation
     * of a call of the factory's function over the arguments, 0 otherwise.
     */
    static int of(FunctionFactory factory, @Transient ObjList<BoundExpression> args) {
        final String signature = factory.getSignature();
        return VectorAggregateConstructors.of(signature, 0, signature.indexOf('('), args) != null
                ? BoundExpression.VECTOR_AGGREGATE
                : 0;
    }
}
