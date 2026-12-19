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

import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.plan.logical.FunctionExpression;

/**
 * An aggregate extension that supplies a serial kernel for each bound call of its overload.
 * When an aggregate node contains a registered extension that only implements the original
 * {@link io.questdb.griffin.engine.functions.GroupByFunction} API, every call in that node uses
 * its row implementation. An extension intended for use alongside such a provider must also
 * supply working row callbacks. Other aggregate nodes in the same query select kernels independently.
 */
public interface AggregateKernelFactory extends FunctionFactory {
    @Override
    default boolean isGroupBy() {
        return true;
    }

    /**
     * Builds the kernel of this call, with its resolved types and source positions. A parameter that determines the
     * kernel, such as a percentile, may be compiled through {@code arguments}. The factory owns each returned function
     * until it hands it to a {@link java.io.Closeable} kernel, and frees it if construction fails. The kernel opens
     * its functions for each execution and closes them when it closes. The aggregation owns {@code allocator}.
     */
    AggregateKernel newAggregateKernel(FunctionExpression call, FunctionInstantiator.ChildCompiler arguments, GroupByAllocator allocator) throws SqlException;
}
