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


package io.questdb.test.griffin;

import io.questdb.cairo.CairoEngine;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.ConstantValue;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjectPool;

/**
 * The context a test hands a factory's {@code bindCall()} or {@code resolveResultType()} without a binder. It finds an
 * equality overload as the binder does, takes no symbol table for static, and hands out constants from a pool that
 * {@link #clear()} recycles.
 */
public final class TestBindCallContext implements BindCallContext, Mutable {
    private final ObjectPool<ConstantExpression> constantPool = new ObjectPool<>(ConstantExpression.FACTORY, 8);
    private final SqlExecutionContext executionContext;
    private final FunctionResolver resolver;
    private final IntList scratchArgTypes = new IntList();

    public TestBindCallContext(CairoEngine engine, SqlExecutionContext executionContext) {
        this.executionContext = executionContext;
        this.resolver = new FunctionResolver(engine.getConfiguration(), engine.getFunctionFactoryCache());
    }

    @Override
    public void clear() {
        constantPool.clear();
    }

    @Override
    public SqlExecutionContext getExecutionContext() {
        return executionContext;
    }

    @Override
    public IntList getScratchArgTypes() {
        return scratchArgTypes;
    }

    @Override
    public boolean hasEqualityOverload(int leftType, int rightType) {
        return resolver.hasEqualityOverload(leftType, rightType);
    }

    @Override
    public boolean isSymbolTableStatic(BoundExpression expression) {
        return false;
    }

    @Override
    public ConstantExpression nextConstant() {
        return constantPool.next();
    }

    /**
     * Reads no value: the context builds no function.
     */
    @Override
    public boolean readConstantValue(BoundExpression expression, ConstantValue sink) {
        return false;
    }
}
