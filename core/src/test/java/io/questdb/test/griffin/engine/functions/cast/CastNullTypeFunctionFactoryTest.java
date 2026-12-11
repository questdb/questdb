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

package io.questdb.test.griffin.engine.functions.cast;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.cast.CastNullTypeFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;


public class CastNullTypeFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testCastNullToNonCastFriendlyTypeShouldFail() throws Exception {
        assertQuery("cast(null as CURSOR)")
                .fails(13, "unsupported cast");
    }

    @Test
    public void testCastNullToNonexistentTypeShouldFail() throws Exception {
        assertQuery("cast(null as NON_EXISTING_TYPE)")
                .fails(13, "unsupported cast");
    }

    @Test
    public void testResultTypeAgreesWithBoundNull() throws SqlException {
        final CastNullTypeFunctionFactory factory = new CastNullTypeFunctionFactory();
        final IntList scratchArgTypes = new IntList();
        final BindCallContext bindContext = new BindCallContext() {
            @Override
            public SqlExecutionContext getExecutionContext() {
                return sqlExecutionContext;
            }

            @Override
            public IntList getScratchArgTypes() {
                return scratchArgTypes;
            }

            @Override
            public boolean hasEqualityOverload(int leftType, int rightType) {
                return false;
            }

            @Override
            public boolean isSymbolTableStatic(BoundExpression expression) {
                return false;
            }

            @Override
            public ConstantExpression nextConstant() {
                return ConstantExpression.FACTORY.newInstance();
            }
        };
        final int[][] targetAndResult = {
                {ColumnType.REGCLASS, ColumnType.NULL},
                {ColumnType.REGPROCEDURE, ColumnType.NULL},
                {ColumnType.ARRAY_STRING, ColumnType.NULL},
                {ColumnType.UNDEFINED, ColumnType.NULL},
                {ColumnType.INT, ColumnType.INT},
                {ColumnType.VARCHAR, ColumnType.VARCHAR},
                {ColumnType.getGeoHashTypeWithBits(5), ColumnType.getGeoHashTypeWithBits(5)},
                {ColumnType.getDecimalType(18, 2), ColumnType.getDecimalType(18, 2)},
                {ColumnType.encodeArrayType(ColumnType.DOUBLE, 2), ColumnType.encodeArrayType(ColumnType.DOUBLE, 2)}
        };
        final ObjList<BoundExpression> args = new ObjList<>();
        final IntList argPositions = new IntList();
        final IntList argTypes = new IntList();
        for (int[] pair : targetAndResult) {
            final int target = pair[0];
            final int expected = pair[1];
            args.clear();
            args.add(ConstantExpression.FACTORY.newInstance().ofNullOfType(ColumnType.NULL, 5));
            args.add(TypeExpression.FACTORY.newInstance().of(target, 13));
            argPositions.clear();
            argPositions.add(5);
            argPositions.add(13);
            argTypes.clear();
            argTypes.add(ColumnType.NULL);
            argTypes.add(target);
            final String name = ColumnType.nameOf(target);
            Assert.assertEquals(name, expected, factory.getResultType(argTypes));
            Assert.assertEquals(name, expected, factory.resolveResultType(0, args, argPositions, configuration, bindContext));
            final BoundExpression bound = factory.bindCall(0, args, argPositions, configuration, bindContext);
            if (ColumnType.isArray(target)) {
                Assert.assertNull(name, bound);
            } else {
                Assert.assertNotNull(name, bound);
                Assert.assertEquals(name, expected, bound.getDataType());
                Assert.assertTrue(name, ((ConstantExpression) bound).isNull());
            }
        }
    }

    @Test
    public void testSignature() {
        Assert.assertEquals("cast(oV)", new CastNullTypeFunctionFactory().getSignature());
    }
}
