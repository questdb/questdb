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

package io.questdb.test.griffin.engine.functions;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TimestampPrecisionUse;
import io.questdb.griffin.engine.functions.ArgSwappingFunctionFactory;
import io.questdb.griffin.engine.functions.NegatingFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

public class WrappingFunctionFactoryContractTest extends AbstractCairoTest {
    private final IntList argPositions = new IntList();
    private final ObjList<BoundExpression> args = new ObjList<>();
    private final IntList scratchArgTypes = new IntList();
    private final BindCallContext bindContext = new BindCallContext() {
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

    @Test
    public void testArgSwappingRemapsArgumentIndexedTraits() throws SqlException {
        final ArgSwappingFunctionFactory swapped = new ArgSwappingFunctionFactory("=", new StubFactory(null));
        Assert.assertEquals("=(LI)", swapped.getSignature());
        Assert.assertTrue(swapped.isBoolean());
        Assert.assertTrue(swapped.isArgumentIgnoring());
        Assert.assertTrue(swapped.isCursorArgumentExecutedPerWorker());

        bind(ColumnType.LONG, ColumnType.INT);
        Assert.assertEquals(FunctionFactory.SymbolRead.NONE, swapped.getSymbolReadBound(args));
        Assert.assertFalse(swapped.isSymbolKeySetProvider(args, true));
        Assert.assertEquals(TimestampPrecisionUse.DEPENDENT, swapped.getTimestampPrecisionUse(args.getQuick(0)));
        Assert.assertEquals(FunctionFactory.Constness.ROW, swapped.getConstness(args));
        Assert.assertEquals(ColumnType.LONG, args.getQuick(0).getDataType());
        Assert.assertEquals(ColumnType.INT, args.getQuick(1).getDataType());
        Assert.assertEquals(9, argPositions.getQuick(1));

        swapped.validateCursorColumn(1, ColumnType.INT, 7);
        try {
            swapped.validateCursorColumn(0, ColumnType.INT, 7);
            Assert.fail();
        } catch (SqlException e) {
            Assert.assertEquals(7, e.getPosition());
            Assert.assertEquals("[7] stub reads no sub-query as argument 1", e.getMessage());
        }
    }

    @Test
    public void testNegatingDeclaresTheTraitsNegationKeeps() throws SqlException {
        final NegatingFunctionFactory negated = new NegatingFunctionFactory("!=", new StubFactory(null));
        Assert.assertEquals("!=(IL)", negated.getSignature());
        Assert.assertTrue(negated.isBoolean());
        Assert.assertTrue(negated.isArgumentIgnoring());
        Assert.assertTrue(negated.isCursorArgumentExecutedPerWorker());
        Assert.assertEquals(FunctionFactory.SymbolRead.KEY_OR_TEXT, negated.getSymbolReadBound(args));
        Assert.assertFalse(negated.isSymbolKeySetProvider(args, true));
        Assert.assertEquals(FunctionFactory.PatternMatch.NONE, negated.getPatternMatch());
        Assert.assertFalse(negated.isMembershipTest());

        bind(ColumnType.INT, ColumnType.LONG);
        Assert.assertEquals(FunctionFactory.Constness.ROW, negated.getConstness(args));
        Assert.assertEquals(TimestampPrecisionUse.INVARIANT, negated.getTimestampPrecisionUse(args.getQuick(0)));

        negated.validateCursorColumn(0, ColumnType.INT, 7);
        try {
            negated.validateCursorColumn(1, ColumnType.INT, 7);
            Assert.fail();
        } catch (SqlException e) {
            Assert.assertEquals("[7] stub reads no sub-query as argument 1", e.getMessage());
        }
    }

    @Test
    public void testNegatingKeepsTheCallTheDelegateReplaces() throws SqlException {
        bind(ColumnType.INT, ColumnType.LONG);
        final ConstantExpression longNull = ConstantExpression.FACTORY.newInstance().ofNullOfType(ColumnType.LONG, 0);
        final BoundExpression[] replacements = {args.getQuick(0), longNull};
        for (BoundExpression replacement : replacements) {
            final NegatingFunctionFactory negated = new NegatingFunctionFactory("!=", new StubFactory(replacement));
            Assert.assertNull(negated.bindCall(0, args, argPositions, configuration, bindContext));
        }
        for (boolean value : new boolean[]{false, true}) {
            final BoundExpression fold = ConstantExpression.FACTORY.newInstance().ofBoolean(value, 0);
            final NegatingFunctionFactory negated = new NegatingFunctionFactory("!=", new StubFactory(fold));
            final BoundExpression bound = negated.bindCall(0, args, argPositions, configuration, bindContext);
            Assert.assertNotNull(bound);
            Assert.assertEquals(ColumnType.BOOLEAN, bound.getDataType());
            Assert.assertEquals(!value, ((ConstantExpression) bound).getBooleanValue());
        }
    }

    @Test
    public void testRegisteredWrappersDeclareTheirDelegatesTraits() {
        int negatingCount = 0;
        int swappingCount = 0;
        final ObjList<CharSequence> names = engine.getFunctionFactoryCache().getFactories().keys();
        for (int i = 0, n = names.size(); i < n; i++) {
            final ObjList<FunctionFactoryDescriptor> overloads = engine.getFunctionFactoryCache().getOverloadList(names.getQuick(i));
            for (int j = 0, m = overloads.size(); j < m; j++) {
                final FunctionFactory factory = overloads.getQuick(j).getFactory();
                if (factory instanceof NegatingFunctionFactory negating) {
                    final FunctionFactory delegate = negating.getDelegate();
                    final String what = factory.getSignature() + " over " + delegate.getSignature();
                    Assert.assertTrue(what, factory.isBoolean());
                    assertScalarTraits(what, delegate, factory);
                    for (int index = 0; index < 2; index++) {
                        Assert.assertEquals(what, delegate.getComparedTimestampIndex(index), factory.getComparedTimestampIndex(index));
                        Assert.assertEquals(what, delegate.getTemporalReading(index), factory.getTemporalReading(index));
                    }
                    negatingCount++;
                } else if (factory instanceof ArgSwappingFunctionFactory swapping) {
                    final FunctionFactory delegate = swapping.getDelegate();
                    final String what = factory.getSignature() + " over " + delegate.getSignature();
                    Assert.assertEquals(what, delegate.isBoolean(), factory.isBoolean());
                    assertScalarTraits(what, delegate, factory);
                    for (int index = 0; index < 2; index++) {
                        final int compared = delegate.getComparedTimestampIndex(1 - index);
                        Assert.assertEquals(what, compared < 0 ? -1 : 1 - compared, factory.getComparedTimestampIndex(index));
                        Assert.assertEquals(what, delegate.getTemporalReading(1 - index), factory.getTemporalReading(index));
                    }
                    swappingCount++;
                }
            }
        }
        Assert.assertTrue("negating wrappers: " + negatingCount, negatingCount > 100);
        Assert.assertTrue("swapping wrappers: " + swappingCount, swappingCount > 40);
    }

    private static void assertScalarTraits(String what, FunctionFactory delegate, FunctionFactory factory) {
        Assert.assertEquals(what, delegate.getConstness(), factory.getConstness());
        Assert.assertEquals(what, delegate.getExecutionRequirements(), factory.getExecutionRequirements());
        Assert.assertEquals(what, delegate.isArgumentIgnoring(), factory.isArgumentIgnoring());
        Assert.assertEquals(what, delegate.isCursorArgumentExecutedPerWorker(), factory.isCursorArgumentExecutedPerWorker());
        Assert.assertEquals(what, delegate.isNonDeterministic(), factory.isNonDeterministic());
        Assert.assertEquals(what, delegate.isRandom(), factory.isRandom());
        Assert.assertEquals(what, delegate.isRuntimeConstant(), factory.isRuntimeConstant());
        Assert.assertEquals(what, delegate.isStableWithinExecution(), factory.isStableWithinExecution());
        Assert.assertEquals(what, delegate.supportImplicitCastCharToStr(), factory.supportImplicitCastCharToStr());
        Assert.assertEquals(what, delegate.supportsParallelism(), factory.supportsParallelism());
        Assert.assertEquals(what, delegate.supportsRandomAccess(), factory.supportsRandomAccess());
        Assert.assertFalse(what, factory.isGroupBy() || factory.isWindow() || factory.isCursor());
    }

    private void bind(int firstType, int secondType) {
        args.clear();
        args.add(ConstantExpression.FACTORY.newInstance().ofNullOfType(firstType, 3));
        args.add(ConstantExpression.FACTORY.newInstance().ofNullOfType(secondType, 9));
        argPositions.clear();
        argPositions.add(3);
        argPositions.add(9);
    }

    /**
     * A boolean function of an INT and a LONG whose traits name the argument they read: it is of the row when its first
     * argument is an INT, as its signature says, reads a sub-query only as its first argument, reads its first argument
     * as a SYMBOL's keys, provides symbol keys, and folds every call to {@code replacement}.
     */
    private static class StubFactory implements FunctionFactory {
        private final BoundExpression replacement;

        private StubFactory(@Nullable BoundExpression replacement) {
            this.replacement = replacement;
        }

        @Override
        public @Nullable BoundExpression bindCall(
                int position,
                @Transient ObjList<BoundExpression> args,
                @Transient IntList argPositions,
                CairoConfiguration configuration,
                BindCallContext bindContext
        ) {
            return replacement;
        }

        @Override
        public Constness getConstness(@Transient ObjList<BoundExpression> args) {
            return args.getQuick(0).getDataType() == ColumnType.INT ? Constness.ROW : Constness.ARGUMENTS;
        }

        @Override
        public String getSignature() {
            return "=(IL)";
        }

        @Override
        public SymbolRead getSymbolReadBound(@Transient ObjList<BoundExpression> args) {
            return SymbolRead.KEY_OR_TEXT;
        }

        @Override
        public TimestampPrecisionUse getTimestampPrecisionUse(BoundExpression firstArgument) {
            return TimestampPrecisionUse.INVARIANT;
        }

        @Override
        public boolean isArgumentIgnoring() {
            return true;
        }

        @Override
        public boolean isBoolean() {
            return true;
        }

        @Override
        public boolean isCursorArgumentExecutedPerWorker() {
            return true;
        }

        @Override
        public boolean isSymbolKeySetProvider(@Transient ObjList<BoundExpression> args, boolean isSymbolTableStatic) {
            return true;
        }

        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext sqlExecutionContext
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void validateCursorColumn(int argIndex, int columnType, int position) throws SqlException {
            if (argIndex != 0) {
                throw SqlException.$(position, "stub reads no sub-query as argument ").put(argIndex);
            }
        }
    }
}
