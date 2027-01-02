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

package io.questdb.griffin;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.griffin.engine.functions.ArgSwappingFunctionFactory;
import io.questdb.griffin.engine.functions.NegatingFunctionFactory;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.IntHashSet;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.str.Sinkable;
import org.jetbrains.annotations.TestOnly;

public class FunctionFactoryCache {

    static final IntHashSet invalidFunctionNameChars = new IntHashSet();
    static final CharSequenceHashSet invalidFunctionNames = new CharSequenceHashSet();
    private static final Log LOG = LogFactory.getLog(FunctionFactoryCache.class);
    // the cast overload of each cast factory class, see getCastOverload()
    private final ObjObjHashMap<Class<? extends FunctionFactory>, FunctionFactoryDescriptor> castOverloads = new ObjObjHashMap<>();
    private final LowerCaseCharSequenceHashSet cursorFunctionNames = new LowerCaseCharSequenceHashSet();
    private final LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> factories = new LowerCaseCharSequenceObjHashMap<>();
    private final LowerCaseCharSequenceHashSet frameEndValueFunctionNames = new LowerCaseCharSequenceHashSet();
    private final LowerCaseCharSequenceHashSet groupByFunctionNames = new LowerCaseCharSequenceHashSet();
    private final LowerCaseCharSequenceHashSet lookingAheadFunctionNames = new LowerCaseCharSequenceHashSet();
    private final LowerCaseCharSequenceHashSet prefixCountFunctionNames = new LowerCaseCharSequenceHashSet();
    private final LowerCaseCharSequenceHashSet runtimeConstantFunctionNames = new LowerCaseCharSequenceHashSet();
    private final LowerCaseCharSequenceHashSet volatileFunctionNames = new LowerCaseCharSequenceHashSet();
    private final LowerCaseCharSequenceHashSet tableNameFunctionNames = new LowerCaseCharSequenceHashSet();
    private final LowerCaseCharSequenceHashSet windowFunctionNames = new LowerCaseCharSequenceHashSet();

    public FunctionFactoryCache(CairoConfiguration configuration, Iterable<FunctionFactory> functionFactories) {
        boolean enableTestFactories = configuration.enableTestFactories();
        LOG.info().$("loading functions [test=").$(enableTestFactories).$(']').$();
        for (FunctionFactory factory : functionFactories) {
            if (!factory.getClass().getName().contains("io.questdb.griffin.engine.functions.test.") || enableTestFactories) {
                try {
                    final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(factory);
                    final String name = descriptor.getName();
                    addFactoryToList(factories, descriptor);
                    if (factory.isTableNameFunction()) {
                        tableNameFunctionNames.add(name);
                    }
                    if (factory.isNonDeterministic() && !factory.isStableWithinExecution()) {
                        volatileFunctionNames.add(name);
                    }

                    // Add != counterparts to equality function factories
                    if (factory.isBoolean()) {
                        switch (name) {
                            case "=":
                                addFactoryToList(factories, createNegatingFactory("!=", factory), descriptor);
                                addFactoryToList(factories, createNegatingFactory("<>", factory), descriptor);
                                if (descriptor.getArgTypeWithFlags(0) != descriptor.getArgTypeWithFlags(1)) {
                                    FunctionFactory swappingFactory = createSwappingFactory("=", factory);
                                    FunctionFactoryDescriptor swapped = new FunctionFactoryDescriptor(swappingFactory, descriptor);
                                    descriptor.setCommutedEquality(swapped);
                                    swapped.setCommutedEquality(descriptor);
                                    addFactoryToList(factories, swapped);
                                    addFactoryToList(factories, createNegatingFactory("!=", swappingFactory), descriptor);
                                    addFactoryToList(factories, createNegatingFactory("<>", swappingFactory), descriptor);
                                } else {
                                    descriptor.setCommutedEquality(descriptor);
                                }
                                break;
                            case "<":
                                // `a < b` == `a >= b`
                                addFactoryToList(factories, createNegatingFactory(">=", factory), descriptor);
                                FunctionFactory greaterThan = createSwappingFactory(">", factory);
                                // `a < b` == `b > a`
                                addFactoryToList(factories, greaterThan, descriptor);
                                // `b > a` == !(`b <= a`)
                                addFactoryToList(factories, createNegatingFactory("<=", greaterThan), descriptor);
                                break;
                            case ">":
                                // `a > b` == `a <= b`
                                addFactoryToList(factories, createNegatingFactory("<=", factory), descriptor);
                                FunctionFactory lessThan = createSwappingFactory("<", factory);
                                // `a > b` == `b < a`
                                addFactoryToList(factories, lessThan, descriptor);
                                // `b < a` == !(`b >= a`)
                                addFactoryToList(factories, createNegatingFactory(">=", lessThan), descriptor);
                                break;
                        }
                    } else if (factory.isGroupBy()) {
                        groupByFunctionNames.add(name);
                    } else if (factory.isWindow()) {
                        windowFunctionNames.add(name);
                    } else if (factory.isCursor()) {
                        cursorFunctionNames.add(name);
                    } else if (factory.isRuntimeConstant()) {
                        runtimeConstantFunctionNames.add(name);
                    } else if (factory.shouldSwapArgs() && descriptor.getSigArgCount() == 2 &&
                            descriptor.getArgTypeWithFlags(0) != descriptor.getArgTypeWithFlags(1)
                    ) {
                        FunctionFactory swappingFactory = createSwappingFactory(name, factory);
                        addFactoryToList(factories, swappingFactory, descriptor);
                    }
                } catch (SqlException e) {
                    LOG.error().$((Sinkable) e)
                            .$(" [signature=").$safe(factory.getSignature())
                            .$(", class=").$safe(factory.getClass().getName())
                            .I$();
                }
            }
        }
        addWindowTraits();
        final ObjList<FunctionFactoryDescriptor> casts = factories.get("cast");
        for (int i = 0, n = casts == null ? 0 : casts.size(); i < n; i++) {
            final FunctionFactoryDescriptor cast = casts.getQuick(i);
            castOverloads.putIfAbsent(cast.getFactory().getClass(), cast);
        }
    }

    /**
     * The cast overload whose factory is of {@code factoryClass}, the first one the cache registered, or null.
     */
    public FunctionFactoryDescriptor getCastOverload(Class<? extends FunctionFactory> factoryClass) {
        return castOverloads.get(factoryClass);
    }

    @TestOnly
    public LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> getFactories() {
        return factories;
    }

    public int getFunctionCount() {
        return factories.size();
    }

    public boolean hasOnlyIntrinsicOverloads(CharSequence name) {
        final ObjList<FunctionFactoryDescriptor> overloads = getOverloadList(name);
        if (overloads == null) {
            return false;
        }
        for (int i = 0, n = overloads.size(); i < n; i++) {
            if (!overloads.getQuick(i).isIntrinsic()) {
                return false;
            }
        }
        return true;
    }

    public ObjList<FunctionFactoryDescriptor> getOverloadList(CharSequence token) {
        return factories.get(token);
    }

    public boolean isCursor(CharSequence name) {
        return name != null && cursorFunctionNames.contains(name);
    }

    /**
     * Returns true if the window functions of the name take the value of their argument at the last row of their
     * frame, see {@link FunctionFactory#isFrameEndValue()}: every overload of the name declares it.
     */
    public boolean isFrameEndValue(CharSequence name) {
        return name != null && frameEndValueFunctionNames.contains(name);
    }

    public boolean isGroupBy(CharSequence name) {
        return name != null && groupByFunctionNames.contains(name);
    }

    /**
     * Returns true if the window functions of the name may read rows after the current row, see
     * {@link FunctionFactory#isLookingAhead()}: an overload of the name declares it.
     */
    public boolean isLookingAhead(CharSequence name) {
        return name != null && lookingAheadFunctionNames.contains(name);
    }

    /**
     * Returns true if the window functions of the name may count the rows of their partition up to the current row,
     * see {@link FunctionFactory#isPrefixCount()}: an overload of the name declares it.
     */
    public boolean isPrefixCount(CharSequence name) {
        return name != null && prefixCountFunctionNames.contains(name);
    }

    /**
     * Returns true if the function is a pure window function (like row_number, rank)
     * that cannot be used as an aggregate. Functions like sum, count, avg that can
     * be both aggregate and window functions return false.
     */
    public boolean isPureWindowFunction(CharSequence name) {
        return isWindow(name) && !isGroupBy(name);
    }

    public boolean isRuntimeConstant(CharSequence name) {
        return name != null && runtimeConstantFunctionNames.contains(name);
    }

    /**
     * Returns true if a call of the name may be volatile: an overload of the name returns values that are neither
     * deterministic nor stable within an execution, see {@link io.questdb.griffin.plan.logical.BoundExpression#isVolatile(int)},
     * so that evaluating the call once or twice for a row reads different values.
     */
    public boolean isVolatile(CharSequence name) {
        return name != null && volatileFunctionNames.contains(name);
    }

    /**
     * Returns true if the first argument of the function names a table, see
     * {@link FunctionFactory#isTableNameFunction()}.
     */
    public boolean isTableNameFunction(CharSequence name) {
        return name != null && tableNameFunctionNames.contains(name);
    }

    /**
     * Returns true when a function of the given name, compared case-insensitively, takes no arguments, so that a
     * bare select-list name that matches no column reads as a call to it.
     */
    public boolean isValidNoArgFunction(CharSequence name) {
        final ObjList<FunctionFactoryDescriptor> overload = getOverloadList(name);
        if (overload == null) {
            return false;
        }

        for (int i = 0, n = overload.size(); i < n; i++) {
            FunctionFactoryDescriptor ffd = overload.getQuick(i);
            if (ffd.getSigArgCount() == 0) {
                return true;
            }
        }

        return false;
    }

    public boolean isWindow(CharSequence name) {
        return name != null && windowFunctionNames.contains(name);
    }

    private void addFactoryToList(
            LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> list,
            FunctionFactory factory,
            FunctionFactoryDescriptor source
    ) throws SqlException {
        addFactoryToList(list, new FunctionFactoryDescriptor(factory, source));
    }

    private void addFactoryToList(LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> list, FunctionFactoryDescriptor descriptor) {
        String name = descriptor.getName();
        int index = list.keyIndex(name);
        ObjList<FunctionFactoryDescriptor> overload;
        if (index < 0) {
            overload = list.valueAtQuick(index);
        } else {
            overload = new ObjList<>(4);
            list.putAt(index, name, overload);
        }
        overload.add(descriptor);
    }

    /**
     * Records the names whose window functions the binder reads a trait of by name: a name takes the frame-end value,
     * which admits frames a live view otherwise rejects, only where every overload of the name declares it, and looks
     * ahead or counts the rows up to the current row, which reject them, where any overload does.
     */
    private void addWindowTraits() {
        final ObjList<CharSequence> names = factories.keys();
        for (int i = 0, n = names.size(); i < n; i++) {
            final CharSequence name = names.getQuick(i);
            final ObjList<FunctionFactoryDescriptor> overloads = factories.get(name);
            boolean isEveryFrameEndValue = true;
            for (int j = 0, m = overloads.size(); j < m; j++) {
                final FunctionFactory factory = overloads.getQuick(j).getFactory();
                isEveryFrameEndValue &= factory.isFrameEndValue();
                if (factory.isLookingAhead()) {
                    lookingAheadFunctionNames.add(name);
                }
                if (factory.isPrefixCount()) {
                    prefixCountFunctionNames.add(name);
                }
            }
            if (isEveryFrameEndValue) {
                frameEndValueFunctionNames.add(name);
            }
        }
    }

    private FunctionFactory createNegatingFactory(String name, FunctionFactory factory) throws SqlException {
        return new NegatingFunctionFactory(name, factory);
    }

    private FunctionFactory createSwappingFactory(String name, FunctionFactory factory) throws SqlException {
        return new ArgSwappingFunctionFactory(name, factory);
    }

    static {
        // The class that owns the sets fills them, so a descriptor validates its name against them whichever
        // classes initialized before it.
        for (int i = 0, n = SqlCompilerImpl.sqlControlSymbols.size(); i < n; i++) {
            invalidFunctionNames.add(SqlCompilerImpl.sqlControlSymbols.getQuick(i));
        }
        invalidFunctionNameChars.add(' ');
        invalidFunctionNameChars.add('"');
        invalidFunctionNameChars.add('\'');
    }
}
