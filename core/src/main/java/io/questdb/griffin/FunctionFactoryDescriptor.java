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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.engine.functions.ArgSwappingFunctionFactory;
import io.questdb.griffin.engine.functions.NegatingFunctionFactory;
import io.questdb.griffin.engine.functions.bool.AndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.NotFunctionFactory;
import io.questdb.griffin.engine.functions.bool.OrFunctionFactory;
import io.questdb.griffin.engine.functions.conditional.CaseFunctionFactory;
import io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

public class FunctionFactoryDescriptor {
    private static final int ARRAY_MASK = 1 << 31;
    private static final int CONST_MASK = 1 << 30;
    private static final int TYPE_MASK = ~(ARRAY_MASK | CONST_MASK);
    private static final IntObjHashMap<String> typeNameMap = new IntObjHashMap<>();
    private final AggregateLowering.Family aggregateLowering;
    private final long[] argTypes;
    private final ComparisonOperator comparisonOperator;
    private final FunctionFactory.EmptyInputResult emptyInputResult;
    private final FunctionFactory factory;
    private final FunctionFactory implementation;
    private final boolean isAnd;
    private final boolean isArgumentReadForEveryRow;
    private final boolean isArrayElementWiseScalar;
    private final boolean isCase;
    private final boolean isCast;
    private final boolean isEquality;
    private final boolean isIntrinsic;
    private final boolean isListed;
    private final boolean isNegated;
    private final boolean isNot;
    private final boolean isOr;
    private final boolean isRowCount;
    private final boolean isSwapped;
    private final boolean isSwitch;
    private final String name;
    private final int openParenIndex;
    private final FunctionFactory.OrderDependence orderDependence;
    private final FunctionFactoryDescriptor policyVariant;
    private final ScalarLowering.Operation scalarLowering;
    private final int sigArgCount;
    private final WindowLowering.Family windowLowering;
    private FunctionFactoryDescriptor commutedEquality;

    public FunctionFactoryDescriptor(FunctionFactory factory) throws SqlException {
        this(factory, FunctionFactoryScanner.isListed(factory));
    }

    /**
     * Describes an argument-swapping or negating alias the cache derives from the source overload. The alias inherits
     * the source's place in the function list, so that
     * {@link OverloadResolver} breaks a tie between two aliases exactly as it breaks the tie between their sources:
     * {@code a != b} binds the negation of the overload {@code a = b} binds, and {@code b > a}, {@code a >= b} and
     * {@code b <= a} bind the overload {@code a < b} binds.
     */
    FunctionFactoryDescriptor(FunctionFactory alias, FunctionFactoryDescriptor source) throws SqlException {
        this(alias, source.isListed);
    }

    private FunctionFactoryDescriptor(FunctionFactory factory, boolean isListed) throws SqlException {
        this.factory = factory;
        boolean negate = false;
        boolean swap = false;
        FunctionFactory delegate = factory;
        while (delegate.getClass() == NegatingFunctionFactory.class || delegate.getClass() == ArgSwappingFunctionFactory.class) {
            if (delegate.getClass() == NegatingFunctionFactory.class) {
                negate = !negate;
                delegate = ((NegatingFunctionFactory) delegate).getDelegate();
            } else {
                swap = !swap;
                delegate = ((ArgSwappingFunctionFactory) delegate).getDelegate();
            }
        }
        this.implementation = delegate;
        final Class<?> implClass = delegate.getClass();
        final ScalarLowering.Operation builtinScalar = BuiltinFunctionLowerings.scalarLowering(implClass);
        this.scalarLowering = builtinScalar != null ? builtinScalar : delegate.getScalarLowering();
        final AggregateLowering.Family builtinAggregate = BuiltinFunctionLowerings.aggregateLowering(implClass);
        this.aggregateLowering = builtinAggregate != null ? builtinAggregate : delegate.getAggregateLowering();
        final WindowLowering.Family builtinWindow = BuiltinFunctionLowerings.windowLowering(implClass);
        this.windowLowering = builtinWindow != null ? builtinWindow : delegate.getWindowLowering();
        this.isIntrinsic = scalarLowering != null
                || BuiltinFunctionLowerings.isAggregateIntrinsic(implClass)
                || delegate.isAggregateIntrinsic();
        this.isNegated = negate;
        this.isSwapped = swap;
        final Class<?> factoryClass = factory.getClass();
        this.isAnd = factoryClass == AndFunctionFactory.class;
        this.isArrayElementWiseScalar = factory.isArrayElementWiseScalar();
        this.isCase = factoryClass == CaseFunctionFactory.class;
        this.isListed = isListed;
        this.isNot = factoryClass == NotFunctionFactory.class;
        this.isOr = factoryClass == OrFunctionFactory.class;
        this.isSwitch = factoryClass == SwitchFunctionFactory.class;

        final String sig = factory.getSignature();
        this.openParenIndex = validateSignatureAndGetNameSeparator(sig);
        this.name = sig.substring(0, openParenIndex);
        this.orderDependence = factory.isGroupBy() ? factory.getOrderDependence() : FunctionFactory.OrderDependence.NONE;
        if (factory.isGroupBy()) {
            final FunctionFactory.EmptyInputResult builtinEmpty = BuiltinFunctionLowerings.emptyInputResult(factoryClass);
            this.emptyInputResult = builtinEmpty != null ? builtinEmpty : factory.getEmptyInputResult();
            this.isArgumentReadForEveryRow = BuiltinFunctionLowerings.isArgumentReadForEveryRow(factoryClass)
                    || factory.isArgumentReadForEveryRow();
        } else {
            this.emptyInputResult = FunctionFactory.EmptyInputResult.UNKNOWN;
            this.isArgumentReadForEveryRow = false;
        }
        // validate data types
        int typeCount = 0;
        for (
                int i = openParenIndex + 1, n = sig.length() - 1;
                i < n; typeCount++
        ) {
            char cc = sig.charAt(i);
            if (FunctionFactoryDescriptor.getArgTypeTag(cc) == -1) {
                throw SqlException.position(0).put("illegal argument type: ").put('`').put(cc).put('`');
            }
            // check if this is an array
            i++;
            if (i < n && sig.charAt(i) == '[') {
                i++;
                if (i >= n || sig.charAt(i) != ']') {
                    throw SqlException.position(0).put("invalid array declaration: " + sig);
                }
                i++;
            }
        }

        // second loop, less paranoid
        long[] types = new long[typeCount % 2 == 0 ? typeCount / 2 : typeCount / 2 + 1];
        for (int i = openParenIndex + 1, n = sig.length() - 1, typeIndex = 0; i < n; ) {
            final char c = sig.charAt(i);
            int type = FunctionFactoryDescriptor.getArgTypeTag(c);
            final int arrayIndex = typeIndex / 2;
            final int arrayValueOffset = (typeIndex % 2) * 32;
            // check if this is an array
            i++;

            // array bit
            if (i < n && sig.charAt(i) == '[') {
                type |= ARRAY_MASK;
                i += 2;
            }
            // constant bit
            if ((c & 32) != 0) {
                type |= CONST_MASK;
            }
            types[arrayIndex] |= (toUnsignedLong(type) << (32 - arrayValueOffset));
            typeIndex++;
        }
        this.argTypes = types;
        this.sigArgCount = typeCount;
        this.comparisonOperator = sigArgCount == 2 ? ComparisonOperator.of(name) : null;
        this.isCast = "cast".equals(name);
        this.isEquality = scalarLowering != null && comparisonOperator == ComparisonOperator.EQUAL;
        this.isRowCount = sigArgCount == 0 && factory.isGroupBy() && factory.isNonNullRowCount();
        final FunctionFactory variant = factory.getPolicyVariant();
        this.policyVariant = variant == factory ? this : new FunctionFactoryDescriptor(variant, isListed);
    }

    public static short getArgTypeTag(char c) {
        return switch (c | 32) {
            case 'a' -> ColumnType.CHAR;
            case 'b' -> ColumnType.BYTE;
            case 'c' -> ColumnType.CURSOR;
            case 'd' -> ColumnType.DOUBLE;
            case 'e' -> ColumnType.SHORT;
            case 'f' -> ColumnType.FLOAT;
            case 'g' -> ColumnType.GEOHASH;
            case 'h' -> ColumnType.LONG256;
            case 'i' -> ColumnType.INT;
            case 'j' -> ColumnType.LONG128;
            case 'k' -> ColumnType.SYMBOL;
            case 'l' -> ColumnType.LONG;
            case 'm' -> ColumnType.DATE;
            case 'n' -> ColumnType.TIMESTAMP;
            case 'o' -> ColumnType.NULL;
            case 'p' -> ColumnType.REGCLASS;
            case 'q' -> ColumnType.REGPROCEDURE;
            case 'r' -> ColumnType.RECORD;
            case 's' -> ColumnType.STRING;
            case 't' -> ColumnType.BOOLEAN;
            case 'u' -> ColumnType.BINARY;
            case 'v' -> ColumnType.VAR_ARG;
            case 'w' -> ColumnType.ARRAY_STRING;
            case 'x' -> ColumnType.IPv4;
            case 'z' -> ColumnType.UUID;
            case 'ø' -> ColumnType.VARCHAR;
            case 'δ' -> ColumnType.INTERVAL;
            case 'ξ' -> ColumnType.DECIMAL;
            default -> -1;
        };
    }

    public static boolean isArray(int mask) {
        return (mask & ARRAY_MASK) != 0;
    }

    public static boolean isConstant(int mask) {
        return (mask & CONST_MASK) != 0;
    }

    public static String replaceSignatureName(String name, String signature) throws SqlException {
        int openParenIndex = validateSignatureAndGetNameSeparator(signature);
        StringSink signatureBuilder = Misc.getThreadLocalSink();
        signatureBuilder.put(name);
        signatureBuilder.put(signature, openParenIndex, signature.length());
        return signatureBuilder.toString();
    }

    public static String replaceSignatureNameAndSwapArgs(String name, String signature) throws SqlException {
        int openParenIndex = validateSignatureAndGetNameSeparator(signature);
        StringSink signatureBuilder = Misc.getThreadLocalSink();
        signatureBuilder.put(name);
        signatureBuilder.put('(');
        boolean bracket = false;
        for (int i = signature.length() - 2; i > openParenIndex; i--) {
            char curr = signature.charAt(i);
            if (curr == '[') {
                bracket = true;
            } else if (curr != ']') {
                signatureBuilder.put(curr);
                if (bracket) {
                    signatureBuilder.put("[]");
                    bracket = false;
                }
            }
        }
        if (bracket) {
            signatureBuilder.put("[]");
        }
        signatureBuilder.put(')');
        return signatureBuilder.toString();
    }

    public static int toType(int typeWithFlags) {
        return typeWithFlags & TYPE_MASK;
    }

    public static short toTypeTag(int typeWithFlags) {
        return (short) (typeWithFlags & TYPE_MASK);
    }

    public static StringSink translateSignature(CharSequence funcName, String signature, StringSink sink) {
        int openParenIndex;
        try {
            openParenIndex = validateSignatureAndGetNameSeparator(signature);
        } catch (SqlException err) {
            throw new IllegalArgumentException("offending: '" + signature + "', reason: " + err.getMessage());
        }
        sink.put(funcName).put('(');
        for (int i = openParenIndex + 1, n = signature.length() - 1; i < n; i++) {
            char c = signature.charAt(i);
            String type = typeNameMap.get(c | 32);
            if (type == null) {
                throw new IllegalArgumentException("offending: '" + c + '\'');
            }
            if (c != '[') {
                if (Character.isLowerCase(c)) {
                    sink.put("const ");
                }
            } else {
                if (i < 3 || i + 2 > n || signature.charAt(i + 1) != ']') {
                    throw new IllegalArgumentException("offending array: '" + c + '\'');
                }
                sink.clear(sink.length() - 2); // remove the preceding comma
                i++; // skip closing bracket
            }
            sink.put(type);
            if (i + 1 < n) {
                sink.put(", ");
            }
        }
        sink.put(')');
        return sink;
    }

    public static int validateSignatureAndGetNameSeparator(String sig) throws SqlException {
        if (sig == null) {
            throw SqlException.$(0, "NULL signature");
        }

        int openParenIndex = sig.indexOf('(');
        if (openParenIndex == -1) {
            throw SqlException.$(0, "open brace expected");
        }

        if (openParenIndex == 0) {
            throw SqlException.$(0, "empty function name");
        }

        if (sig.charAt(sig.length() - 1) != ')') {
            throw SqlException.$(0, "close brace expected");
        }

        int c = sig.charAt(0);
        if (c >= '0' && c <= '9') {
            throw SqlException.$(0, "name must not start with digit");
        }

        for (int i = 0; i < openParenIndex; i++) {
            char cc = sig.charAt(i);
            if (FunctionFactoryCache.invalidFunctionNameChars.contains(cc)) {
                throw SqlException.position(0).put("invalid character: ").put(cc);
            }
        }

        if (FunctionFactoryCache.invalidFunctionNames.keyIndex(sig, 0, openParenIndex) < 0) {
            throw SqlException.position(0).put("invalid function name character: ").put(sig);
        }
        return openParenIndex;
    }

    /**
     * The type tag the signature declares at the given position, without its array and constant flags.
     */
    public short getArgType(int index) {
        return toTypeTag(getArgTypeWithFlags(index));
    }

    public int getArgTypeWithFlags(int index) {
        int arrayIndex = index / 2;
        long mask = argTypes[arrayIndex];
        return (int) (mask >>> (32 - (index % 2) * 32));
    }

    public FunctionFactoryDescriptor getCommutedEquality() {
        return commutedEquality;
    }

    /**
     * The binary comparison the overload computes, {@code =}, {@code !=}, {@code <}, {@code <=}, {@code >} or
     * {@code >=}, which the function list registers under its operator, the aliases the cache derives from a
     * comparison included; null for any other overload.
     */
    public ComparisonOperator getComparisonOperator() {
        return comparisonOperator;
    }

    void setCommutedEquality(FunctionFactoryDescriptor descriptor) {
        commutedEquality = descriptor;
        if (policyVariant != this) {
            policyVariant.commutedEquality = descriptor.policyVariant;
        }
    }

    /**
     * What the aggregate returns over no rows, as the factory's own class declares it; UNKNOWN for a function that
     * is not an aggregate.
     */
    public FunctionFactory.EmptyInputResult getEmptyInputResult() {
        return emptyInputResult;
    }

    public FunctionFactory getFactory() {
        return factory;
    }

    public FunctionFactory getImplementation() {
        return implementation;
    }

    public String getName() {
        return name;
    }

    /**
     * How the value of the aggregate depends on the order of its input rows; NONE for a function that is not an
     * aggregate.
     */
    public FunctionFactory.OrderDependence getOrderDependence() {
        return orderDependence;
    }

    /**
     * The built-in aggregate family declared by the concrete factory, or null when it declares none.
     */
    public @Nullable AggregateLowering.Family getAggregateLowering() {
        return aggregateLowering;
    }

    /**
     * The overload a call an EXPIRE ROWS policy states binds instead of this one, see
     * {@link FunctionFactory#getPolicyVariant}; this overload itself when its factory has no policy variant.
     */
    public FunctionFactoryDescriptor getPolicyVariant() {
        return policyVariant;
    }

    /**
     * The operation the concrete factory declares, or null when it has no batch lowering of its own.
     */
    public @Nullable ScalarLowering.Operation getScalarLowering() {
        return scalarLowering;
    }

    /**
     * The window family the concrete factory declares, or null when the batch engine has no kernel for it yet.
     */
    public @Nullable WindowLowering.Family getWindowLowering() {
        return windowLowering;
    }

    public int getSigArgCount() {
        return sigArgCount;
    }

    public boolean isAnd() {
        return isAnd;
    }

    /**
     * Whether the aggregate reads its argument for every row it aggregates, as the factory's own class declares it;
     * false for a function that is not an aggregate.
     */
    public boolean isArgumentReadForEveryRow() {
        return isArgumentReadForEveryRow;
    }

    public boolean isArrayElementWiseScalar() {
        return isArrayElementWiseScalar;
    }

    public boolean isCase() {
        return isCase;
    }

    /**
     * Whether the overload is a cast, which the function list registers under {@code cast}: the call converts its
     * first argument to the type its second names.
     */
    public boolean isCast() {
        return isCast;
    }

    public boolean isEquality() {
        return isEquality;
    }

    public boolean isIntrinsic() {
        return isIntrinsic;
    }

    /**
     * Whether a function list file orders this factory, or the factory a negating or argument-swapping alias derives
     * from, so that {@link OverloadResolver} keeps the list order on a tie with it instead of comparing the arguments.
     */
    public boolean isListed() {
        return isListed;
    }

    public boolean isNegated() {
        return isNegated;
    }

    public boolean isSwapped() {
        return isSwapped;
    }

    public boolean isNot() {
        return isNot;
    }

    public boolean isOr() {
        return isOr;
    }

    /**
     * Whether the overload counts every row of its group: it takes no argument and its factory counts the rows whose
     * arguments are not NULL, see {@link FunctionFactory#isNonNullRowCount()}.
     */
    public boolean isRowCount() {
        return isRowCount;
    }

    public boolean isSwitch() {
        return isSwitch;
    }

    private static long toUnsignedLong(int type) {
        return ((long) type) & 0xffffffffL;
    }

    static {
        typeNameMap.put('a', "char");
        typeNameMap.put('b', "byte");
        typeNameMap.put('c', "cursor");
        typeNameMap.put('d', "double");
        typeNameMap.put('e', "short");
        typeNameMap.put('f', "float");
        typeNameMap.put('g', "geohash");
        typeNameMap.put('h', "long256");
        typeNameMap.put('i', "int");
        typeNameMap.put('j', "long128");
        typeNameMap.put('k', "symbol");
        typeNameMap.put('l', "long");
        typeNameMap.put('m', "date");
        typeNameMap.put('n', "timestamp");
        typeNameMap.put('o', "null");
        typeNameMap.put('p', "reg_class");
        typeNameMap.put('q', "reg_procedure");
        typeNameMap.put('r', "record");
        typeNameMap.put('s', "string");
        typeNameMap.put('t', "boolean");
        typeNameMap.put('u', "binary");
        typeNameMap.put('v', "var_arg");
        typeNameMap.put('w', "array_string");
        typeNameMap.put('x', "ipv4");
        typeNameMap.put('z', "uuid");
        typeNameMap.put('ø', "varchar");
        typeNameMap.put('δ', "interval");
        typeNameMap.put('ξ', "decimal");
        typeNameMap.put('[' | 32, "[]");
    }
}
