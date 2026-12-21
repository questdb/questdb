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
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * Selects the overload a call binds to from argument type descriptors alone; it never builds or evaluates a function.
 */
final class OverloadResolver {
    /**
     * The argument is the CHAR type constant of {@code cast(x as char)}.
     */
    static final int ARG_CHAR_TYPE = 2;
    /**
     * The argument is a compile-time constant.
     */
    static final int ARG_CONSTANT = 1;
    /**
     * The argument is a DOUBLE constant that SQL reads as an exact number: a literal spelled as a plain decimal
     * number, such as {@code 0.05}, or a fold of exact numbers with {@code +}, {@code -} and {@code *}. It also matches
     * a DECIMAL parameter, which reads the exact value.
     */
    static final int ARG_EXACT_NUMBER = 32;
    /**
     * The argument is a constant STRING or VARCHAR whose text an implicit cast to CHAR rejects: more than one
     * character.
     */
    static final int ARG_MULTI_CHAR = 4;
    /**
     * The argument is a NULL CHAR constant that {@code <}, {@code <=}, {@code >} or {@code >=} orders against NULL
     * or CHAR. STRING ordering reads NULL <= NULL as true, CHAR ordering never holds for NULL, so the constant keeps
     * the CHAR semantics that a CHAR column gets.
     */
    static final int ARG_NULL_CHAR_ORDERED = 16;
    static final int ARG_UNTYPED_EMPTY_ARRAY = 8;
    // The distance of an exact number to a DECIMAL parameter: greater than the distances of all the arguments of any
    // other conversion together, so an overload that reads the number as a DOUBLE wins whenever it applies and the
    // number reads as a DECIMAL only to meet a DECIMAL operand.
    private static final int EXACT_NUMBER_DISTANCE = 1_000;
    private static final int MATCH_EXACT_MATCH = 3;
    private static final int MATCH_FUZZY_MATCH = 1;
    // order of values matters here, partial match must have greater value than fuzzy match
    private static final int MATCH_NO_MATCH = 0;
    private static final int MATCH_PARTIAL_MATCH = 2;

    private OverloadResolver() {
    }

    /**
     * Breaks a tie between two equally good overloads that no function list orders, so the result never depends on
     * the order the classes were found in. The overload that converts the first argument where the two differ less
     * wins, which keeps the type of the leading arguments: {@code arg_max(LONG, LONG)} returns LONG and
     * {@code generate_series(DATE, $1, LONG)} returns timestamps. An untyped NULL argument has no type to keep, so it
     * decides only when the typed arguments tie, and the result does not depend on where it stands:
     * {@code NULL >= c} and {@code c <= NULL} bind to the same overload. When the conversions are the same, an untyped
     * NULL argument prefers a parameter type that can hold NULL.
     */
    // The difference between the two distances of the first argument where they differ, of the untyped NULL arguments
    // or of the others, or 0 when they all match.
    private static int firstDistanceDifference(IntList distances, IntList candidateDistances, IntList argTypes, int n, boolean isNull) {
        for (int i = 0; i < n; i++) {
            if ((ColumnType.tagOf(argTypes.getQuick(i)) == ColumnType.NULL) == isNull) {
                final int difference = distances.getQuick(i) - candidateDistances.getQuick(i);
                if (difference != 0) {
                    return difference;
                }
            }
        }
        return 0;
    }

    private static boolean isPreferredOnTie(
            FunctionFactoryDescriptor descriptor,
            IntList distances,
            FunctionFactoryDescriptor candidate,
            IntList candidateDistances,
            IntList argTypes
    ) {
        if (descriptor.isListed() || candidate.isListed()) {
            return false;
        }
        final int n = Math.min(distances.size(), candidateDistances.size());
        final int typedDifference = firstDistanceDifference(distances, candidateDistances, argTypes, n, false);
        if (typedDifference != 0) {
            return typedDifference < 0;
        }
        final int nullDifference = firstDistanceDifference(distances, candidateDistances, argTypes, n, true);
        if (nullDifference != 0) {
            return nullDifference < 0;
        }
        for (int i = 0; i < n; i++) {
            if (ColumnType.tagOf(argTypes.getQuick(i)) == ColumnType.NULL) {
                final boolean hasNoNull = ColumnType.isNoNullSentinelFixedType(
                        FunctionFactoryDescriptor.toTypeTag(descriptor.getArgTypeWithFlags(i)));
                final boolean candidateHasNoNull = ColumnType.isNoNullSentinelFixedType(
                        FunctionFactoryDescriptor.toTypeTag(candidate.getArgTypeWithFlags(i)));
                if (hasNoNull != candidateHasNoNull) {
                    return candidateHasNoNull;
                }
            }
        }
        return false;
    }

    private static int mergeWithExactMatch(int match) {
        return match == MATCH_NO_MATCH ? MATCH_EXACT_MATCH
                : match == MATCH_FUZZY_MATCH ? MATCH_PARTIAL_MATCH
                  : match;
    }

    /**
     * Returns the overload the call binds to, or null when no signature accepts the arguments.
     *
     * @param argTypes   the argument types, UNDEFINED for an untyped bind variable
     * @param argTraits  the {@code ARG_*} bits of each argument
     * @param distancesA scratch for the per-argument conversion distances of one overload
     * @param distancesB scratch for the per-argument conversion distances of another overload
     */
    static FunctionFactoryDescriptor resolve(
            ObjList<FunctionFactoryDescriptor> overloads,
            IntList argTypes,
            IntList argTraits,
            boolean isCast,
            boolean isWindowContext,
            IntList distancesA,
            IntList distancesB
    ) {
        final int argCount = argTypes.size();
        boolean hasLong256Argument = false;
        for (int i = 0; i < argCount; i++) {
            hasLong256Argument |= ColumnType.tagOf(argTypes.getQuick(i)) == ColumnType.LONG256;
        }
        IntList distances = distancesA;
        IntList candidateDistances = distancesB;
        FunctionFactoryDescriptor candidate = null;
        boolean candidateSigVarArg = true;
        int candidateSigArgTypeScore = -1;
        int bestMatch = MATCH_NO_MATCH;

        for (int i = 0, n = overloads.size(); i < n; i++) {
            final FunctionFactoryDescriptor descriptor = overloads.getQuick(i);
            final FunctionFactory factory = descriptor.getFactory();
            int sigArgCount = descriptor.getSigArgCount();
            final boolean sigVarArg = sigArgCount > 0
                    && FunctionFactoryDescriptor.toTypeTag(descriptor.getArgTypeWithFlags(sigArgCount - 1)) == ColumnType.VAR_ARG;
            if (sigVarArg) {
                sigArgCount--;
            }

            // this is no-arg function, match right away
            if (argCount == 0 && sigArgCount == 0) {
                if (factory.isWindow() == isWindowContext || n == 1) {
                    return descriptor;
                }
                continue;
            }

            // Resolves ambiguity between variadic functions (e.g. InSymbolFunctionFactory "in(KV)") and array
            // functions (e.g. InSymbolVarcharArrayFunctionFactory "in(KØ[])") when bind variables have undefined
            // types: for "symbol_col IN ($1)" the variadic version would otherwise match exactly, while the single
            // undefined argument should match "in(KØ[])". The factory decides whether all-undefined variadic
            // arguments still select it.
            if (sigVarArg && argCount != sigArgCount) {
                if (argCount < sigArgCount) {
                    continue;
                }
                boolean variadicTypeAreAllUndefinedVariables = true;
                for (int argIdx = sigArgCount; argIdx < argCount; argIdx++) {
                    if (argTypes.getQuick(argIdx) != ColumnType.UNDEFINED) {
                        variadicTypeAreAllUndefinedVariables = false;
                        break;
                    }
                }
                if (variadicTypeAreAllUndefinedVariables && !factory.variadicTypeSupportUndefinedBindVariables(argCount)) {
                    continue;
                }
            }

            if (sigArgCount == argCount || (sigVarArg && argCount >= sigArgCount)) {
                int match = sigArgCount == 0 ? MATCH_EXACT_MATCH : MATCH_NO_MATCH;
                int sigArgTypeScore = 0;
                distances.setAll(sigArgCount, 0);
                for (int argIdx = 0; argIdx < sigArgCount; argIdx++) {
                    final int argTraitBits = argTraits.getQuick(argIdx);
                    final boolean isArgConstant = (argTraitBits & ARG_CONSTANT) != 0;
                    final int sigArgTypeWithFlags = descriptor.getArgTypeWithFlags(argIdx);

                    if (FunctionFactoryDescriptor.isConstant(sigArgTypeWithFlags) && !isArgConstant) {
                        match = MATCH_NO_MATCH;
                        break;
                    }

                    final int argType = argTypes.getQuick(argIdx);
                    final short argTypeTag = ColumnType.tagOf(argType);
                    final short sigArgTypeTag = FunctionFactoryDescriptor.toTypeTag(sigArgTypeWithFlags);

                    final boolean sigIsArray = FunctionFactoryDescriptor.isArray(sigArgTypeWithFlags);
                    final boolean argIsArray = argTypeTag == ColumnType.ARRAY;
                    final boolean argIsStringArray = argTypeTag == ColumnType.ARRAY_STRING;
                    final boolean sigIsStringArray = sigArgTypeTag == ColumnType.ARRAY_STRING;
                    if (sigIsArray != argIsArray || sigIsStringArray != argIsStringArray) {
                        if (argType != ColumnType.UNDEFINED) {
                            match = MATCH_NO_MATCH;
                            break;
                        }
                    }
                    if (argIsStringArray) { // given the above checks, implies that sigIsStringArray is also true
                        match = mergeWithExactMatch(match);
                        continue;
                    }
                    if (argIsArray) { // given the above checks, implies that sigIsArray is also true
                        if (sigArgTypeTag == ColumnType.decodeArrayElementType(argType)
                                || (sigArgTypeTag == ColumnType.DOUBLE && (argTraitBits & ARG_UNTYPED_EMPTY_ARRAY) != 0)) {
                            match = mergeWithExactMatch(match);
                            continue;
                        }
                        match = MATCH_NO_MATCH;
                        break;
                    }

                    if (sigArgTypeTag == argTypeTag ||
                            (argTypeTag == ColumnType.CHAR &&              // 'a' could also be a string literal, so it should count as proper match
                                    sigArgTypeTag == ColumnType.STRING &&  // for both string and char, otherwise ? > 'a' matches char function even though
                                    factory.supportImplicitCastCharToStr() &&
                                    isArgConstant && // bind variable parameter might be a string and throw error during execution.
                                    (argTraitBits & (ARG_CHAR_TYPE | ARG_NULL_CHAR_ORDERED)) == 0) ||   // Ignore type constant to keep cast(X as char) working
                            (sigArgTypeTag == ColumnType.GEOHASH && ColumnType.isGeoHash(argType)) ||
                            (sigArgTypeTag == ColumnType.DECIMAL && ColumnType.isDecimal(argType))) {
                        match = mergeWithExactMatch(match);
                        continue;
                    }

                    boolean overloadPossible = false;
                    // The output of cast(), always its 2nd argument, must be the exact type the user specified,
                    // so it never takes an overload; every other argument may be implicitly cast.
                    if (argIdx != 1 || !isCast) {
                        int overloadDistance = ColumnType.overloadDistance(argTypeTag, sigArgTypeTag); // NULL to any is 0

                        if ((argTypeTag == ColumnType.STRING || argTypeTag == ColumnType.VARCHAR) && sigArgTypeTag == ColumnType.CHAR) {
                            if (isArgConstant) {
                                // string longer than 1 char can't be cast to char implicitly
                                if ((argTraitBits & ARG_MULTI_CHAR) != 0) {
                                    overloadDistance = ColumnType.OVERLOAD_NONE;
                                }
                            } else {
                                // prefer CHAR -> STRING to STRING -> CHAR conversion
                                overloadDistance = 2 * overloadDistance;
                            }
                        } else if (argTypeTag == ColumnType.CHAR && sigArgTypeTag == ColumnType.STRING && !factory.supportImplicitCastCharToStr()) {
                            overloadDistance = ColumnType.OVERLOAD_NONE;
                        } else if (sigArgTypeTag == ColumnType.DECIMAL && (argTraitBits & ARG_EXACT_NUMBER) != 0) {
                            overloadDistance = EXACT_NUMBER_DISTANCE;
                        } else if (sigArgTypeTag == ColumnType.LONG256 && argTypeTag != ColumnType.NULL && !hasLong256Argument) {
                            // An integer widens to LONG256 only to meet a LONG256 operand: byte = 'abc'
                            // must keep binding to =(BB), not to =(HS).
                            overloadDistance = ColumnType.OVERLOAD_NONE;
                        }

                        sigArgTypeScore += overloadDistance;
                        distances.setQuick(argIdx, overloadDistance);
                        overloadPossible = overloadDistance != ColumnType.OVERLOAD_NONE;
                        overloadPossible |= argType == ColumnType.UNDEFINED;
                    }
                    if (overloadPossible) {
                        switch (match) {
                            case MATCH_NO_MATCH:
                                match = argTypeTag == ColumnType.NULL ? MATCH_PARTIAL_MATCH : MATCH_FUZZY_MATCH;
                                break;
                            case MATCH_EXACT_MATCH:
                                match = MATCH_PARTIAL_MATCH;
                                break;
                            default:
                                break;
                        }
                    } else {
                        match = MATCH_NO_MATCH;
                        break;
                    }
                }

                if (match == MATCH_NO_MATCH) {
                    continue;
                }

                if (isWindowContext != factory.isWindow()) {
                    match = MATCH_FUZZY_MATCH;
                    sigArgTypeScore += 20;
                } else if (factory.isWindow()) { // make windowFunction high priority when isWindowContext
                    sigArgTypeScore -= 20;
                }

                if (match == MATCH_EXACT_MATCH || match >= bestMatch) {
                    // when match is the same, prefer non-var-arg functions
                    if (match == bestMatch && sigVarArg && !candidateSigVarArg) {
                        continue;
                    }

                    if (match != MATCH_EXACT_MATCH) {
                        if (candidateSigArgTypeScore > sigArgTypeScore || bestMatch < match
                                || (candidateSigArgTypeScore == sigArgTypeScore
                                && isPreferredOnTie(descriptor, distances, candidate, candidateDistances, argTypes))) {
                            candidate = descriptor;
                            candidateSigVarArg = sigVarArg;
                            candidateSigArgTypeScore = sigArgTypeScore;
                            final IntList swap = candidateDistances;
                            candidateDistances = distances;
                            distances = swap;
                        }
                        bestMatch = match;
                    } else {
                        candidate = descriptor;
                        candidateSigVarArg = sigVarArg;
                        bestMatch = match;
                        if (isWindowContext == factory.isWindow()) {
                            break;
                        }
                    }
                }
            }
        }
        return candidate;
    }

}
