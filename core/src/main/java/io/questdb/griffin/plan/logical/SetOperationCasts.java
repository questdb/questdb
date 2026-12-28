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

package io.questdb.griffin.plan.logical;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.SqlException;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;

import static io.questdb.cairo.ColumnType.*;

/**
 * The column types UNION, EXCEPT and INTERSECT combine their branches to, and the casts a branch takes to them; the
 * binder types set operations by these rules and records the casts on the plan, which the generator casts the
 * branches by.
 */
public final class SetOperationCasts {
    private SetOperationCasts() {
    }

    /**
     * The type the set operation's branches cast column {@code index} to when the operation casts its branches,
     * {@code isCastRequired}, see {@link #isCastRequired}, else the left branch's type. A branch column that
     * {@link #isSymbolColumn reads as SYMBOL} widens as SYMBOL, so the type does not depend on where the column's
     * UNION chain restores SYMBOL. It leaves out the SYMBOL type the binder restores on a UNION column both branches
     * read as SYMBOL.
     */
    public static int getCastType(SetOperationPlan plan, int index, boolean isCastRequired) throws SqlException {
        if (!isCastRequired) {
            return plan.getLeft().getOutput().getColumnType(index);
        }
        return getUnionCastType(getWideningType(plan.getLeft(), index), getWideningType(plan.getRight(), index));
    }

    public static int getUnionCastType(int typeA, int typeB) throws SqlException {
        short tagA = tagOf(typeA);
        short tagB = tagOf(typeB);

        final boolean isLeftArray = tagA == ARRAY;
        final boolean isRightArray = tagB == ARRAY;
        if (isLeftArray && isRightArray) {
            short elementTypeA = decodeArrayElementType(typeA);
            if (elementTypeA != decodeArrayElementType(typeB)) {
                return VARCHAR;
            }
            int dimsA = decodeWeakArrayDimensionality(typeA);
            int dimsB = decodeWeakArrayDimensionality(typeB);
            if (dimsA == -1 || dimsB == -1) {
                throw SqlException.$(0, "array bind variables are not supported in UNION queries");
            }
            return encodeArrayType(elementTypeA, Math.max(dimsA, dimsB));
        } else if (isLeftArray) {
            if (tagB == DOUBLE) {
                // if B is scalar then we coarse it to array of the same dimensionality as A is
                return typeA;
            }
            return (tagB == STRING) ? STRING : VARCHAR;
        } else if (isRightArray) {
            if (tagA == DOUBLE) {
                return typeB;
            }
            return (tagA == STRING ? STRING : VARCHAR);
        }

        int geoBitsA = getGeoHashBits(typeA);
        int geoBitsB = getGeoHashBits(typeB);
        boolean isGeoHashA = ColumnType.isGeoHash(typeA);
        boolean isGeoHashB = ColumnType.isGeoHash(typeB);
        if (isGeoHashA != isGeoHashB) {
            // One type is geohash, the other isn't. Since a stringy type can be parsed
            // into geohash, output geohash when the other type is stringy. If not,
            // cast both types to string.
            return isStringyType(typeA) ? typeB
                    : isStringyType(typeB) ? typeA
                      : STRING;
        }
        if (isGeoHashA) {
            // Both types are geohash, resolve to the one with fewer geohash bits.
            return geoBitsA < geoBitsB ? typeA : typeB;
        }

        boolean isDecimalA = ColumnType.isDecimalType(tagA);
        boolean isDecimalB = ColumnType.isDecimalType(tagB);
        if (isDecimalA || isDecimalB) {
            int a = DecimalUtil.getTypePrecisionScale(typeA);
            int b = DecimalUtil.getTypePrecisionScale(typeB);
            if (a != 0 && b != 0) {
                // Both types are decimal/implicitly castable to decimal.
                int precisionA = Numbers.decodeLowShort(a);
                int scaleA = Numbers.decodeHighShort(a);
                int precisionB = Numbers.decodeLowShort(b);
                int scaleB = Numbers.decodeHighShort(b);
                final int scale = Math.max(scaleA, scaleB);
                final int precision = Math.min(Math.max(precisionA - scaleA, precisionB - scaleB) + scale, Decimals.MAX_PRECISION);
                return ColumnType.getDecimalType(precision, scale);
            }
            // We also support casting between decimal and stringy types.
            return isStringyType(typeA) ? typeB :
                    isStringyType(typeB) ? typeA :
                    ColumnType.STRING; // Fallback should be supported by any type
        }

        if (tagA == INTERVAL || tagB == INTERVAL) {
            if (tagA == INTERVAL && tagB == INTERVAL) {
                return Math.max(typeA, typeB);
            }
            if (tagA == INTERVAL && tagB == NULL) {
                return typeA;
            }
            if (tagB == INTERVAL && tagA == NULL) {
                return typeB;
            }
        }

        // Neither type is array, geohash, or decimal; resolve directly via commonWideningType.
        int result = commonWideningType(tagA, tagB);

        //  indicate at least one of typeA or typeB is timestamp(timestamp_ns) type
        if (result == TIMESTAMP) {
            if (isTimestamp(typeA) && isTimestamp(typeB)) {
                return getHigherPrecisionTimestampType(typeA, typeB);
            } else if (isTimestamp(typeA)) {
                return typeA;
            } else {
                return typeB;
            }
        }
        return result;
    }

    /**
     * True when the set operation casts its branches: they differ in a column's type, or a UNION reads a SYMBOL
     * column, see {@link #recordCasts}.
     */
    public static boolean isCastRequired(SetOperationPlan plan) {
        final OutputSchema left = plan.getLeft().getOutput();
        final OutputSchema right = plan.getRight().getOutput();
        for (int i = 0, n = left.getColumnCount(); i < n; i++) {
            final int type = left.getColumnType(i);
            if (type != right.getColumnType(i) || plan.getOperation().isUnion() && ColumnType.isSymbol(type)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the branch reads column {@code index} as SYMBOL: the column is SYMBOL, or the branch is a UNION that
     * continues into the next UNION of its chain and carries as STRING a column all its branches read as SYMBOL,
     * under any projections that pass the column through unchanged.
     */
    public static boolean isSymbolColumn(LogicalPlan branch, int index) {
        if (ColumnType.isSymbol(branch.getOutput().getColumnType(index))) {
            return true;
        }
        LogicalPlan plan = branch;
        int columnId = branch.getOutput().getColumnId(index);
        while (plan instanceof ProjectPlan project) {
            final ColumnExpression passed = LogicalPlans.passedColumn(project, columnId);
            if (passed == null || passed.isCast()) {
                return false;
            }
            columnId = passed.getColumnId();
            plan = project.getChild();
        }
        return plan instanceof SetOperationPlan operation && !operation.isSymbolRestorationRequired()
                && operation.getSymbolColumns().contains(operation.getOutput().getColumnIndexById(columnId));
    }

    /**
     * Records on the plan, from its branches, whether it casts them, see {@link #isCastRequired}, and the type it casts
     * each column to, see {@link #getCastType}. The binder records them, and so does each pass that changes the branch
     * columns.
     */
    public static void recordCasts(SetOperationPlan plan) throws SqlException {
        final boolean isCastRequired = isCastRequired(plan);
        plan.setCastRequired(isCastRequired);
        final IntList castTypes = plan.getCastTypes();
        castTypes.clear();
        for (int i = 0, n = plan.getLeft().getOutput().getColumnCount(); i < n; i++) {
            castTypes.add(getCastType(plan, i, isCastRequired));
        }
    }

    /**
     * Rejects a branch column type that the set operation cannot cast to the column's output type.
     */
    public static void validateCast(int fromType, int toType, CharSequence column, int position) throws SqlException {
        int fromTag = tagOf(fromType);
        if (fromTag == VARCHAR_SLICE) {
            fromTag = VARCHAR;
        }
        if (fromTag == NULL) {
            return;
        }
        final int toTag = tagOf(toType);
        if (toTag == ARRAY) {
            if (decodeWeakArrayDimensionality(toType) == -1) {
                throw SqlException.$(position, "cast to array bind variable type is not supported [column=").put(column).put(']');
            }
            if (fromTag == ARRAY && decodeWeakArrayDimensionality(fromType) > decodeWeakArrayDimensionality(toType)) {
                throw SqlException.$(position, "array cast to lower dimensionality is not supported [column=").put(column).put(']');
            }
        }
        if (!isSupportedCast(fromTag, fromType, toTag, toType)) {
            throw SqlException.unsupportedCast(position, column, fromType, toType);
        }
    }

    private static int getWideningType(LogicalPlan branch, int index) {
        return isSymbolColumn(branch, index) ? SYMBOL : branch.getOutput().getColumnType(index);
    }

    private static boolean isSupportedCast(int fromTag, int fromType, int toTag, int toType) {
        return switch (toTag) {
            case BOOLEAN, BYTE, CHAR, IPv4, DATE, UUID, LONG128, LONG256, BINARY -> fromTag == toTag;
            case SHORT -> fromTag == BYTE || fromTag == CHAR || fromTag == SHORT;
            case INT -> fromTag == BYTE || fromTag == SHORT || fromTag == CHAR || fromTag == INT;
            case LONG -> fromTag == BYTE || fromTag == SHORT || fromTag == CHAR || fromTag == INT || fromTag == LONG;
            case FLOAT -> fromTag == BYTE || fromTag == SHORT || fromTag == INT || fromTag == LONG || fromTag == FLOAT;
            case DOUBLE ->
                    fromTag == BYTE || fromTag == SHORT || fromTag == INT || fromTag == LONG || fromTag == FLOAT || fromTag == DOUBLE;
            case TIMESTAMP -> fromTag == DATE || fromTag == TIMESTAMP;
            case INTERVAL -> fromTag == INTERVAL
                    && (fromType == toType || fromType == INTERVAL_TIMESTAMP_MICRO && toType == INTERVAL_TIMESTAMP_NANO);
            case ARRAY -> decodeArrayElementType(toType) == DOUBLE
                    && decodeWeakArrayDimensionality(toType) != -1
                    && (fromTag == ARRAY
                    && decodeArrayElementType(fromType) == DOUBLE
                    && decodeWeakArrayDimensionality(fromType) != -1
                    && decodeWeakArrayDimensionality(fromType) <= decodeWeakArrayDimensionality(toType)
                    || fromTag == BYTE || fromTag == SHORT || fromTag == INT
                    || fromTag == LONG || fromTag == FLOAT || fromTag == DOUBLE);
            case STRING, VARCHAR -> switch (fromTag) {
                case BOOLEAN, CHAR, STRING, VARCHAR,
                     BYTE, SHORT, INT, LONG, DATE, TIMESTAMP, FLOAT, DOUBLE,
                     UUID, IPv4, SYMBOL, LONG256,
                     GEOBYTE, GEOSHORT, GEOINT, GEOLONG,
                     DECIMAL8, DECIMAL16, DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256,
                     INTERVAL -> true;
                case ARRAY -> decodeArrayElementType(fromType) == DOUBLE;
                default -> false;
            };
            case GEOBYTE, GEOSHORT, GEOINT, GEOLONG -> fromTag == STRING
                    || fromTag == VARCHAR
                    || ColumnType.isGeoHash(fromType) && getGeoHashBits(fromType) >= getGeoHashBits(toType);
            case DECIMAL8, DECIMAL16, DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256 -> ColumnType.isDecimalType(fromTag)
                    || fromTag == BYTE || fromTag == SHORT || fromTag == INT || fromTag == LONG || fromTag == STRING || fromTag == VARCHAR;
            default -> false;
        };
    }
}
