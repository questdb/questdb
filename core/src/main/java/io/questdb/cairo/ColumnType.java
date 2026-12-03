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

package io.questdb.cairo;

import io.questdb.cairo.sql.Record;
import io.questdb.std.Chars;
import io.questdb.std.Decimals;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.LowerCaseAsciiCharSequenceIntHashMap;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

// ColumnType layout - 32bit
//
// | Handling bit | Extra type information | Timestamp Flag | GeoHash Flag | Extra type information | Type discriminant (tag) |
// +--------------+------------------------+----------------+--------------+------------------------+-------------------------+
// |    1 bit     |        13 bits         |     1 bit      |    1 bit     |         8 bits         |         8 bits          |
// +--------------+------------------------+----------------+--------------+------------------------+-------------------------+
//
// Handling bit:
//   Skip column use case:
//       The top bit is set for columns that should be skipped.
//       I.e. `if (columnType < 0) { skip }`.
//   PG Wire Format use case:
//       Reserved for bit-shifting operations as part of `PGOids` to
//       determine if a PG Wire column should be handled as text or binary.
//       Also see `bindSelectColumnFormats` and `bindVariableTypes` in
//       `PGConnectionContext`.

/**
 * Column types as numeric (integer) values
 */
public final class ColumnType {
    public static final int ARRAY_NDIMS_LIMIT = 32; // inclusive
    public static final String[] ARRAY_DIM_SUFFIX = new String[ARRAY_NDIMS_LIMIT + 1];
    public static final int GEOBYTE_MAX_BITS = 7;
    // geohash bits <-> backing primitive types bit boundaries
    public static final int GEOBYTE_MIN_BITS = 1;
    public static final int GEOINT_MAX_BITS = 31;
    public static final int GEOINT_MIN_BITS = 16;
    public static final int GEOLONG_MAX_BITS = 60;
    public static final int GEOLONG_MIN_BITS = 32;
    public static final int GEOSHORT_MAX_BITS = 15;
    public static final int GEOSHORT_MIN_BITS = 8;
    public static final int LEGACY_VAR_SIZE_AUX_SHL = 3;
    public static final int MIGRATION_VERSION = 430;
    public static final short OVERLOAD_FULL = -1; // akin to no distance
    public static final short OVERLOAD_NONE = 10000; // akin to infinite distance
    // what nameOf answers for a type that has no name: a deleted column's type, an encoding
    // nothing produces, a pseudo tag without a name
    public static final String UNKNOWN_NAME = "unknown";
    // our type system is absolutely ordered ranging
    // - from UNDEFINED: index 0, represents lack of type, an internal parsing concept.
    // - to NULL: index must be last, other parts of the codebase rely on this fact.
    public static final short UNDEFINED = 0;                    // = 0
    public static final short BOOLEAN = UNDEFINED + 1;          // = 1
    public static final short BYTE = BOOLEAN + 1;               // = 2
    public static final short SHORT = BYTE + 1;                 // = 3
    public static final short CHAR = SHORT + 1;                 // = 4
    public static final short INT = CHAR + 1;                   // = 5
    public static final short LONG = INT + 1;                   // = 6
    public static final short DATE = LONG + 1;                  // = 7
    public static final short TIMESTAMP = DATE + 1;             // = 8
    public static final short FLOAT = TIMESTAMP + 1;            // = 9
    public static final short DOUBLE = FLOAT + 1;               // = 10
    public static final short STRING = DOUBLE + 1;              // = 11
    public static final short SYMBOL = STRING + 1;              // = 12
    public static final short LONG256 = SYMBOL + 1;             // = 13
    public static final short GEOBYTE = LONG256 + 1;            // = 14
    public static final short GEOSHORT = GEOBYTE + 1;           // = 15
    public static final short GEOINT = GEOSHORT + 1;            // = 16
    public static final short GEOLONG = GEOINT + 1;             // = 17
    public static final short BINARY = GEOLONG + 1;             // = 18
    public static final short UUID = BINARY + 1;                // = 19
    public static final short CURSOR = UUID + 1;                // = 20
    public static final short VAR_ARG = CURSOR + 1;             // = 21
    public static final short RECORD = VAR_ARG + 1;             // = 22
    // GEOHASH is not stored. It is used on function
    // arguments to resolve overloads. We also build
    // overload matrix, which logic relies on GEOHASH
    // value >UUID and <MAX.
    public static final short GEOHASH = RECORD + 1;             // = 23
    public static final short LONG128 = GEOHASH + 1;            // = 24  Limited support, few tests only
    public static final short IPv4 = LONG128 + 1;               // = 25
    public static final short VARCHAR = IPv4 + 1;               // = 26
    public static final short ARRAY = VARCHAR + 1;              // = 27
    // Similarly to GeoHash, Decimal is separated in 2 kinds of type:
    //  - Stored ones with the number of bits used in the suffix (selected from the precision
    // through getStorageSize).
    //  - Unstored one that is used as a surrogate to resolve decimal functions.
    //
    // Stored decimal uses the Extra type information to store the precision
    // and scale, giving this layout:
    //        31        30~24     23~16       15~8                7~0
    // +--------------+--------+----------+-----------+-------------------------+
    // | Handling bit | Scale  | Reserved | Precision | Type discriminant (tag) |
    // +--------------+--------+----------+-----------+-------------------------+
    // |    1 bit     | 8 bits |  7 bits  |  8 bits   |         8 bits          |
    // +--------------+--------+----------+-----------+-------------------------+
    public static final short DECIMAL8 = ARRAY + 1;     // = 28;
    public static final short DECIMAL16 = DECIMAL8 + 1;    // = 29;
    public static final short DECIMAL32 = DECIMAL16 + 1;   // = 30;
    public static final short DECIMAL64 = DECIMAL32 + 1;   // = 31;
    public static final short DECIMAL128 = DECIMAL64 + 1;  // = 32;
    public static final short DECIMAL256 = DECIMAL128 + 1; // = 33;
    public static final short DECIMAL = DECIMAL256 + 1;    // = 34;
    // PG specific types to work with 3rd party software
    // with canned catalogue queries:
    // REGCLASS, REGPROCEDURE, ARRAY_STRING, PARAMETER
    public static final short REGCLASS = DECIMAL + 1;            // = 35;
    public static final short REGPROCEDURE = REGCLASS + 1;     // = 36;
    public static final short ARRAY_STRING = REGPROCEDURE + 1; // = 37;
    public static final short PARAMETER = ARRAY_STRING + 1;    // = 38;
    public static final short INTERVAL = PARAMETER + 1;        // = 39;
    public static final short VARCHAR_SLICE = INTERVAL + 1;    // = 40;
    // type-registration: column type constant (see utils/type-probe/README.md)
    public static final short NULL = VARCHAR_SLICE + 1;        // = 41; ALWAYS the last
    // The highest tag number. Every table indexed by tag is sized MAX_TAG + 1 and every loop over
    // the tag space runs to MAX_TAG inclusive; nothing else may derive a bound from NULL's number.
    // The tag field is 8 bits wide and array element tags are stored in a 6-bit field, so
    // ColumnTypeTest pins MAX_TAG < 128 and every array element tag < 64.
    public static final short MAX_TAG = NULL;
    // Pseudo tags resolve overloads or mark parser state and have no type driver, so their size and
    // name facts live here, indexed by tag; every real tag's facts come from its type driver.
    private static final boolean[] PSEUDO_TAG = new boolean[MAX_TAG + 1];
    private static final String[] PSEUDO_TAG_NAME = new String[MAX_TAG + 1];
    private static final byte[] PSEUDO_TAG_POW2_SIZE = new byte[MAX_TAG + 1];
    private static final byte[] PSEUDO_TAG_SIZE = new byte[MAX_TAG + 1];
    // slightly bigger than needed to make it a power of 2
    private static final short OVERLOAD_PRIORITY_N = (short) Math.pow(2.0, Numbers.msb(MAX_TAG) + 1.0);
    // row stride of the boolean (fromTag, toTag) relation tables in Relations
    private static final int RELATION_N = MAX_TAG + 1;
    public static final int INTERVAL_RAW = INTERVAL;
    public static final int INTERVAL_TIMESTAMP_MICRO = INTERVAL | 1 << 17;
    public static final int INTERVAL_TIMESTAMP_NANO = INTERVAL | 1 << 18;
    public static final int DECIMAL_DEFAULT_TYPE_TAG = DECIMAL64;
    public static final int DECIMAL_DEFAULT_TYPE = getDecimalType(18, 3);
    public static final int TIMESTAMP_MICRO = TIMESTAMP;
    public static final int TIMESTAMP_NANO = 1 << 18 | TIMESTAMP;
    public static final int VARCHAR_AUX_SHL = 4;
    // column type version as written to the metadata file
    public static final int VERSION = 426;
    // The storage version of a table that currently holds composite partitions. The database
    // never migrates a table to it on its own (migrations target VERSION); it is written straight
    // into _meta at META_OFFSET_VERSION when the first composite partition appears. Folding every
    // composite partition back to plain restores VERSION. This lets a user try composite
    // partitions and still downgrade to a binary that only understands VERSION: that older
    // binary rejects a table stamped COMPOSITE_STORAGE_VERSION instead of misreading it, while a
    // table that never went composite (or was compacted back) stays readable.
    //
    // Fixed literal, deliberately placed above MIGRATION_VERSION (429) so it never collides
    // with a migration-step number: a stored version in (VERSION, MAX_STORAGE_VERSION] means
    // "composite" or "downgrade-locked", not "needs migration N". A stable on-disk marker must
    // not float with VERSION, so it is written out as a constant rather than VERSION + 1.
    public static final int COMPOSITE_STORAGE_VERSION = 430;
    // The storage version of a table whose _cv carries checksum trailers (every commit mode writes
    // them). An older binary that does not know the trailer rewrites a _cv area in place and leaves
    // the trailer's magic next to data it never checksummed, so this binary would then read the
    // area as torn. The marker makes the older binary refuse the table instead (its _meta version
    // check accepts at most COMPOSITE_STORAGE_VERSION). A start with
    // cairo.commit.mode.adaptive.downgrade=true removes the trailers and the marker
    // (RecoveryCoordinator.unlockTablesForDowngrade) and writes neither while it runs, which is the
    // documented way back to an older release.
    public static final int DOWNGRADE_LOCKED_STORAGE_VERSION = 431;
    // Both markers at once: composite partitions and _cv checksum trailers.
    public static final int DOWNGRADE_LOCKED_COMPOSITE_STORAGE_VERSION = 432;
    // Stored in _meta while a table holds Delta partitions. Above the composite and downgrade-lock
    // markers, because builds that read those must refuse a Delta table instead of misreading it.
    // A Delta table may also hold composite partitions; the Delta marker covers both.
    public static final int DELTA_STORAGE_VERSION = 433;
    // Delta partitions and _cv checksum trailers at once.
    public static final int DOWNGRADE_LOCKED_DELTA_STORAGE_VERSION = 434;
    // The highest storage version this binary can read and write.
    public static final int MAX_STORAGE_VERSION = DOWNGRADE_LOCKED_DELTA_STORAGE_VERSION;
    static final int[] GEO_TYPE_SIZE_POW2;
    private static final boolean ALLOW_DEFAULT_STRING_CHANGE = false;
    private static final int ARRAY_ELEMTYPE_FIELD_MASK = 0x3F;
    private static final int ARRAY_ELEMTYPE_FIELD_POS = 8;
    private static final int ARRAY_NDIMS_FIELD_MASK = ARRAY_NDIMS_LIMIT - 1;
    private static final int ARRAY_NDIMS_FIELD_POS = 14;
    private static final int BYTE_BITS = 8;
    private static final int TYPE_FLAG_ARRAY_WEAK_DIMS = (1 << 19);
    private static final int TYPE_FLAG_DESIGNATED_TIMESTAMP = (1 << 17);
    private static final int TYPE_FLAG_GEO_HASH = (1 << 16);
    private static final IntHashSet arrayTypeSet = new IntHashSet();
    private static final LowerCaseAsciiCharSequenceIntHashMap nameTypeMap = new LowerCaseAsciiCharSequenceIntHashMap();
    private static final IntHashSet nonPersistedTypes = new IntHashSet();
    private static final IntObjHashMap<String> typeNameMap = new IntObjHashMap<>();

    private ColumnType() {
    }

    public static int commonWideningType(int typeA, int typeB) {
        // VARCHAR_SLICE is a transient in-memory type that must never appear in union results.
        if (typeA == VARCHAR_SLICE) typeA = VARCHAR;
        if (typeB == VARCHAR_SLICE) typeB = VARCHAR;
        return (typeA == typeB && typeA != SYMBOL) ? typeA
                : (isStringyType(typeA) && isStringyType(typeB)) ? STRING
                  : (isStringyType(typeA) && isParseableType(typeB)) ? typeA
                    : (isStringyType(typeB) && isParseableType(typeA)) ? typeB

                      // NULL casts to any other nullable type, except for symbols which can't cross symbol tables.
                      : ((typeA == NULL) && isCastableFromNull(typeB) && (typeB != SYMBOL)) ? typeB
                        : ((typeB == NULL) && isCastableFromNull(typeA) && (typeA != SYMBOL)) ? typeA

                          // cast long and timestamp to timestamp in unions instead of longs.
                          : ((isTimestamp(typeA)) && (typeB == LONG)) ? typeA
                            : ((typeA == LONG) && (isTimestamp(typeB))) ? typeB
                              : (isTimestamp(typeA) && (isTimestamp(typeB))) ? getHigherPrecisionTimestampType(typeA, typeB)

                                // cast long and date to date in unions instead of longs.
                                : ((typeA == LONG) && (typeB == DATE)) ? DATE
                                  : ((typeA == DATE) && (typeB == LONG)) ? DATE

                                    // Varchars take priority over strings, but strings over most types.
                                    : (isVarchar(typeA) || isVarchar(typeB)) ? VARCHAR
                                      : ((typeA == STRING) || (typeB == STRING)) ? STRING

                                        // cast booleans vs anything other than varchars to strings.
                                        : ((typeA == BOOLEAN) || (typeB == BOOLEAN)) ? STRING

                                          : (isToSameOrWider(typeB, typeA) && typeA != SYMBOL && typeA != CHAR) ? typeA
                                            : (isToSameOrWider(typeA, typeB) && typeB != SYMBOL && typeB != CHAR) ? typeB
                                              : STRING;
    }

    public static int decodeArrayDimensionality(int encodedType) {
        final int dims = ColumnType.decodeWeakArrayDimensionality(encodedType);
        assert dims > 0;
        return dims;
    }

    /**
     * Returns the int constant denoting the type of the elements in an array of the given encoded type.
     */
    public static short decodeArrayElementType(int encodedType) {
        if (ColumnType.isNull(encodedType)) {
            return ColumnType.NULL;
        }
        assert ColumnType.isArray(encodedType) : "typeTag of encodedType is not ARRAY";
        return (short) ((encodedType >> ARRAY_ELEMTYPE_FIELD_POS) & ARRAY_ELEMTYPE_FIELD_MASK);
    }

    /**
     * Returns the number of dimensions of the given type, or -1 when it is not an array of known dimensionality: an
     * array bind variable with weak dimensionality, or one bound to NULL.
     */
    public static int decodeKnownArrayDimensionality(int encodedType) {
        if (!isArray(encodedType) || (encodedType & TYPE_FLAG_ARRAY_WEAK_DIMS) != 0) {
            return -1;
        }
        return ((encodedType >> ARRAY_NDIMS_FIELD_POS) & ARRAY_NDIMS_FIELD_MASK) + 1;
    }

    /**
     * Returns the number of dimensions for the given array type or -1 in case of an array with weak dimensionality,
     * e.g. array type of bind variable.
     */
    public static int decodeWeakArrayDimensionality(int encodedType) {
        if (ColumnType.isNull(encodedType)) {
            return 0;
        }
        assert ColumnType.isArray(encodedType) : "typeTag of encodedType is not ARRAY";
        if ((encodedType & TYPE_FLAG_ARRAY_WEAK_DIMS) != 0) {
            return -1;
        }
        return ((encodedType >> ARRAY_NDIMS_FIELD_POS) & ARRAY_NDIMS_FIELD_MASK) + 1;
    }

    public static boolean defaultStringImplementationIsUtf8() {
        return Chars.equals(nameOf(STRING), "VARCHAR");
    }

    public static int encodeArrayType(short elemType, int nDims) {
        return encodeArrayType(elemType, nDims, true);
    }

    /**
     * Encodes the array type tag from the element type tag and dimensionality.
     * <br>
     * The encoded type is laid out as follows:
     * <pre>
     *     31~20      19        18~14       13~8           7~0
     * +----------+----------+----------+-----------+------------------+
     * | Reserved | WeakDims |  nDims   | elemType  | ColumnType.ARRAY |
     * +----------+----------+----------+-----------+------------------+
     * |          |  1 bit   |  5 bits  |  6 bits   |      8 bits      |
     * +----------+----------+----------+-----------+------------------+
     * </pre>
     * <p>
     * WeakDims bit (19): When set, indicates the dimensionality is tentative and
     * can be updated based on actual data. This is useful for PostgreSQL wire
     * protocol where type information doesn't include array dimensions.
     *
     * @param elemType one of the supported array element type tags.
     * @param nDims    dimensionality, from 1 to {@value ARRAY_NDIMS_LIMIT}.
     */
    public static int encodeArrayType(int elemType, int nDims, boolean checkSupportedElementTypes) {
        assert nDims >= 1 && nDims <= ARRAY_NDIMS_LIMIT : "nDims out of range: " + nDims;
        assert !checkSupportedElementTypes || (isSupportedArrayElementType(elemType) || elemType == UNDEFINED)
                : "not supported as array element type: " + nameOf(elemType);

        nDims--; // 0 == one dimension
        return (nDims & ARRAY_NDIMS_FIELD_MASK) << ARRAY_NDIMS_FIELD_POS
                | (elemType & ARRAY_ELEMTYPE_FIELD_MASK) << ARRAY_ELEMTYPE_FIELD_POS
                | ARRAY;
    }

    /**
     * Encodes an array type with weak dimensionality. The dimensionality is still
     * encoded but marked as tentative and can be updated based on actual data.
     * This is useful for PostgreSQL wire protocol where type information doesn't
     * include array dimensions.
     * <p>
     * The number of dimensions of this type is undefined, so the decoded number on
     * dimensions for the returned column type will be -1.
     */
    public static int encodeArrayTypeWithWeakDims(short elemType, boolean checkSupportedElementTypes) {
        return encodeArrayType(elemType, 1, checkSupportedElementTypes) | TYPE_FLAG_ARRAY_WEAK_DIMS;
    }

    /**
     * Extracts the precision from a decimal type.
     *
     * @param type is the decimal type to extract the precision from
     * @return the precision as an int
     */
    public static int getDecimalPrecision(int type) {
        return (type >>> 8) & 0xFF;
    }

    /**
     * Extracts the scale from a decimal type.
     *
     * @param type is the decimal type to extract the scale from
     * @return the scale as an int
     */
    public static int getDecimalScale(int type) {
        return (type >>> 18) & 0xFF;
    }

    /**
     * Generate a decimal type from a given precision and scale.
     * It will choose the proper subtype (DECIMAL8, DECIMAL16, etc.) from the precision, depending on the amount
     * of storage needed to store a number with the given precision.
     *
     * @param precision to be encoded in the decimal type
     * @param scale     to be encoded in the decimal type
     * @return the generated type as an int
     */
    public static int getDecimalType(int precision, int scale) {
        assert precision > 0 && precision <= Decimals.MAX_PRECISION;
        assert scale >= 0 && scale <= Decimals.MAX_SCALE;
        int size = Decimals.getStorageSizePow2(precision);
        // Construct the type following the layout described earlier.
        // DECIMAL8-256 needs to be clustered together for this to work.
        return ((scale & 0xFF) << 18) | ((precision & 0xFF) << 8) | (DECIMAL8 + size);
    }

    /**
     * Encode a decimal type from a given tag, precision and scale.
     *
     * @param tag       to be encoded in the decimal type
     * @param precision to be encoded in the decimal type
     * @param scale     to be encoded in the decimal type
     * @return the generated type as an int
     */
    public static int getDecimalType(int tag, int precision, int scale) {
        assert precision > 0 && precision <= Decimals.MAX_PRECISION;
        assert scale >= 0 && scale <= Decimals.MAX_SCALE;
        // Construct the type following the layout described earlier.
        // DECIMAL8-256 needs to be clustered together for this to work.
        return ((scale & 0xFF) << 18) | ((precision & 0xFF) << 8) | tag;
    }

    /**
     * The var-size storage driver of a column type: its tag's type driver when that driver's
     * movement is {@link PhysicalDescriptor.Movement#VAR}, for every encoding of the tag. Throws
     * {@link CairoException} for any other type.
     */
    public static ColumnTypeDriver getDriver(int columnType) {
        final short tag = tagOf(columnType);
        if (tag >= 0 && tag <= MAX_TAG && Widths.VAR_SIZE[tag]) {
            // every type driver with VAR movement implements ColumnTypeDriver; TypeDriverTest
            // checks it
            return (ColumnTypeDriver) TypeDrivers.get(tag);
        }
        throw CairoException.critical(0).put("no driver for type: ").put(columnType);
    }

    public static int getGeoHashBits(int type) {
        return (byte) ((type >> BYTE_BITS) & 0xFF);
    }

    public static int getGeoHashTypeWithBits(int bits) {
        assert bits > 0 && bits <= GEOLONG_MAX_BITS;
        // this logic relies on GeoHash type value to be clustered together
        return mkGeoHashType(bits, (short) (GEOBYTE + pow2SizeOfBits(bits)));
    }

    public static int getHigherPrecisionTimestampType(int left, int right) {
        int leftPriority = getTimestampTypePriority(left);
        int rightPriority = getTimestampTypePriority(right);
        // Return the timestamp type with higher precision using explicit priority
        return leftPriority >= rightPriority ? left : right;
    }

    /**
     * The type driver of a real type, or null for a pseudo type and for a number that is no tag.
     * VARCHAR_SLICE returns VARCHAR's driver. Code that must refuse a pseudo type with an error
     * calls {@link #getTypeDriver(int)} instead.
     */
    public static @Nullable TypeDriver findTypeDriver(int columnType) {
        return TypeDrivers.find(columnType);
    }

    /**
     * The per-type driver of a column type: one instance per non-pseudo tag, see
     * {@link TypeDriver}. Fetch it once per column, batch or query, not per value. Throws
     * {@link CairoException} for pseudo tags, which have no driver. Unlike
     * {@link #getDriver(int)}, which serves the var-size storage API only, this is total
     * over every type a column or a value can have.
     */
    public static TypeDriver getTypeDriver(int columnType) {
        return TypeDrivers.get(columnType);
    }

    public static TimestampDriver getTimestampDriver(int timestampType) {
        final short tag = tagOf(timestampType);
        // null and UNDEFINED use MicrosTimestamp
        if (tag == NULL || tag == UNDEFINED) {
            return MicrosTimestampDriver.INSTANCE;
        }
        assert tag == TIMESTAMP;

        return switch (timestampType) {
            case TIMESTAMP_MICRO -> MicrosTimestampDriver.INSTANCE;
            case TIMESTAMP_NANO -> NanosTimestampDriver.INSTANCE;
            default -> throw new UnsupportedOperationException();
        };
    }

    /**
     * Determines the implicit conversion rule from the other columnTypes to the Timestamp type.
     * <p>
     * This conversion rule is consistent with the implementation of the
     * {@link io.questdb.cairo.sql.Function#getTimestamp(Record)} of functions.
     * <p>
     * Conversion rules: <ul>
     * <li> TIMESTAMP types: returned as-is to preserve existing precision
     * <li> DATE types: converted to {@link #TIMESTAMP_MICRO}
     * <li> String types (VARCHAR, STRING, SYMBOL): converted to {@link #TIMESTAMP_NANO}
     * for maximum precision when parsing timestamp strings
     * <li> Other types (LONG, INT, etc.): return {@link #UNDEFINED}, the caller should
     * determine the appropriate timestamp type based on context
     * </ul>
     *
     * @param type the input column type to convert
     * @return the appropriate timestamp type for the input column type, or {@link #UNDEFINED}
     * for numeric types where the caller should determine the timestamp type
     */
    public static int getTimestampType(int type) {
        // A later type shares its namesake's accessor, so a DATE or text look-alike gets the
        // namesake's unit. Fetch the answer once per column or argument, not per row.
        final TypeDriver driver = findTypeDriver(type);
        if (driver == null) {
            // a pseudo tag (NULL, UNDEFINED, CURSOR, ...) or a number that is no tag
            return UNDEFINED;
        }
        return switch (driver.getAccessor()) {
            case TIMESTAMP -> type;
            case VARCHAR, STRING, SYMBOL -> TIMESTAMP_NANO;
            case DATE -> TIMESTAMP_MICRO;
            case BOOLEAN, BYTE, SHORT, CHAR, INT, LONG, FLOAT, DOUBLE, LONG256, GEOBYTE, GEOSHORT, GEOINT, GEOLONG,
                 BINARY, UUID, LONG128, IPv4, ARRAY, DECIMAL8, DECIMAL16, DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256,
                 INTERVAL -> UNDEFINED;
        };
    }

    public static int getWalDataColumnShl(int columnType, boolean designatedTimestamp) {
        if (ColumnType.isTimestamp(columnType) && designatedTimestamp) {
            return 4; // 128 bit column
        }
        return pow2SizeOf(columnType);
    }

    /**
     * Is an N-dimensional array type.
     */
    public static boolean isArray(int columnType) {
        return ColumnType.tagOf(columnType) == ColumnType.ARRAY;
    }

    /**
     * Checks if an array type has weak dimensionality, meaning the dimensionality
     * is tentative and can be updated based on actual data.
     */
    public static boolean isArrayWithWeakDims(int columnType) {
        return isArray(columnType) && (columnType & TYPE_FLAG_ARRAY_WEAK_DIMS) != 0;
    }

    public static boolean isBinary(int columnType) {
        return columnType == BINARY;
    }

    public static boolean isBoolean(int columnType) {
        return columnType == ColumnType.BOOLEAN;
    }

    /**
     * Checks if a type conversion can be performed using built-in Function getters without a cast wrapper.
     * <p>
     * This method returns true when the Function base class for {@code fromType} already implements
     * the getter method for {@code toType}, eliminating the need for a cast wrapper function.
     * </p>
     * <p>
     * <b>Important:</b> This method is intentionally conservative. Some Function base classes implement
     * additional getters beyond standard widening (e.g., BooleanFunction has getInt(), CharFunction has
     * getByte()), but this method returns false for such conversions. This is to avoid implicit casting
     * in SQL where it could be surprising for users.
     *
     * @param fromType the source column type
     * @param toType   the target column type
     * @return true if conversion can use built-in getter without a wrapper, false otherwise
     * @see #isToSameOrWider(int, int) for safe conversions that may require a cast wrapper
     * @see #isNarrowingCast(int, int) for lossy conversions requiring explicit cast
     */
    public static boolean isBuiltInWideningCast(int fromType, int toType) {
        final short fromTag = tagOf(fromType);
        final short toTag = tagOf(toType);
        return isBuiltInWideningCast0(fromTag, toTag);
    }

    /**
     * Checks if a type can be cast from NULL to the specified type.
     */
    public static boolean isCastableFromNull(int columnType) {
        return tagOf(columnType) != CHAR;
    }

    public static boolean isChar(int columnType) {
        return columnType == CHAR;
    }

    public static boolean isComparable(int columnType) {
        short typeTag = tagOf(columnType);
        return typeTag != BINARY && typeTag != INTERVAL && typeTag != ARRAY;
    }

    /**
     * True when a {@code _meta} storage version says the table holds composite partitions.
     */
    public static boolean isCompositeStorageVersion(int storageVersion) {
        return storageVersion == COMPOSITE_STORAGE_VERSION || storageVersion == DOWNGRADE_LOCKED_COMPOSITE_STORAGE_VERSION;
    }

    /**
     * Checks if a value of {@code fromType} can be converted to {@code toType} through any available conversion,
     * including both safe (widening) and unsafe (narrowing) conversions.
     * <p>
     * <strong>Warning:</strong> When this function returns true it does not imply that you can treat <code>fromType</code>
     * as if it was the <code>toType</code>. It merely says a conversion is possible, but it might require wrapping the
     * <code>from</code> function with a casting function. If you fail to add a casting function where required, then
     * you will get UnsupportedOperationException at runtime!
     *
     * @param fromType the source column type
     * @param toType   the target column type
     * @return true if any conversion (safe or unsafe) is possible, false otherwise
     * @see #isBuiltInWideningCast(int, int) for conversions that don't need cast wrappers
     * @see #isToSameOrWider(int, int) for safe conversions that preserve precision or range
     * @see #isNarrowingCast(int, int) for explicitly narrowing conversions
     */
    public static boolean isConvertibleFrom(int fromType, int toType) {
        return isToSameOrWider(fromType, toType) || isNarrowingCast(fromType, toType);
    }

    public static boolean isCursor(int columnType) {
        return columnType == CURSOR;
    }

    public static boolean isDecimal(int type) {
        final short tag = tagOf(type);
        return tag >= DECIMAL8 && tag <= DECIMAL;
    }

    public static boolean isDecimalType(int colType) {
        return colType >= DECIMAL8 && colType <= DECIMAL256;
    }

    public static boolean isDeltaStorageVersion(int storageVersion) {
        return storageVersion == DELTA_STORAGE_VERSION || storageVersion == DOWNGRADE_LOCKED_DELTA_STORAGE_VERSION;
    }

    public static boolean isDesignatedTimestamp(int columnType) {
        return tagOf(columnType) == TIMESTAMP && (columnType & TYPE_FLAG_DESIGNATED_TIMESTAMP) != 0;
    }

    /**
     * True when a {@code _meta} storage version says the table's {@code _cv} carries checksum trailers,
     * which an older binary must not write over.
     */
    public static boolean isDowngradeLockedStorageVersion(int storageVersion) {
        return storageVersion == DOWNGRADE_LOCKED_STORAGE_VERSION
                || storageVersion == DOWNGRADE_LOCKED_COMPOSITE_STORAGE_VERSION
                || storageVersion == DOWNGRADE_LOCKED_DELTA_STORAGE_VERSION;
    }

    public static boolean isDouble(int columnType) {
        return columnType == DOUBLE;
    }

    public static boolean isFixedSize(int columnType) {
        final short tag = tagOf(columnType);
        // Goes by exact value, not by tag as the other size answers do, a known inconsistency: an
        // encoded type (geohash bits, decimal precision and scale, the designated flag) reads
        // false, except TIMESTAMP_NANO; SYMBOL and INTERVAL read false although their values have
        // a fixed width.
        if (tag < 0 || tag > MAX_TAG
                || (columnType != tag && columnType != TIMESTAMP_NANO)
                || tag == SYMBOL || tag == INTERVAL) {
            return false;
        }
        return Widths.FIXED_SIZE[tag];
    }

    public static boolean isGenericType(int columnType) {
        return isGeoHash(columnType) || isArray(columnType);
    }

    public static boolean isGeoHash(int columnType) {
        // bit 16 is also bit 2 of the array dimension field (bits 14 to 18), which an array of 5 to
        // 8, 13 to 16, 21 to 24 or 29 to 32 dimensions sets
        return (columnType & TYPE_FLAG_GEO_HASH) != 0 && tagOf(columnType) != ARRAY;
    }

    public static boolean isGeoType(int colType) {
        return colType >= GEOBYTE && colType <= GEOLONG;
    }

    public static boolean isInt(int columnType) {
        return columnType == ColumnType.INT;
    }

    /**
     * Whether values of this type are integers: its type driver returns the INT relation kind
     * (BYTE, SHORT, INT and LONG). The relation kind is the logical value class, so DATE,
     * TIMESTAMP, the geohashes and the narrow decimals, which share the integer arithmetic tiers,
     * are not integers here. False for a pseudo type.
     */
    public static boolean isIntegral(int columnType) {
        return RelationRules.kind(tagOf(columnType)) == RelationKind.INT;
    }

    /**
     * Whether values of this type are numbers: integers ({@link #isIntegral(int)}) or floats,
     * the FLOAT relation kind (FLOAT and DOUBLE). False for a pseudo type.
     */
    public static boolean isIntegralOrFloat(int columnType) {
        final RelationKind kind = RelationRules.kind(tagOf(columnType));
        return kind == RelationKind.INT || kind == RelationKind.FLOAT;
    }

    public static boolean isInterval(int columnType) {
        return tagOf(columnType) == INTERVAL;
    }

    /**
     * Exposes {@code isNarrowingCast} to TypeRelationGoldenTest and RelationCoverageTest, which check
     * every type pair.
     */
    @TestOnly
    public static boolean isNarrowingCastForTesting(int fromType, int toType) {
        return isNarrowingCast(fromType, toType);
    }

    public static boolean isNull(int columnType) {
        return columnType == NULL;
    }

    public static boolean isParseableType(int colType) {
        return isTimestamp(colType) || colType == LONG256;
    }

    public static boolean isPersisted(int columnType) {
        return nonPersistedTypes.excludes(columnType);
    }

    public static boolean isSameOrBuiltInWideningCast(int fromType, int toType) {
        if (fromType == toType) {
            return true;
        }
        return isBuiltInWideningCast(fromType, toType);
    }

    public static boolean isSameTagOrBuiltInWideningCast(int fromType, int toType) {
        short fromTag = tagOf(fromType);
        short toTag = tagOf(toType);
        if (fromTag == toTag) {
            return true;
        }
        return isBuiltInWideningCast0(fromTag, toTag);
    }

    public static boolean isString(int columnType) {
        return columnType == STRING;
    }

    public static boolean isStringyType(int colType) {
        return colType == VARCHAR || colType == VARCHAR_SLICE || colType == STRING;
    }

    public static boolean isSupportedArrayElementType(int typeTag) {
        return arrayTypeSet.contains(typeTag);
    }

    public static boolean isSymbol(int columnType) {
        return columnType == SYMBOL;
    }

    public static boolean isSymbolOrString(int columnType) {
        return columnType == SYMBOL || columnType == STRING;
    }

    public static boolean isSymbolOrStringOrVarchar(int columnType) {
        return columnType == SYMBOL || columnType == STRING || columnType == VARCHAR || columnType == VARCHAR_SLICE;
    }

    public static boolean isTimestamp(int columnType) {
        return ColumnType.tagOf(columnType) == TIMESTAMP;
    }

    public static boolean isTimestampMicro(int timestampType) {
        return timestampType == TIMESTAMP_MICRO;
    }

    public static boolean isTimestampNano(int timestampType) {
        return timestampType == TIMESTAMP_NANO;
    }

    public static boolean isToSameOrWider(int fromType, int toType) {
        final short fromTag = tagOf(fromType);
        final short toTag = tagOf(toType);
        return (fromTag == toTag && !isArray(fromType) && (getGeoHashBits(fromType) == 0 || getGeoHashBits(fromType) >= getGeoHashBits(toType)))
                || isBuiltInWideningCast0(fromTag, toTag)
                || (isWideningCast0(fromTag, toTag)
                // the one cell with a facet beyond the tag: a CHAR parses into a geohash of up to 5 bits
                && (fromTag != CHAR || toTag != GEOBYTE || getGeoHashBits(toType) < 6))
                || isArrayCast(fromType, toType)
                || (isDecimalType(toTag) && isDecimalType(fromTag));
    }

    public static boolean isUndefined(int columnType) {
        return columnType == UNDEFINED || isUndefinedArray(columnType);
    }

    public static boolean isVarSize(int columnType) {
        final short tag = tagOf(columnType);
        return tag >= 0 && tag <= MAX_TAG && Widths.VAR_SIZE[tag];
    }

    public static boolean isVarchar(int columnType) {
        return columnType == VARCHAR || columnType == VARCHAR_SLICE;
    }

    public static boolean isVarcharOrString(int columnType) {
        return columnType == VARCHAR || columnType == VARCHAR_SLICE || columnType == STRING;
    }

    /**
     * Exposes {@code isWideningCast0} to RelationCoverageTest, which checks every tag pair.
     */
    @TestOnly
    public static boolean isWideningCastForTesting(short fromTag, short toTag) {
        return isWideningCast0(fromTag, toTag);
    }

    public static void makeUtf16DefaultString() {
        if (ALLOW_DEFAULT_STRING_CHANGE) {
            typeNameMap.put(STRING, "STRING");
            nameTypeMap.put("STRING", STRING);
            typeNameMap.put(VARCHAR, "VARCHAR");
            nameTypeMap.put("VARCHAR", VARCHAR);
        }
    }

    public static void makeUtf8DefaultString() {
        if (ALLOW_DEFAULT_STRING_CHANGE) {
            typeNameMap.put(VARCHAR, "STRING");
            nameTypeMap.put("STRING", VARCHAR);
            typeNameMap.put(STRING, "VARCHAR");
            nameTypeMap.put("VARCHAR", STRING);
        }
    }

    public static String nameOf(int columnType) {
        // the default-string swap writes its names here; it is dead code while
        // ALLOW_DEFAULT_STRING_CHANGE is false, so the map stays empty
        final int index = typeNameMap.keyIndex(columnType);
        if (index < 0) {
            return typeNameMap.valueAtQuick(index);
        }
        final short tag = tagOf(columnType);
        if (tag < 0 || tag > MAX_TAG) {
            return UNKNOWN_NAME;
        }
        if (PSEUDO_TAG[tag]) {
            final String name = PSEUDO_TAG_NAME[tag];
            return name != null && columnType == tag ? name : UNKNOWN_NAME;
        }
        return TypeDrivers.get(columnType).getName(columnType);
    }

    public static int overloadDistance(short from, short to) {
        final int fromTag = tagOf(from);
        final int toTag = tagOf(to);
        // Functions cannot accept UNDEFINED type (signature is not supported)
        // this check is just in case
        assert toTag > UNDEFINED : "Undefined not supported in overloads";
        return Relations.OVERLOAD_PRIORITY_MATRIX[OVERLOAD_PRIORITY_N * fromTag + toTag];
    }

    public static int pow2SizeOf(int columnType) {
        // no bounds check: the negative type of a deleted column indexes outside the table and
        // throws ArrayIndexOutOfBoundsException
        return Widths.POW2_SIZE[tagOf(columnType)];
    }

    public static int pow2SizeOfBits(int bits) {
        assert bits <= GEOLONG_MAX_BITS;
        return GEO_TYPE_SIZE_POW2[bits];
    }

    public static void resetStringToDefault() {
        makeUtf16DefaultString();
    }

    public static int setDesignatedTimestampBit(int tsType, boolean designated) {
        if (designated) {
            return tsType | TYPE_FLAG_DESIGNATED_TIMESTAMP;
        } else {
            return tsType & ~(TYPE_FLAG_DESIGNATED_TIMESTAMP);
        }
    }

    public static int sizeOf(int columnType) {
        final short tag = tagOf(columnType);
        if (tag > MAX_TAG) {
            return -1;
        }
        return sizeOfTag(tag);
    }

    public static int sizeOfTag(short tag) {
        return Widths.SIZE[tag];
    }

    /**
     * The {@code _meta} storage version for a table's shape: {@link #VERSION} plain, raised by the composite,
     * Delta and downgrade-lock markers. The Delta marker covers composite partitions too.
     */
    public static int storageVersion(boolean composite, boolean delta, boolean downgradeLocked) {
        if (delta) {
            return downgradeLocked ? DOWNGRADE_LOCKED_DELTA_STORAGE_VERSION : DELTA_STORAGE_VERSION;
        }
        if (composite) {
            return downgradeLocked ? DOWNGRADE_LOCKED_COMPOSITE_STORAGE_VERSION : COMPOSITE_STORAGE_VERSION;
        }
        return downgradeLocked ? DOWNGRADE_LOCKED_STORAGE_VERSION : VERSION;
    }

    public static short tagOf(int type) {
        if (type == -1) {
            return (short) type;
        }
        return (short) (type & 0xFF);
    }

    public static short tagOf(CharSequence name) {
        return tagOf(nameTypeMap.get(name));
    }

    public static int typeOf(CharSequence name) {
        return nameTypeMap.get(name);
    }

    private static void addArrayTypeName(StringSink sink, short type) {
        sink.clear();
        // the parser's names; ArrayTypeDriver names the same types
        sink.put(ColumnTypeTag.of(type).name());
        for (int d = 1; d <= ARRAY_NDIMS_LIMIT; d++) {
            sink.put("[]");
            int arrayType = encodeArrayType(type, d, false);
            nameTypeMap.put(sink.toString(), arrayType);
        }
    }

    private static int getTimestampTypePriority(int timestampType) {
        assert tagOf(timestampType) == TIMESTAMP || timestampType == UNDEFINED;
        return switch (timestampType) {
            case TIMESTAMP_MICRO -> 1;
            case TIMESTAMP_NANO -> 2;
            default -> 0;
        };

    }

    private static boolean isArrayCast(int fromType, int toType) {
        return isArray(fromType) && isArray(toType)
                && decodeArrayElementType(fromType) == decodeArrayElementType(toType)
                && !isArrayWithWeakDims(fromType) && !isArrayWithWeakDims(toType)
                && decodeWeakArrayDimensionality(fromType) == decodeWeakArrayDimensionality(toType);
    }

    private static boolean isBuiltInWideningCast0(short fromTag, short toTag) {
        return fromTag == NULL || isInRelation(Relations.BUILT_IN_WIDENING, fromTag, toTag);
    }

    private static boolean isInRelation(boolean[] relation, short fromTag, short toTag) {
        return fromTag >= 0 && fromTag <= MAX_TAG && toTag >= 0 && toTag <= MAX_TAG && relation[fromTag * RELATION_N + toTag];
    }

    private static boolean isNarrowingCast(int fromType, int toType) {
        return isInRelation(Relations.NARROWING, tagOf(fromType), tagOf(toType));
    }

    private static boolean isWideningCast0(short fromTag, short toTag) {
        return isInRelation(Relations.WIDENING_CAST, fromTag, toTag);
    }

    // Both arrays with undefined element types and arrays with weak dimensionality are considered undefined.
    private static boolean isUndefinedArray(int columnType) {
        return tagOf(columnType) == ARRAY
                && (decodeArrayElementType(columnType) == UNDEFINED || (columnType & TYPE_FLAG_ARRAY_WEAK_DIMS) != 0);
    }

    private static int mkGeoHashType(int bits, short baseType) {
        return (baseType & ~(0xFF << BYTE_BITS)) | (bits << BYTE_BITS) | TYPE_FLAG_GEO_HASH; // bit 16 is GeoHash flag
    }

    private static void pseudoTag(short tag, int size, int pow2Size, String name) {
        PSEUDO_TAG[tag] = true;
        PSEUDO_TAG_SIZE[tag] = (byte) size;
        PSEUDO_TAG_POW2_SIZE[tag] = (byte) pow2Size;
        PSEUDO_TAG_NAME[tag] = name;
    }


    /**
     * The pairwise relation tables, filled from {@link RelationRules} on first use. The rules read
     * the type drivers, which {@link ColumnType}'s static initializer must not reach, so the tables
     * live in their own holder class.
     */
    private static final class Relations {
        private static final boolean[] BUILT_IN_WIDENING = new boolean[RELATION_N * RELATION_N];
        private static final boolean[] NARROWING = new boolean[RELATION_N * RELATION_N];
        private static final int[] OVERLOAD_PRIORITY_MATRIX = new int[OVERLOAD_PRIORITY_N * OVERLOAD_PRIORITY_N];
        private static final boolean[] WIDENING_CAST = new boolean[RELATION_N * RELATION_N];

        private static void fillRelation(boolean[] relation, short fromTag, short[] toTags) {
            for (short toTag : toTags) {
                relation[fromTag * RELATION_N + toTag] = true;
            }
        }

        static {
            // Overload priority routes an argument type to a function signature: the implicit-cast
            // list of fromTag names the signature types a value may be passed as, best first, and the
            // position in the list is the distance. The other pairwise relations derive from the same
            // facts by the rules.
            for (ColumnTypeTag tag : ColumnTypeTag.values()) {
                final short fromTag = tag.code();
                if (fromTag < 0) {
                    continue;
                }
                fillRelation(BUILT_IN_WIDENING, fromTag, RelationRules.builtInWidening(fromTag));
                fillRelation(WIDENING_CAST, fromTag, RelationRules.wideningCast(fromTag));
                fillRelation(NARROWING, fromTag, RelationRules.narrowing(fromTag));
                if (fromTag == NULL) {
                    // NULL to any is 0 (the array default), except the three cells set below
                    continue;
                }
                final short[] priority = RelationRules.implicitCasts(fromTag);
                for (short toTag = BOOLEAN; toTag <= MAX_TAG; toTag++) {
                    short value = OVERLOAD_NONE;
                    for (short i = 0; i < priority.length; i++) {
                        if (priority[i] == toTag) {
                            value = i;
                            break;
                        }
                    }
                    OVERLOAD_PRIORITY_MATRIX[OVERLOAD_PRIORITY_N * fromTag + toTag] = value;
                }
            }
            // When null used as func arg, default to string as function factory arg to avoid weird behaviour
            OVERLOAD_PRIORITY_MATRIX[OVERLOAD_PRIORITY_N * NULL + STRING] = OVERLOAD_FULL;
            // Do the same for symbol -> avoids weird null behaviour
            OVERLOAD_PRIORITY_MATRIX[OVERLOAD_PRIORITY_N * NULL + SYMBOL] = OVERLOAD_FULL;
            // A NULL literal is a scalar, never a cursor (scalar sub-query). Without this a bare
            // `null` matches a CURSOR argument at distance 0, so `col <= null` (i.e. not(col > null))
            // binds to a `>(?C)` cursor-comparison factory and blows up calling getRecordCursorFactory()
            // on the NULL constant. Force no overload so scalar null-comparison factories are used.
            OVERLOAD_PRIORITY_MATRIX[OVERLOAD_PRIORITY_N * NULL + CURSOR] = OVERLOAD_NONE;
        }
    }

    static {
        assert MIGRATION_VERSION >= VERSION;

        GEO_TYPE_SIZE_POW2 = new int[GEOLONG_MAX_BITS + 1];
        for (int bits = 1; bits <= GEOLONG_MAX_BITS; bits++) {
            GEO_TYPE_SIZE_POW2[bits] = Numbers.msb(Numbers.ceilPow2(((bits + Byte.SIZE) & -Byte.SIZE)) >> 3);
        }

        // the pseudo tags' facts: size, log2 size, name (null: none)
        pseudoTag(UNDEFINED, -1, -1, null);
        pseudoTag(CURSOR, -1, -1, "CURSOR");
        pseudoTag(VAR_ARG, -1, -1, "VARARG");
        pseudoTag(RECORD, -1, -1, "RECORD");
        pseudoTag(GEOHASH, 0, 0, "GEOHASH");
        pseudoTag(DECIMAL, 0, 0, "DECIMAL");
        pseudoTag(REGCLASS, 0, 0, "regclass");
        pseudoTag(REGPROCEDURE, 0, 0, "regprocedure");
        pseudoTag(ARRAY_STRING, 0, 0, "text[]");
        pseudoTag(PARAMETER, -1, -1, "PARAMETER");
        pseudoTag(NULL, 0, -1, "NULL");

//        arrayTypeSet.add(BOOLEAN);
//        arrayTypeSet.add(BYTE);
//        arrayTypeSet.add(SHORT);
//        arrayTypeSet.add(INT);
//        arrayTypeSet.add(LONG);
//        arrayTypeSet.add(DATE);
//        arrayTypeSet.add(TIMESTAMP);
//        arrayTypeSet.add(FLOAT);
        arrayTypeSet.add(DOUBLE);
//        arrayTypeSet.add(LONG256);
//        arrayTypeSet.add(UUID);
//        arrayTypeSet.add(IPv4);

        nameTypeMap.put("boolean", BOOLEAN);
        nameTypeMap.put("byte", BYTE);
        nameTypeMap.put("double", DOUBLE);
        nameTypeMap.put("float", FLOAT);
        nameTypeMap.put("int", INT);
        nameTypeMap.put("integer", INT);
        nameTypeMap.put("long", LONG);
        nameTypeMap.put("short", SHORT);
        nameTypeMap.put("char", CHAR);
        nameTypeMap.put("string", STRING);
        nameTypeMap.put("varchar", VARCHAR);
        nameTypeMap.put("array", ARRAY);
        nameTypeMap.put("symbol", SYMBOL);
        nameTypeMap.put("binary", BINARY);
        nameTypeMap.put("date", DATE);
        nameTypeMap.put("parameter", PARAMETER);
        nameTypeMap.put("timestamp", TIMESTAMP_MICRO);
        nameTypeMap.put("cursor", CURSOR);
        nameTypeMap.put("long256", LONG256);
        nameTypeMap.put("uuid", UUID);
        nameTypeMap.put("long128", LONG128);
        nameTypeMap.put("geohash", GEOHASH);
        nameTypeMap.put("text", STRING);
        nameTypeMap.put("smallint", SHORT);
        nameTypeMap.put("bigint", LONG);
        nameTypeMap.put("real", FLOAT);
        nameTypeMap.put("bytea", STRING);
        nameTypeMap.put("regclass", REGCLASS);
        nameTypeMap.put("regprocedure", REGPROCEDURE);
        nameTypeMap.put("text[]", ARRAY_STRING);
        nameTypeMap.put("IPv4", IPv4);
        nameTypeMap.put("interval", INTERVAL);
        nameTypeMap.put("interval", INTERVAL_TIMESTAMP_MICRO);
        nameTypeMap.put("timestamp_ns", TIMESTAMP_NANO);
        nameTypeMap.put("decimal", DECIMAL);
        // type-registration: column type name (see utils/type-probe/README.md)

        StringSink sink = new StringSink();
        for (int b = 1; b <= GEOLONG_MAX_BITS; b++) {
            sink.clear();
            if (b % 5 != 0) {
                sink.put("GEOHASH(").put(b).put("b)");
            } else {
                sink.put("GEOHASH(").put(b / 5).put("c)");
            }
            nameTypeMap.put(sink.toString(), getGeoHashTypeWithBits(b));
        }

        nonPersistedTypes.add(UNDEFINED);
        nonPersistedTypes.add(INTERVAL);
        nonPersistedTypes.add(PARAMETER);
        nonPersistedTypes.add(CURSOR);
        nonPersistedTypes.add(VAR_ARG);
        nonPersistedTypes.add(RECORD);
        nonPersistedTypes.add(NULL);
        nonPersistedTypes.add(REGCLASS);
        nonPersistedTypes.add(REGPROCEDURE);
        nonPersistedTypes.add(ARRAY_STRING);
        nonPersistedTypes.add(VARCHAR_SLICE);

        addArrayTypeName(sink, ColumnType.BOOLEAN);
        addArrayTypeName(sink, ColumnType.BYTE);
        addArrayTypeName(sink, ColumnType.SHORT);
        addArrayTypeName(sink, ColumnType.INT);
        addArrayTypeName(sink, ColumnType.LONG);
        addArrayTypeName(sink, ColumnType.FLOAT);
        addArrayTypeName(sink, ColumnType.DOUBLE);
        addArrayTypeName(sink, ColumnType.LONG256);
        addArrayTypeName(sink, ColumnType.VARCHAR);
        addArrayTypeName(sink, ColumnType.STRING);
        addArrayTypeName(sink, ColumnType.IPv4);
        addArrayTypeName(sink, ColumnType.TIMESTAMP);
        addArrayTypeName(sink, ColumnType.UUID);
        addArrayTypeName(sink, ColumnType.DATE);

        sink.clear();
        for (int i = 0, n = ARRAY_NDIMS_LIMIT + 1; i < n; i++) {
            ARRAY_DIM_SUFFIX[i] = sink.toString();
            sink.put("[]");
        }

        // Stored decimals
        for (int precision = 1; precision <= Decimals.MAX_PRECISION; precision++) {
            for (int scale = 0; scale <= Decimals.MAX_SCALE; scale++) {
                sink.clear();
                sink.put("DECIMAL(").put(precision).put(',').put(scale).put(")");
                nameTypeMap.put(sink.toString(), getDecimalType(precision, scale));
            }
        }
    }

    /**
     * The width and var-size facts per tag, filled on first use from each type driver's {@link
     * TypeDriver#getMovement()} and from the pseudo-tag facts, so that sizeOf, pow2SizeOf,
     * isFixedSize, isVarSize and getDriver are table reads. ColumnType's static initialiser never
     * touches this class, so ColumnType and the type drivers can initialise in either order
     * (TypeDriverTest).
     */
    private static final class Widths {
        static final boolean[] FIXED_SIZE = new boolean[MAX_TAG + 1];
        static final byte[] POW2_SIZE = new byte[MAX_TAG + 1];
        static final byte[] SIZE = new byte[MAX_TAG + 1];
        static final boolean[] VAR_SIZE = new boolean[MAX_TAG + 1];

        static {
            for (short tag = 0; tag <= MAX_TAG; tag++) {
                if (PSEUDO_TAG[tag]) {
                    SIZE[tag] = PSEUDO_TAG_SIZE[tag];
                    POW2_SIZE[tag] = PSEUDO_TAG_POW2_SIZE[tag];
                    continue;
                }
                final PhysicalDescriptor.Movement movement = TypeDrivers.get(tag).getMovement();
                SIZE[tag] = (byte) movement.size();
                POW2_SIZE[tag] = (byte) movement.pow2Size();
                FIXED_SIZE[tag] = movement != PhysicalDescriptor.Movement.VAR;
                VAR_SIZE[tag] = movement == PhysicalDescriptor.Movement.VAR;
            }
            // VARCHAR_SLICE shares VARCHAR's var-size type driver, but pow2SizeOf answers
            // VARCHAR_AUX_SHL for it: the shift of the 16-byte (pointer, length) entry a slice
            // column holds per row
            POW2_SIZE[VARCHAR_SLICE] = VARCHAR_AUX_SHL;
        }
    }
}
