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

package io.questdb.griffin.batch.kernel;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.math.LateralLimitFunctionFactory;
import io.questdb.std.Decimal256;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.Unsafe;
import io.questdb.std.json.SimdJsonParser;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

import java.lang.invoke.MethodHandle;
import java.util.regex.PatternSyntaxException;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * The expression engine in Rust ({@code qdbr/src/kernel/expr}): Java lowers a bound expression into a program, see
 * {@code NativeProgramWriter}, and evaluates the program over the columns of a batch. The Rust module documents every
 * call; the layouts below mirror its {@code #[repr(C)]} descriptors, which {@code NativeExpressionTest} checks against
 * the sizes Rust reports.
 */
public final class NativeExpressions {
    /**
     * The address of the {@link #CELL_ERROR_SIZE records} of a column's errors, by row.
     */
    public static final int CELL_ERRORS_DESC_RECORDS_OFFSET = 0;
    public static final int CELL_ERRORS_DESC_COUNT_OFFSET = 8;
    public static final int CELL_ERROR_A_OFFSET = 24;
    public static final int CELL_ERROR_B_OFFSET = 32;
    public static final int CELL_ERROR_C_OFFSET = 40;
    /**
     * The address of the bytes an error tells besides its arguments, such as a text, which last as long as the record.
     */
    public static final int CELL_ERROR_DATA_OFFSET = 16;
    public static final int CELL_ERROR_DATA_SIZE_OFFSET = 12;
    public static final int CELL_ERROR_D_OFFSET = 48;
    public static final int CELL_ERROR_E_OFFSET = 56;
    public static final int CELL_ERROR_KIND_OFFSET = 6;
    /**
     * Where the query has the expression that failed.
     */
    public static final int CELL_ERROR_POSITION_OFFSET = 8;
    public static final int CELL_ERROR_ROOT_OFFSET = 4;
    public static final int CELL_ERROR_ROW_OFFSET = 0;
    public static final int CELL_ERROR_SIZE = 64;
    public static final int COLUMN_DESC_AUX_OFFSET = 24;
    public static final int COLUMN_DESC_AUX_SIZE_OFFSET = 32;
    public static final int COLUMN_DESC_DATA_OFFSET = 8;
    public static final int COLUMN_DESC_DATA_SIZE_OFFSET = 16;
    public static final int COLUMN_DESC_ERRORS_OFFSET = 56;
    public static final int COLUMN_DESC_ERROR_COUNT_OFFSET = 64;
    public static final int COLUMN_DESC_IDENTITY_START_OFFSET = 48;
    public static final int COLUMN_DESC_IDENTITY_STEP_OFFSET = 52;
    public static final int COLUMN_DESC_INDEX_OFFSET = 40;
    public static final int COLUMN_DESC_LAYOUT_OFFSET = 0;
    public static final int COLUMN_DESC_SIZE = 96;
    public static final int COLUMN_DESC_SLICE_PAGES_COUNT_OFFSET = 88;
    public static final int COLUMN_DESC_SLICE_PAGES_OFFSET = 80;
    public static final int COLUMN_DESC_SYMBOLS_OFFSET = 72;
    public static final int COLUMN_DESC_TYPE_OFFSET = 4;
    /**
     * The layout of a LONG column of the numbers of rows: the value of the auxiliary address more than the LONG that the
     * physical row has in the data, or than the physical row itself without data.
     */
    public static final int COLUMN_LAYOUT_ROW_ID = 7;
    /**
     * The messages of an {@link #ERROR_DECIMAL_OPERATION}, those of the {@code NumericException}s of {@code Decimal256}.
     */
    public static final int DECIMAL_DIVISION_BY_ZERO = 6;
    public static final int DECIMAL_DIVISION_SCALE = 5;
    public static final int DECIMAL_INVALID_SCALE = 7;
    /**
     * The number is {@code 1000 * a + b} for the product of {@code a} by {@code b} bits.
     */
    public static final int DECIMAL_PRODUCT_CAPACITY = 4;
    public static final int DECIMAL_PRODUCT_PRECISION = 3;
    /**
     * The number is the power of ten that scales a value up.
     */
    public static final int DECIMAL_SCALE_ADJUSTMENT = 1;
    public static final int DECIMAL_SUM_PRECISION = 2;
    /**
     * The keys of the first segment of a {@link #SYMBOLS_DESC_FLAG_SHARED shared} dictionary, as a power of two; each other
     * segment has twice as many as the one before.
     */
    public static final int DIRECTORY_FIRST_SEGMENT_BITS = 10;
    /**
     * A BAR of {@code c} characters, more than its limit {@code b}; {@code a} is the position of the width.
     */
    public static final int ERROR_BAR_LIMIT = 35;
    /**
     * The errors of the array operations, whose {@code a} is the position the exception shows. The data holds shapes, INT
     * lengths.
     * <p>
     * The sizes of ARRAY_BUILD: {@code b} is negative or too large.
     */
    public static final int ERROR_ARRAY_BUILD_SIZE = 71;
    /**
     * An array of type {@code b} casts to the type {@code c} of fewer dimensions.
     */
    public static final int ERROR_ARRAY_CAST = 78;
    /**
     * There is no dimension {@code b} among {@code c}.
     */
    public static final int ERROR_ARRAY_DIMENSION = 70;
    /**
     * The operands of ARRAY_ELEMENTWISE differ in the number of dimensions.
     */
    public static final int ERROR_ARRAY_DIMENSIONS_DIFFER = 75;
    /**
     * The index {@code c} of subscript {@code b} is no INT.
     */
    public static final int ERROR_ARRAY_INDEX_OVERFLOW = 68;
    /**
     * The index of dimension {@code b} is 0.
     */
    public static final int ERROR_ARRAY_INDEX_ZERO = 67;
    /**
     * The rows of the left matrix have {@code b} elements, the columns of the right one {@code c}.
     */
    public static final int ERROR_ARRAY_MATRIX_LENGTHS = 73;
    /**
     * The left operand of a matrix product, when {@code b} is 0, or the right one has more than two dimensions.
     */
    public static final int ERROR_ARRAY_NOT_MATRIX = 72;
    /**
     * An operand is not one-dimensional: of a search when {@code b} is 0, else of L2PRICE.
     */
    public static final int ERROR_ARRAY_NOT_ONE_DIMENSIONAL = 76;
    /**
     * The prices and the sizes of L2PRICE differ in number.
     */
    public static final int ERROR_ARRAY_PRICE_COUNT = 77;
    /**
     * The shapes of a dot product differ: the left one of {@code b} dimensions, and then the right one.
     */
    public static final int ERROR_ARRAY_SHAPES_DIFFER = 66;
    /**
     * The left shape, of {@code b} dimensions, and then the right one do not broadcast.
     */
    public static final int ERROR_ARRAY_SHAPES_INCOMPATIBLE = 65;
    /**
     * The lower bound, when {@code c} is 0, or the upper bound of the slice of dimension {@code b} is 0.
     */
    public static final int ERROR_ARRAY_SLICE_BOUND_ZERO = 69;
    /**
     * The sub-arrays of a literal differ in shape.
     */
    public static final int ERROR_ARRAY_SUB_SHAPE = 74;
    /**
     * An array of the shape has more than {@code b} elements.
     */
    public static final int ERROR_ARRAY_TOO_LARGE = 64;
    /**
     * A decimal operation failed with the message {@code b}, one of {@code DECIMAL_*}, and its number {@code c}:
     * {@code a} is the character of the operator, or 0 where Java lets the {@code NumericException} through.
     */
    public static final int ERROR_DECIMAL_OPERATION = 7;
    /**
     * A rounded decimal has more digits than its type {@code a}.
     */
    public static final int ERROR_DECIMAL_ROUNDING = 8;
    /**
     * A random function or a remainder divided by zero, as Java's operator does.
     */
    public static final int ERROR_DIVISION_BY_ZERO = 112;
    /**
     * FROM_BASE64 read the character {@code a}, which is no digit.
     */
    public static final int ERROR_BASE64_CHARACTER = 87;
    /**
     * FROM_BASE64 read a text with a digit too few or too many: the data, UTF-16.
     */
    public static final int ERROR_BASE64_LENGTH = 88;
    /**
     * The most characters of a BASE64 at position {@code a} of the query leave no byte.
     */
    public static final int ERROR_BASE64_LIMIT = 86;
    /**
     * {@code ImplicitCastException.inconvertibleValue((char) a, (int) b, (int) c)}.
     */
    public static final int ERROR_INCONVERTIBLE_CHAR = 2;
    /**
     * {@code ImplicitCastException.inconvertibleValue(Sinkable, int, int)} of the decimal of words {@code a} to
     * {@code d}, the most significant first; {@code e} holds the source type in its low half and the target in the high.
     */
    public static final int ERROR_INCONVERTIBLE_DECIMAL = 6;
    /**
     * {@code ImplicitCastException.inconvertibleValue(Double.longBitsToDouble(a), (int) b, (int) c)}.
     */
    public static final int ERROR_INCONVERTIBLE_DOUBLE = 4;
    /**
     * {@code ImplicitCastException.inconvertibleValue(CharSequence, int, int)} of the text of the FLOAT of bits {@code a}.
     */
    public static final int ERROR_INCONVERTIBLE_FLOAT = 5;
    /**
     * {@code ImplicitCastException.inconvertibleValue(a, (int) b, (int) c)}.
     */
    public static final int ERROR_INCONVERTIBLE_LONG = 3;
    /**
     * {@code ImplicitCastException.inconvertibleValue(text, from, to)} of the text in the data, UTF-8 when {@code a} is
     * VARCHAR and UTF-16 when it is STRING. The low half of {@code b} is the type the text converts from, the high half
     * the type it converts to, and {@code c} the position of the text.
     */
    public static final int ERROR_INCONVERTIBLE_TEXT = 33;
    /**
     * The DOUBLE of bits {@code a} is no latitude, or with {@code b} no longitude; {@code c} is the argument's position.
     */
    public static final int ERROR_INVALID_COORDINATE = 50;
    /**
     * The geohash {@code a} of the type {@code b} is no prefix a WITHIN takes; {@code c} is the position of its geohash.
     */
    public static final int ERROR_INVALID_GEOHASH_PREFIX = 51;
    /**
     * The data, a text of the type {@code a} as for {@link #ERROR_INCONVERTIBLE_TEXT}, is no IPv4 address.
     */
    public static final int ERROR_INVALID_IPV4 = 48;
    /**
     * The data, a text of the type {@code a} at the position {@code c}, is no IPv4 network.
     */
    public static final int ERROR_INVALID_NETWORK = 49;
    /**
     * The element {@code b} of an unnested JSON array has a value of more than {@code a} bytes in the field that the data
     * names, UTF-8.
     */
    public static final int ERROR_JSON_VALUE_SIZE = 37;
    /**
     * The limit {@code a} of a lateral sub-query is negative.
     */
    public static final int ERROR_NEGATIVE_LIMIT = 114;
    /**
     * The start of an INTERVAL, at position {@code a}, is after its end.
     */
    public static final int ERROR_INTERVAL_BOUNDARIES = 21;
    /**
     * A LIKE pattern, the data, UTF-16, ends with its escape character, at index {@code a}.
     */
    public static final int ERROR_LIKE_ESCAPE = 80;
    /**
     * The error of a value that Java computed: the data is its message, UTF-16, and {@code a} one of {@code MESSAGE_*}.
     */
    public static final int ERROR_MESSAGE = 9;
    /**
     * SUBSTRING of a negative length.
     */
    public static final int ERROR_NEGATIVE_SUBSTRING_LENGTH = 32;
    /**
     * The result of the function {@code a}, one of {@code LIMITED_*}, takes {@code c} units, more than its limit {@code b}.
     */
    public static final int ERROR_TEXT_LIMIT = 34;
    /**
     * The field of a SPLIT_PART is 0; {@code a} is its position.
     */
    public static final int ERROR_ZERO_FIELD = 36;
    /**
     * A random array has more than {@code b} elements: its call is at position {@code a}, and the data its shape, INT
     * lengths.
     */
    public static final int ERROR_RANDOM_ARRAY_SIZE = 115;
    /**
     * The CHAR {@code a}, at position {@code b}, is no unit of a DATEADD.
     */
    public static final int ERROR_INVALID_PERIOD = 20;
    /**
     * The data, a STRING at the position {@code c}, names no time zone.
     */
    public static final int ERROR_INVALID_ZONE = 18;
    /**
     * As {@link #ERROR_INVALID_ZONE}, of a text that is no offset from UTC.
     */
    public static final int ERROR_INVALID_ZONE_OFFSET = 19;
    /**
     * The stride of a DATEADD, at position {@code a}, is NULL.
     */
    public static final int ERROR_NULL_STRIDE = 16;
    /**
     * The time zone at position {@code a} is NULL; {@code b} is the message, one of {@code ZONE_*}.
     */
    public static final int ERROR_NULL_ZONE = 17;
    /**
     * REGEXP_REPLACE at position {@code a} takes the group {@code b}, which its pattern lacks.
     */
    public static final int ERROR_REGEX_GROUP = 82;
    /**
     * A pattern names a character, see {@link #nameCharacter}: the data, UTF-16.
     */
    public static final int ERROR_REGEX_NAME = 89;
    /**
     * The regular expressions of a batch took more than {@code a} steps.
     */
    public static final int ERROR_REGEX_STEPS = 83;
    /**
     * A malformed regular expression at position {@code a} of the query, with the error at index {@code b} of the
     * pattern. The data, UTF-16, is the description, of {@code c} units, and then the pattern.
     */
    public static final int ERROR_REGEX_SYNTAX = 81;
    /**
     * The REGEXP_REPLACE at position {@code a} failed with the message in the data, UTF-16.
     */
    public static final int ERROR_REPLACE_FAILED = 85;
    /**
     * The result of a REGEXP_REPLACE is longer than {@code a} UTF-16 units.
     */
    public static final int ERROR_REPLACE_LENGTH = 84;
    /**
     * A function that Java computes failed, and not with an error of its value: Java holds the exception, and the batch
     * ends before the row.
     */
    public static final int ERROR_SERVER = 1;
    /**
     * Every reader of this root accepts compact 64-bit decimals, see {@link io.questdb.griffin.batch.ColumnView#LAYOUT_COMPACT}.
     */
    public static final int FLAG_COMPACT = 1 << 10;
    /**
     * The last immediate of the call is the name of a {@link #SYMBOLS_DESC_LOOKUPS_OFFSET lookup} of the values that it
     * compares a SYMBOL column with: it holds for the keys found, and with {@link #FLAG_NEGATED} for all others.
     */
    public static final int FLAG_LOOKED_UP = 1 << 9;
    public static final int FLAG_NEGATED = 1 << 8;
    /**
     * The flags of a bound expression a program keeps: CONSTANT to RANDOM, the same bits.
     */
    public static final int FLAG_MASK = 0x1F;
    public static final int LAYOUT_ABSENT = 0;
    public static final int LAYOUT_ARRAY = 1;
    public static final int LAYOUT_BINARY = 2;
    public static final int LAYOUT_FIXED = 3;
    public static final int LAYOUT_STRING = 4;
    public static final int LAYOUT_VARCHAR = 5;
    public static final int LAYOUT_VARCHAR_SLICE = 6;
    /**
     * The functions of an {@link #ERROR_TEXT_LIMIT}.
     */
    public static final int LIMITED_LPAD = 0;
    public static final int LIMITED_LPAD_FILL = 1;
    public static final int LIMITED_LPAD_VARCHAR = 2;
    public static final int LIMITED_LPAD_VARCHAR_FILL = 3;
    public static final int LIMITED_REPLACE = 8;
    public static final int LIMITED_REPLACE_VARCHAR = 9;
    public static final int LIMITED_RPAD = 4;
    public static final int LIMITED_RPAD_FILL = 5;
    public static final int LIMITED_RPAD_VARCHAR = 6;
    public static final int LIMITED_RPAD_VARCHAR_FILL = 7;
    public static final int LOOKUP_DESC_COUNT_OFFSET = 16;
    /**
     * The name of the lookup in the immediates of the calls.
     */
    public static final int LOOKUP_DESC_ID_OFFSET = 0;
    /**
     * The address of the keys, an INT each.
     */
    public static final int LOOKUP_DESC_KEYS_OFFSET = 8;
    public static final int LOOKUP_DESC_SIZE = 24;
    /**
     * The exceptions of an {@link #ERROR_MESSAGE}.
     */
    public static final int MESSAGE_CAIRO = 0;
    public static final int MESSAGE_IMPLICIT_CAST = 1;
    public static final int MESSAGE_NUMERIC = 2;
    public static final int OUTPUT_DESC_AUX_OFFSET = 24;
    public static final int OUTPUT_DESC_AUX_SIZE_OFFSET = 32;
    public static final int OUTPUT_DESC_DATA_OFFSET = 8;
    public static final int OUTPUT_DESC_DATA_SIZE_OFFSET = 16;
    /**
     * The address of the {@link #CELL_ERROR_SIZE records} of the errors of the output's cells, by row.
     */
    public static final int OUTPUT_DESC_ERRORS_OFFSET = 48;
    public static final int OUTPUT_DESC_ERROR_COUNT_OFFSET = 56;
    public static final int OUTPUT_DESC_LAYOUT_OFFSET = 0;
    public static final int OUTPUT_DESC_ROWS_OFFSET = 4;
    public static final int OUTPUT_DESC_SIZE = 64;
    /**
     * The address of the {@link #SYMBOLS_DESC_SIZE dictionary} of a SYMBOL output, 0 for a NULL constant and any other.
     */
    public static final int OUTPUT_DESC_SYMBOLS_OFFSET = 40;
    /**
     * "QXP1", little-endian.
     */
    public static final int PROGRAM_MAGIC = 0x3150_5851;
    public static final short PROGRAM_VERSION = 1;
    /**
     * The number of values in one chunk of a multi-chunk slot, whose column starts at offset 0.
     */
    public static final int SLOT_CHUNK_DESC_COUNT_OFFSET = COLUMN_DESC_SIZE;
    public static final int SLOT_CHUNK_DESC_SIZE = COLUMN_DESC_SIZE + Long.BYTES;
    /**
     * Address of a contiguous array of {@link #SLOT_CHUNK_DESC_SIZE} descriptors, or 0 for an inline single-chunk slot.
     */
    public static final int SLOT_DESC_CHUNKS_OFFSET = COLUMN_DESC_SIZE + Long.BYTES;
    /**
     * Number of chunks at {@link #SLOT_DESC_CHUNKS_OFFSET}, or 0 for an inline single-chunk slot.
     */
    public static final int SLOT_DESC_CHUNK_COUNT_OFFSET = COLUMN_DESC_SIZE + 2 * Long.BYTES;
    /**
     * The number of the values of the slot, whose column a {@link #COLUMN_DESC_SIZE descriptor} at the start describes.
     */
    public static final int SLOT_DESC_COUNT_OFFSET = COLUMN_DESC_SIZE;
    public static final int SLOT_DESC_SIZE = COLUMN_DESC_SIZE + 3 * Long.BYTES;
    public static final int SYMBOLS_DESC_COUNT_OFFSET = 40;
    public static final int SYMBOLS_DESC_FLAGS_OFFSET = 44;
    /**
     * The offsets and the texts are in the files of a symbol map, which all descriptions of the map point at.
     */
    public static final int SYMBOLS_DESC_FLAG_FILES = 4;
    /**
     * The threads of an execution add texts to the dictionary while others read it. The address at
     * {@link #SYMBOLS_DESC_OFFSETS_OFFSET} is that of the addresses of its segments, each of which holds the address of
     * the text of each of its keys, or 0 for a key without one; the count, the values and their size say nothing.
     */
    public static final int SYMBOLS_DESC_FLAG_SHARED = 2;
    /**
     * No two keys of the dictionary that a value has have the same text.
     */
    public static final int SYMBOLS_DESC_FLAG_UNIQUE = 1;
    public static final int SYMBOLS_DESC_GENERATION_OFFSET = 32;
    /**
     * The identity of a dictionary: Java's are positive, those of the engine's own dictionaries negative.
     */
    public static final int SYMBOLS_DESC_ID_OFFSET = 24;
    /**
     * The address of the {@link #LOOKUP_DESC_SIZE descriptions} of the keys that Java found in the dictionary for the values
     * that programs compare its symbols with. A lookup that is not among them has the program compare the texts.
     */
    public static final int SYMBOLS_DESC_LOOKUPS_OFFSET = 48;
    public static final int SYMBOLS_DESC_LOOKUP_COUNT_OFFSET = 56;
    public static final int SYMBOLS_DESC_OFFSETS_OFFSET = 0;
    public static final int SYMBOLS_DESC_SIZE = 72;
    /**
     * The address of a {@link NativeTimeJoins#SYMBOL_MAP_SIZE} index description for this dictionary, or 0.
     */
    public static final int SYMBOLS_DESC_SYMBOL_MAP_OFFSET = 64;
    public static final int SYMBOLS_DESC_VALUES_OFFSET = 8;
    public static final int SYMBOLS_DESC_VALUES_SIZE_OFFSET = 16;
    public static final int VALUES_DESC_CAPACITY_OFFSET = 16;
    /**
     * The address of the {@link #CELL_ERROR_SIZE records} of every output's errors, by root, and within a root by row.
     */
    public static final int VALUES_DESC_ERRORS_OFFSET = 24;
    public static final int VALUES_DESC_ERROR_COUNT_OFFSET = 32;
    /**
     * The address of the first error that is not that of a value, before whose row the batch ends, or 0.
     */
    public static final int VALUES_DESC_FAILURE_OFFSET = 40;
    /**
     * The address of an {@link #OUTPUT_DESC_SIZE output} for each root.
     */
    public static final int VALUES_DESC_OUTPUTS_OFFSET = 0;
    public static final int VALUES_DESC_SIZE = 48;
    /**
     * The bytes the outputs take in the values.
     */
    public static final int VALUES_DESC_WRITTEN_OFFSET = 8;
    /**
     * The message of an {@link #ERROR_NULL_ZONE} of DATEADD; the other is that of TO_TIMEZONE and TO_UTC.
     */
    public static final int ZONE_IS_NULL = 1;
    private static final MethodHandle ADD_ERROR = NativeCalls.bind("qdb_expr_add_error", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle BIND = NativeCalls.bind("qdb_expr_bind", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CAN_FAIL = NativeCalls.bindGetter("qdb_expr_can_fail", JAVA_LONG);
    private static final MethodHandle CAN_FAIL_ROW = NativeCalls.bindGetter("qdb_expr_can_fail_row", JAVA_LONG);
    private static final MethodHandle COPY_ERROR = NativeCalls.bind("qdb_expr_copy_error", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle CREATE_DICTIONARIES = NativeCalls.bind("qdb_expr_create_dictionaries", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_DICTIONARY = NativeCalls.bind("qdb_expr_create_dictionary", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_ERRORS = NativeCalls.bind("qdb_expr_create_errors", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_PROGRAM = NativeCalls.bind("qdb_expr_create_program", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_STATE = NativeCalls.bind("qdb_expr_create_state", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_VALUES = NativeCalls.bind("qdb_expr_create_values", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY_DICTIONARIES = NativeCalls.bind("qdb_expr_destroy_dictionaries", null, JAVA_LONG);
    private static final MethodHandle DESTROY_DICTIONARY = NativeCalls.bind("qdb_expr_destroy_dictionary", null, JAVA_LONG);
    private static final MethodHandle DESTROY_ERRORS = NativeCalls.bind("qdb_expr_destroy_errors", null, JAVA_LONG);
    private static final MethodHandle DESTROY_PROGRAM = NativeCalls.bind("qdb_expr_destroy_program", null, JAVA_LONG);
    private static final MethodHandle DESTROY_STATE = NativeCalls.bind("qdb_expr_destroy_state", null, JAVA_LONG);
    private static final MethodHandle DESTROY_VALUES = NativeCalls.bind("qdb_expr_destroy_values", null, JAVA_LONG);
    private static final MethodHandle DICTIONARY = NativeCalls.bind("qdb_expr_dictionary", JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle EVALUATE = NativeCalls.bind("qdb_expr_evaluate", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_INT, JAVA_BYTE, JAVA_LONG);
    private static final MethodHandle FILTER = NativeCalls.bind("qdb_expr_filter", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_BYTE, JAVA_BYTE, JAVA_INT, JAVA_INT, JAVA_LONG);
    private static final MethodHandle GIVE_DICTIONARY = NativeCalls.bind("qdb_expr_give_dictionary", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle IS_BY_ROW = NativeCalls.bindGetter("qdb_expr_is_by_row", JAVA_LONG);
    private static final MethodHandle LINK_JSON = NativeCalls.bind("qdb_expr_link_json", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NAME_CHARACTER = NativeCalls.bind("qdb_expr_name_character", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle OPEN = NativeCalls.bind("qdb_expr_open", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RANDOM = NativeCalls.bindGetter("qdb_expr_random", JAVA_LONG);
    private static final MethodHandle REGISTER_DATE_LOCALE = NativeCalls.bind("qdb_expr_register_date_locale", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle REGISTER_TICK_CALENDARS = NativeCalls.bind("qdb_expr_register_tick_calendars", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle REGISTER_TIME_ZONES = NativeCalls.bind("qdb_expr_register_time_zones", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_STATE = NativeCalls.bind("qdb_expr_renew_state", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_VALUES = NativeCalls.bind("qdb_expr_renew_values", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SHARE_DICTIONARIES = NativeCalls.bind("qdb_expr_share_dictionaries", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SIZE_OF_CELL_ERROR = NativeCalls.bindGetter("qdb_expr_cell_error_size");
    private static final MethodHandle SIZE_OF_COLUMN_DESC = NativeCalls.bindGetter("qdb_expr_column_desc_size");
    private static final MethodHandle SIZE_OF_LOOKUP_DESC = NativeCalls.bindGetter("qdb_expr_lookup_desc_size");
    private static final MethodHandle SIZE_OF_OUTPUT_DESC = NativeCalls.bindGetter("qdb_expr_output_desc_size");
    private static final MethodHandle SIZE_OF_SLOT_DESC = NativeCalls.bindGetter("qdb_expr_slot_desc_size");
    private static final MethodHandle SIZE_OF_SYMBOLS_DESC = NativeCalls.bindGetter("qdb_expr_symbols_desc_size");
    private static final MethodHandle SIZE_OF_VALUES_DESC = NativeCalls.bindGetter("qdb_expr_values_desc_size");
    private static final MethodHandle TESTABLE_COLUMNS = NativeCalls.bind("qdb_expr_testable_columns", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle TO_TOP = NativeCalls.bind("qdb_expr_to_top", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle TRUNCATE_ERRORS = NativeCalls.bind("qdb_expr_truncate_errors", JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle VALUES = NativeCalls.bindGetter("qdb_expr_values", JAVA_LONG);
    private static final MethodHandle VARIABLE_BYTES = NativeCalls.bindGetter("qdb_expr_variable_bytes", JAVA_LONG);

    private NativeExpressions() {
    }

    /**
     * Where a cast to a decimal of the cell error at {@code address} failed; the other casts to {@code type} tell no position.
     */
    private static ImplicitCastException at(ImplicitCastException e, long address, int type) {
        return ColumnType.isDecimal(type) ? e.position(position(address)) : e;
    }

    /**
     * Adds an error of {@code row}, which follows the rows of the others in {@code errors}, and returns the address where
     * the caller writes its {@code dataSize} bytes of data.
     */
    public static long addError(long errors, int row, int kind, long argument, int position, int dataSize) {
        try {
            return NativeCalls.check((long) ADD_ERROR.invokeExact(errors, row, kind, argument, position, dataSize));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Gives {@code state} the {@code count} {@link #SLOT_DESC_SIZE slots} of its execution at {@code slots}, by number. The
     * slots and the values they describe stay where they are, for all states of the execution, until {@code state} receives
     * others, is {@link #renewState renewed} or evaluates for the last time.
     */
    public static void bind(long state, long slots, int count) {
        try {
            NativeCalls.check((long) BIND.invokeExact(state, slots, count));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The exception of the cell error at {@code address}, other than {@link #ERROR_SERVER}, for the reader that raises it.
     */
    public static RuntimeException cellError(long address) {
        final int kind = Unsafe.getShort(address + CELL_ERROR_KIND_OFFSET) & 0xFFFF;
        final long a = Unsafe.getLong(address + CELL_ERROR_A_OFFSET);
        final int b = (int) Unsafe.getLong(address + CELL_ERROR_B_OFFSET);
        final int c = (int) Unsafe.getLong(address + CELL_ERROR_C_OFFSET);
        return switch (kind) {
            case ERROR_INCONVERTIBLE_CHAR -> ImplicitCastException.inconvertibleValue((char) a, b, c);
            case ERROR_INCONVERTIBLE_LONG -> at(ImplicitCastException.inconvertibleValue(a, b, c), address, c);
            case ERROR_INCONVERTIBLE_DOUBLE ->
                    at(ImplicitCastException.inconvertibleValue(Double.longBitsToDouble(a), b, c), address, c);
            case ERROR_INCONVERTIBLE_FLOAT -> {
                final StringSink text = new StringSink();
                text.put(Float.intBitsToFloat((int) a));
                yield at(ImplicitCastException.inconvertibleValue(text, b, c), address, c);
            }
            case ERROR_INCONVERTIBLE_DECIMAL -> inconvertibleDecimal(address);
            case ERROR_DECIMAL_OPERATION ->
                    decimalOperation((char) a, b, Unsafe.getLong(address + CELL_ERROR_C_OFFSET), position(address));
            case ERROR_DECIMAL_ROUNDING -> CairoException.nonCritical().position(position(address))
                    .put("'round' operation failed: Overflow in rounding: result exceeds ").put(ColumnType.nameOf((int) a));
            case ERROR_INVALID_COORDINATE -> CairoException.nonCritical().position(c)
                    .put(b == 0 ? "latitude must be between -90 and 90 [value=" : "longitude must be between -180 and 180 [value=")
                    .put(Double.longBitsToDouble(a)).put(']');
            case ERROR_INVALID_GEOHASH_PREFIX ->
                    CairoException.nonCritical().position(c).put("could not process geohash: ").put(GeoHashes.toString0(a, b));
            case ERROR_INVALID_IPV4 ->
                    ImplicitCastException.instance().put("invalid IPv4 format: ").put(asciiText(address));
            case ERROR_INVALID_NETWORK -> textError(address, "invalid argument: ");
            case ERROR_NEGATIVE_SUBSTRING_LENGTH ->
                    CairoException.nonCritical().put("negative substring length is not allowed");
            case ERROR_INCONVERTIBLE_TEXT -> inconvertibleText(address);
            case ERROR_TEXT_LIMIT -> textLimit((int) a, b, c);
            case ERROR_BAR_LIMIT -> CairoException.nonCritical().position((int) a)
                    .put("breached memory limit set for bar(DDDI) [maxWidth=").put(b).put(", requestedWidth=").put(c).put(']');
            case ERROR_ZERO_FIELD ->
                    CairoException.nonCritical().position((int) a).put("field position must not be zero");
            case ERROR_ARRAY_BUILD_SIZE, ERROR_ARRAY_CAST, ERROR_ARRAY_DIMENSION, ERROR_ARRAY_DIMENSIONS_DIFFER,
                 ERROR_ARRAY_INDEX_OVERFLOW,
                 ERROR_ARRAY_INDEX_ZERO, ERROR_ARRAY_MATRIX_LENGTHS, ERROR_ARRAY_NOT_MATRIX,
                 ERROR_ARRAY_NOT_ONE_DIMENSIONAL,
                 ERROR_ARRAY_PRICE_COUNT, ERROR_ARRAY_SHAPES_DIFFER, ERROR_ARRAY_SHAPES_INCOMPATIBLE,
                 ERROR_ARRAY_SLICE_BOUND_ZERO,
                 ERROR_ARRAY_SUB_SHAPE, ERROR_ARRAY_TOO_LARGE -> arrayError(kind, address);
            case ERROR_DIVISION_BY_ZERO -> new ArithmeticException("/ by zero");
            case ERROR_MESSAGE -> message(address);
            case ERROR_JSON_VALUE_SIZE -> CairoException.nonCritical()
                    .put("JSON UNNEST: value exceeds maximum size of ").put(a)
                    .put(" bytes for column '").put(new DirectUtf8String().of(Unsafe.getLong(address + CELL_ERROR_DATA_OFFSET),
                            Unsafe.getLong(address + CELL_ERROR_DATA_OFFSET) + Unsafe.getInt(address + CELL_ERROR_DATA_SIZE_OFFSET)))
                    .put("' at array index ").put(b);
            case ERROR_NEGATIVE_LIMIT -> LateralLimitFunctionFactory.negativeLimit(a);
            case ERROR_RANDOM_ARRAY_SIZE -> randomArraySize(address);
            case ERROR_NULL_STRIDE ->
                    CairoException.nonCritical().position((int) a).put("`null` is not a valid stride");
            case ERROR_NULL_ZONE -> CairoException.nonCritical().position((int) a)
                    .put(b == ZONE_IS_NULL ? "NULL timezone" : "timezone must not be null");
            case ERROR_INVALID_ZONE -> textError(address, "invalid timezone: ");
            case ERROR_INVALID_ZONE_OFFSET -> textError(address, "invalid offset: ");
            case ERROR_INTERVAL_BOUNDARIES ->
                    CairoException.nonCritical().position((int) a).put("invalid interval boundaries");
            case ERROR_INVALID_PERIOD ->
                    CairoException.nonCritical().position(b).put("invalid period [period=").put((char) a).put(']');
            // patterns and encodings
            case ERROR_BASE64_CHARACTER -> {
                final CairoException e = CairoException.nonCritical();
                yield a > 127
                        ? e.put("non-ascii character while decoding base64 [ch=").put((int) a).put(']')
                        : e.put("invalid base64 character [ch=").put((char) a).put(']');
            }
            case ERROR_BASE64_LENGTH -> CairoException.nonCritical()
                    .put("invalid base64 encoding [string=").putAsPrintable(data(address)).put(']');
            case ERROR_REGEX_STEPS -> CairoException.nonCritical()
                    .put("regular expression takes too many steps [limit=").put(a).put(']');
            case ERROR_REPLACE_FAILED -> CairoException.nonCritical()
                    .put("regexp_replace failed [position=").put((int) a)
                    .put(", ex=").put(data(address)).put(']');
            case ERROR_REPLACE_LENGTH -> CairoException.nonCritical()
                    .put("breached memory limit set for regexp_replace(SSS) [maxLength=").put(a).put(']');
            default -> CairoException.critical(0).put("unexpected native expression error [kind=").put(kind).put(']');
        };
    }

    /**
     * Whether a row of an expression of {@code program} can fail.
     */
    public static boolean canFail(long program) {
        try {
            return NativeCalls.check((long) CAN_FAIL.invokeExact(program)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether a row of an expression of {@code program} can fail on a value, excluding pure symbol interning.
     */
    public static boolean canFailRow(long program) {
        try {
            return NativeCalls.check((long) CAN_FAIL_ROW.invokeExact(program)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long cellErrorSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_CELL_ERROR.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long columnDescSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_COLUMN_DESC.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createProgram(long allocator, long program, int length) {
        try {
            return NativeCalls.check((long) CREATE_PROGRAM.invokeExact(allocator, program, length));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes a state of {@code program}, which takes its memory from {@code allocator}.
     */
    public static long createState(long program, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_STATE.invokeExact(program, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes memory for the outputs of evaluations, of any program, which is empty until the first. A
     * {@link #VALUES_DESC_SIZE description} of the last evaluation into the values stands at the address it returns.
     */
    public static long createValues(long allocator) {
        try {
            return NativeCalls.check((long) CREATE_VALUES.invokeExact(allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes the dictionaries of the SYMBOL results that {@code program} computes in one execution, empty ones, which take
     * their memory from {@code allocator}: the states of the execution {@link #shareDictionaries share} them.
     */
    public static long createDictionaries(long program, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_DICTIONARIES.invokeExact(program, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes a dictionary, an empty one, which takes its memory from {@code allocator}, for the programs of an execution
     * that {@link #giveDictionary get} it.
     */
    public static long createDictionary(long allocator) {
        try {
            return NativeCalls.check((long) CREATE_DICTIONARY.invokeExact(allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Lets go of {@code dictionaries}, which the states that share them keep.
     */
    public static void destroyDictionaries(long dictionaries) {
        try {
            DESTROY_DICTIONARIES.invokeExact(dictionaries);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Lets go of {@code dictionary}, which the programs that have it keep.
     */
    public static void destroyDictionary(long dictionary) {
        try {
            DESTROY_DICTIONARY.invokeExact(dictionary);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the {@link #SYMBOLS_DESC_SIZE description} of the dictionary of root {@code root} in
     * {@code dictionaries}, which stays the same as long as they live, or 0 for a root that computes no SYMBOL.
     */
    public static long dictionary(long dictionaries, int root) {
        try {
            return NativeCalls.check((long) DICTIONARY.invokeExact(dictionaries, root));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Has root {@code root} of the program of {@code dictionaries}, which computes a SYMBOL, take its keys from
     * {@code dictionary}, before any state shares {@code dictionaries}.
     */
    public static void giveDictionary(long dictionaries, int root, long dictionary) {
        try {
            NativeCalls.check((long) GIVE_DICTIONARY.invokeExact(dictionaries, root, dictionary));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyProgram(long program) {
        try {
            DESTROY_PROGRAM.invokeExact(program);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyState(long state) {
        try {
            DESTROY_STATE.invokeExact(state);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Adds a copy of the record at {@code error}, as that of {@code row}, which follows the rows of the others in {@code errors}.
     */
    public static void copyError(long errors, int row, long error) {
        try {
            NativeCalls.check((long) COPY_ERROR.invokeExact(errors, row, error));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Creates errors of the cells of one column, whose memory {@code allocator} provides.
     */
    public static long createErrors(long allocator) {
        try {
            return NativeCalls.check((long) CREATE_ERRORS.invokeExact(allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyErrors(long errors) {
        try {
            DESTROY_ERRORS.invokeExact(errors);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Forgets the errors of the rows from {@code row} on, and keeps the memory.
     */
    public static void truncateErrors(long errors, int row) {
        try {
            NativeCalls.check((long) TRUNCATE_ERRORS.invokeExact(errors, row));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyValues(long values) {
        try {
            DESTROY_VALUES.invokeExact(values);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The number of the {@link #errors} of the last evaluation into the values of {@code state}, or of {@link #open}.
     */
    public static int errorCount(long state) {
        return (int) Unsafe.getLong(values(state) + VALUES_DESC_ERROR_COUNT_OFFSET);
    }

    /**
     * The address of the {@link #CELL_ERROR_SIZE records} of those errors, by root, and within a root by row.
     */
    public static long errors(long state) {
        return Unsafe.getLong(values(state) + VALUES_DESC_ERRORS_OFFSET);
    }

    /**
     * Evaluates the program over the {@code rows} rows of the columns that {@code columns} describes, into the
     * {@link #values} of the state, without a memory limit, and returns the rows that completed.
     */
    public static int evaluate(long state, long columns, int columnCount, int rows) {
        long result = -1;
        while (result < 0) {
            result = evaluate(state, 0, columns, columnCount, rows, (int) ~result, false, 0);
        }
        return (int) result;
    }

    /**
     * Evaluates the program over the {@code rows} rows of the columns that {@code columns} describes, and returns the rows
     * that completed: those before the first that failed other than with an error of a value, see
     * {@link #VALUES_DESC_FAILURE_OFFSET}. Rows that take long, as those of some regular expressions do, may end the call
     * before all of them are done. It then returns the complement of the first row that another call goes on with, which has
     * all other arguments in common, so that the caller can see between them whether its query is cancelled.
     *
     * @param first  0 to start with a batch, or the row to go on with
     * @param values receives the outputs and their errors, or 0 for the {@link #values} of the state
     * @param isKept the outputs may last longer than the columns, so they point at none of their memory
     * @param share  the bytes that the values between the columns and the outputs may take: the engine evaluates as
     *               many rows at once as keep within them; 0 without a memory limit
     */
    public static long evaluate(long state, long values, long columns, int columnCount, int rows, int first, boolean isKept, long share) {
        try {
            return NativeCalls.check((long) EVALUATE.invokeExact(state, values, columns, columnCount, rows, first,
                    (byte) (isKept ? 1 : 0), share));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the rows of the {@code rows} rows of the columns that {@code columns} describes for which the program holds,
     * whose only expression is a BOOLEAN, to {@code target}, an array of an INT for each of the rows, in ascending order,
     * and returns how many there are in the low INT, and in the high INT the rows it is done with. Where these are not all,
     * as they take long, another call goes on with the others, see
     * {@link #evaluate(long, long, long, int, int, int, boolean, long)}. The rows end before the first that fails, whose
     * error is then the only one of the {@link #errors}. The operands of the ANDs at the top of the expression may evaluate
     * in another order than the query has them, when that takes less time and changes neither the rows nor the error.
     *
     * @param share          as for {@link #evaluate(long, long, long, int, int, int, boolean, long)}
     * @param proven         the operands that hold for every candidate, a bit for each of the first 64 in the order of the
     *                       query
     * @param candidates     the address of bits, from the lowest bit of the first word on, that are set for the candidates,
     *                       the only rows that can pass or fail; 0 when every row is one
     * @param firstCandidate the bit of the first row
     * @param isBackward     whether the bits of the rows after the first descend from that bit
     * @param isFromTail     whether the error is that of the last row that fails, for a reader of the last rows. The call
     *                       returns no rows then
     * @param done           what the call before returned, or 0 to start with a batch
     */
    public static long filter(long state, long columns, int columnCount, int rows, long share, long proven, long candidates, long firstCandidate,
                              boolean isBackward, boolean isFromTail, long done, long target) {
        try {
            return NativeCalls.check((long) FILTER.invokeExact(state, columns, columnCount, rows, share, proven, candidates, firstCandidate,
                    (byte) (isBackward ? 1 : 0), (byte) (isFromTail ? 1 : 0), Numbers.decodeHighInt(done), Numbers.decodeLowInt(done), target));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether the last evaluation of {@code state} took one row after another, as conditions decide which random calls a
     * row makes: the engine computes vectors where each condition reads either the row or one call. For tests, which see
     * no other trace of it.
     */
    public static boolean isByRow(long state) {
        try {
            return NativeCalls.check((long) IS_BY_ROW.invokeExact(state)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Gives the engine the JSON parser, which JSON_EXTRACT needs: a program with the operation follows the call. The
     * parser is the one of {@link SimdJsonParser}, in a library the engine's does not link. Another call changes nothing.
     */
    public static void linkJson() {
        final long api = SimdJsonParser.getNativeApi();
        try {
            NativeCalls.check((long) LINK_JSON.invokeExact(api));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Tells {@code state} the character that a pattern names, when that is why it failed to {@link #open}: the JVM has
     * the names. Returns false when the state opened or failed for another reason, and true when it is to open again.
     */
    public static boolean nameCharacter(long state) {
        if (errorCount(state) == 0) {
            return false;
        }
        final long address = errors(state);
        if ((Unsafe.getShort(address + CELL_ERROR_KIND_OFFSET) & 0xFFFF) != ERROR_REGEX_NAME) {
            return false;
        }
        int character;
        try {
            character = Character.codePointOf(data(address).toString());
        } catch (IllegalArgumentException e) {
            character = -1;
        }
        try {
            NativeCalls.check((long) NAME_CHARACTER.invokeExact(state, Unsafe.getLong(address + CELL_ERROR_DATA_OFFSET), Unsafe.getInt(address + CELL_ERROR_DATA_SIZE_OFFSET) / Character.BYTES, character));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
        return true;
    }

    /**
     * Whether the cell error at {@code address} is that of a function or a row source of ours, which holds its exception, see
     * {@link #ERROR_SERVER}.
     */
    public static boolean isServerError(long address) {
        return (Unsafe.getShort(address + CELL_ERROR_KIND_OFFSET) & 0xFFFF) == ERROR_SERVER;
    }

    /**
     * Prepares the kernels that depend on the slots, once {@code state} received them and before it evaluates. A
     * value no kernel can be prepared from is an error of row 0, see {@link #errors}, which fails the execution with
     * {@link #cellError}, unless {@link #nameCharacter} has the state open again.
     */
    public static void open(long state) {
        try {
            NativeCalls.check((long) OPEN.invokeExact(state));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long lookupDescSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_LOOKUP_DESC.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long outputDescSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_OUTPUT_DESC.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of an {@link #OUTPUT_DESC_SIZE output} for each root, of the last evaluation into the values of
     * {@code state}, which the next one writes again.
     */
    public static long outputs(long state) {
        return Unsafe.getLong(values(state) + VALUES_DESC_OUTPUTS_OFFSET);
    }

    /**
     * Registers the names of a locale, whose {@code size} bytes {@link NativeDateLocales} writes, and returns the number
     * programs name it by.
     */
    static int registerDateLocale(long address, long size) {
        try {
            return (int) NativeCalls.check((long) REGISTER_DATE_LOCALE.invokeExact(address, size));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Registers the sessions of the exchanges a server knows, whose {@code size} bytes {@link NativeTickCalendars}
     * writes, and returns the number programs name them by, the same one for the same bytes.
     */
    static int registerTickCalendars(long address, long size) {
        try {
            return (int) NativeCalls.check((long) REGISTER_TICK_CALENDARS.invokeExact(address, size));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Registers the rules of every time zone, before any locale: {@code size} bytes {@link NativeDateLocales} writes.
     */
    static void registerTimeZones(long address, long size) {
        try {
            NativeCalls.check((long) REGISTER_TIME_ZONES.invokeExact(address, size));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the two longs of the random sequence, those of an {@code Rnd}: the caller writes them before
     * {@link #open} and each evaluation of a program that draws random values, and reads them after it, so that the
     * sequence goes on in the {@code Rnd} of the execution.
     */
    public static long random(long state) {
        try {
            return NativeCalls.check((long) RANDOM.invokeExact(state));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The bytes that the values of varying sizes of the last evaluation into the values of {@code state} take, but for
     * those that point into its input, and the memory of those between the columns and the outputs, which the state keeps.
     */
    public static long variableBytes(long state) {
        try {
            return NativeCalls.check((long) VARIABLE_BYTES.invokeExact(state));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the execution of {@code state}: it forgets its values and its slots, and keeps their memory for the next
     * execution, but for {@code excess} bytes, or all that it has.
     */
    public static void renewState(long state, long excess) {
        try {
            NativeCalls.check((long) RENEW_STATE.invokeExact(state, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Forgets what {@code values} hold, and keeps their memory but for {@code excess} bytes, or all that they have.
     */
    public static void renewValues(long values, long excess) {
        try {
            NativeCalls.check((long) RENEW_VALUES.invokeExact(values, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The error of the query at {@code address} that a state recorded as it opened, such as a malformed pattern, or null
     * when it is that of a value, see {@link #cellError}.
     */
    public static @Nullable SqlException queryError(long address) {
        final int kind = Unsafe.getShort(address + CELL_ERROR_KIND_OFFSET) & 0xFFFF;
        final int position = (int) Unsafe.getLong(address + CELL_ERROR_A_OFFSET);
        final long b = Unsafe.getLong(address + CELL_ERROR_B_OFFSET);
        final long c = Unsafe.getLong(address + CELL_ERROR_C_OFFSET);
        return switch (kind) {
            case ERROR_BASE64_LIMIT -> SqlException.$(position, "maxLength has to be greater than 0");
            case ERROR_LIKE_ESCAPE ->
                    SqlException.parserErr(position, data(address), "LIKE pattern must not end with escape character");
            case ERROR_REGEX_GROUP -> SqlException.$(position, "no group ").put(b);
            case ERROR_REGEX_SYNTAX -> {
                final String text = data(address).toString();
                final String description = text.substring(0, (int) c);
                final String pattern = text.substring((int) c);
                yield SqlException.$(position + (int) b + 1, new PatternSyntaxException(description, pattern, (int) b).getMessage());
            }
            default -> null;
        };
    }

    /**
     * Has {@code state} take the keys of the SYMBOL results it computes from {@code dictionaries}, those of its program,
     * from the next {@link #open} on until it is {@link #renewState renewed}.
     */
    public static void shareDictionaries(long state, long dictionaries) {
        try {
            NativeCalls.check((long) SHARE_DICTIONARIES.invokeExact(state, dictionaries));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long slotDescSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_SLOT_DESC.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long symbolsDescSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_SYMBOLS_DESC.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes for each of the {@code count} operands of the ANDs at the top of {@code program}, in the order of the query,
     * the column whose Parquet dictionary can decide it, or -1, to the INTs at {@code target}. The columns of the program
     * before {@code columnCount} are those of a scan.
     */
    public static void testableColumns(long program, int columnCount, long target, int count) {
        try {
            NativeCalls.check((long) TESTABLE_COLUMNS.invokeExact(program, columnCount, target, count));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Rewinds what the kernels keep from row to row, such as the next value of a sequence, for another pass.
     */
    public static void toTop(long state) {
        try {
            NativeCalls.check((long) TO_TOP.invokeExact(state));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the {@link #VALUES_DESC_SIZE values} that {@code state} holds, which an evaluation without others
     * writes: the state keeps them in one place.
     */
    public static long values(long state) {
        try {
            return NativeCalls.check((long) VALUES.invokeExact(state));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long valuesDescSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_VALUES_DESC.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * {@link #text}, but each byte of a VARCHAR as {@link Utf8Sequence#asAsciiCharSequence} reads it.
     */
    private static CharSequence asciiText(long address) {
        if (Unsafe.getLong(address + CELL_ERROR_A_OFFSET) != ColumnType.VARCHAR) {
            return data(address);
        }
        final long data = Unsafe.getLong(address + CELL_ERROR_DATA_OFFSET);
        final StringSink sink = new StringSink();
        for (int i = 0, n = Unsafe.getInt(address + CELL_ERROR_DATA_SIZE_OFFSET); i < n; i++) {
            sink.put((char) Unsafe.getByte(data + i));
        }
        return sink;
    }

    /**
     * The exception of the error {@code kind} of an array operation, as the functions of the Java engine throw it.
     */
    private static CairoException arrayError(int kind, long address) {
        final long b = Unsafe.getLong(address + CELL_ERROR_B_OFFSET);
        final long c = Unsafe.getLong(address + CELL_ERROR_C_OFFSET);
        final long data = Unsafe.getLong(address + CELL_ERROR_DATA_OFFSET);
        // the dimensions of the shape in the data, or of two, of which the left one has b
        final long dims = Unsafe.getInt(address + CELL_ERROR_DATA_SIZE_OFFSET) / Integer.BYTES;
        final CairoException error = CairoException.nonCritical().position((int) Unsafe.getLong(address + CELL_ERROR_A_OFFSET));
        switch (kind) {
            case ERROR_ARRAY_BUILD_SIZE -> {
                if (b < 0) {
                    error.put("size must not be negative [size=").put(b).put(']');
                } else {
                    error.put("size exceeds maximum [size=").put(b).put(", max=").put(ArrayView.DIM_MAX_LEN).put(']');
                }
            }
            case ERROR_ARRAY_CAST ->
                    error.put("cannot cast array to lower dimension [from=").put(ColumnType.nameOf((int) b))
                            .put(" (").put(ColumnType.decodeArrayDimensionality((int) b)).put("D), to=").put(ColumnType.nameOf((int) c))
                            .put(" (").put(ColumnType.decodeArrayDimensionality((int) c))
                            .put("D)]. Use array flattening operation (e.g. 'flatten(arr)') instead");
            case ERROR_ARRAY_DIMENSION ->
                    error.put("array dimension out of bounds [dim=").put(b).put(", dims=").put(c).put(']');
            case ERROR_ARRAY_DIMENSIONS_DIFFER -> error.put("dimension mismatch");
            case ERROR_ARRAY_INDEX_OVERFLOW ->
                    error.put("int overflow on array index [dim=").put(b).put(", index=").put(c).put(']');
            case ERROR_ARRAY_INDEX_ZERO -> error.put("array index must be non-zero [dim=").put(b).put(", index=0]");
            case ERROR_ARRAY_MATRIX_LENGTHS ->
                    error.put("left array row length doesn't match right array column length [leftRowLen=")
                            .put(b).put(", rightColLen=").put(c).put(']');
            case ERROR_ARRAY_NOT_MATRIX ->
                    error.put(b == 0 ? "left" : "right").put(" array is not one or two-dimensional");
            case ERROR_ARRAY_NOT_ONE_DIMENSIONAL ->
                    error.put(b == 0 ? "array is not one-dimensional" : "not a one-dimensional array");
            case ERROR_ARRAY_PRICE_COUNT -> error.put("prices array length doesn't match sizes array length");
            case ERROR_ARRAY_SHAPES_DIFFER -> {
                if (dims != 2 * b) {
                    // the arrays of a bind variable, whose type does not tell the dimensions
                    error.put("arrays have different number of dimensions [dimsLeft=").put(b).put(", dimsRight=").put(dims - b).put(']');
                } else {
                    error.put("arrays have different shapes [leftShape=");
                    putShape(error, data, b).put(", rightShape=");
                    putShape(error, data + b * Integer.BYTES, dims - b).put(']');
                }
            }
            case ERROR_ARRAY_SHAPES_INCOMPATIBLE -> {
                error.put("arrays have incompatible shapes [leftShape=");
                putShape(error, data, b).put(", rightShape=");
                putShape(error, data + b * Integer.BYTES, dims - b).put(']');
            }
            case ERROR_ARRAY_SLICE_BOUND_ZERO -> error.put("array slice bounds must be non-zero [dim=").put(b)
                    .put(c == 0 ? ", lowerBound=0]" : ", upperBound=0]");
            case ERROR_ARRAY_SUB_SHAPE -> error.put("array shapes don't match");
            case ERROR_ARRAY_TOO_LARGE -> {
                error.put("array element count exceeds max [max=").put(b).put(", shape=");
                putShape(error, data, dims).put(']');
            }
            default -> throw new AssertionError(kind);
        }
        return error;
    }

    private static RuntimeException decimalOperation(char operator, int message, long number, int position) {
        final StringSink text = new StringSink();
        switch (message) {
            case DECIMAL_SCALE_ADJUSTMENT ->
                    text.put("Overflow in scale adjustment: multiplying by 10^").put(number).put(" exceeds 256-bit capacity");
            case DECIMAL_SUM_PRECISION -> text.put("Overflow in addition: result exceeds maximum precision");
            case DECIMAL_PRODUCT_PRECISION -> text.put("Overflow in multiplication: result exceeds maximum precision");
            case DECIMAL_PRODUCT_CAPACITY ->
                    text.put("Overflow in multiplication (").put(number / 1000).put("-bit × ").put(number % 1000)
                            .put("-bit): product exceeds 256-bit capacity");
            case DECIMAL_DIVISION_SCALE -> text.put("Overflow in division: resulting scale would exceed maximum (76)");
            case DECIMAL_DIVISION_BY_ZERO -> text.put("Division by zero");
            case DECIMAL_INVALID_SCALE -> text.put("Invalid scale: ").put(number);
            default -> text.put("unexpected native decimal error [message=").put(message).put(']');
        }
        if (operator == 0) {
            return NumericException.instance().put(text);
        }
        return CairoException.nonCritical().position(position).put('\'').put(operator).put("' operation failed: ").put(text);
    }

    private static RuntimeException inconvertibleDecimal(long address) {
        final long types = Unsafe.getLong(address + CELL_ERROR_E_OFFSET);
        final int from = (int) types;
        final int to = (int) (types >>> 32);
        final int scale = ColumnType.getDecimalScale(from);
        // a cast that keeps the scale fails on the digits alone, and shows the value without its point
        final boolean isUnscaled = ColumnType.isDecimal(to) && ColumnType.getDecimalScale(to) == scale;
        return ImplicitCastException.inconvertibleValue(new Decimal256(
                Unsafe.getLong(address + CELL_ERROR_A_OFFSET),
                Unsafe.getLong(address + CELL_ERROR_B_OFFSET),
                Unsafe.getLong(address + CELL_ERROR_C_OFFSET),
                Unsafe.getLong(address + CELL_ERROR_D_OFFSET),
                isUnscaled ? 0 : scale
        ), from, to).position(position(address));
    }

    private static RuntimeException inconvertibleText(long address) {
        final long types = Unsafe.getLong(address + CELL_ERROR_B_OFFSET);
        final int to = (int) (types >>> 32);
        final int position = ColumnType.isDecimal(to) ? position(address) : errorPosition(address);
        return ImplicitCastException.inconvertibleValue(errorText(address), (int) types, to).position(position);
    }

    private static int position(long address) {
        return Unsafe.getInt(address + CELL_ERROR_POSITION_OFFSET);
    }

    private static RuntimeException textLimit(int function, int limit, int required) {
        final String signature = switch (function) {
            case LIMITED_LPAD -> "lpad(SI)";
            case LIMITED_LPAD_FILL -> "lpad(SIS)";
            case LIMITED_LPAD_VARCHAR -> "lpad(ØI)";
            case LIMITED_LPAD_VARCHAR_FILL -> "lpad(ØIØ)";
            case LIMITED_REPLACE -> "replace(SSS)";
            case LIMITED_REPLACE_VARCHAR -> "replace(ØØØ)";
            case LIMITED_RPAD -> "rpad(SI)";
            case LIMITED_RPAD_FILL -> "rpad(SIS)";
            case LIMITED_RPAD_VARCHAR -> "rpad(ØI)";
            case LIMITED_RPAD_VARCHAR_FILL -> "rpad(ØIØ)";
            default -> "unknown";
        };
        final boolean isSize = function == LIMITED_REPLACE_VARCHAR;
        return CairoException.nonCritical().put("breached memory limit set for ").put(signature)
                .put(isSize ? " [maxSize=" : " [maxLength=").put(limit)
                .put(isSize ? ", requiredSize=" : ", requiredLength=").put(required).put(']');
    }

    /**
     * The text of the error at {@code address}, UTF-8 or UTF-16 as its {@code a} tells, see {@link #ERROR_INCONVERTIBLE_TEXT}.
     */
    private static CharSequence errorText(long address) {
        if (Unsafe.getLong(address + CELL_ERROR_A_OFFSET) != ColumnType.VARCHAR) {
            return data(address);
        }
        final long data = Unsafe.getLong(address + CELL_ERROR_DATA_OFFSET);
        final StringSink sink = new StringSink();
        Utf8s.utf8ToUtf16(data, data + Unsafe.getInt(address + CELL_ERROR_DATA_SIZE_OFFSET), sink);
        return sink;
    }

    /**
     * The data of the error at {@code address}, which is UTF-16.
     */
    private static StringSink data(long address) {
        final long data = Unsafe.getLong(address + CELL_ERROR_DATA_OFFSET);
        final StringSink sink = new StringSink();
        for (int i = 0, n = Unsafe.getInt(address + CELL_ERROR_DATA_SIZE_OFFSET); i < n; i += Character.BYTES) {
            sink.put(Unsafe.getChar(data + i));
        }
        return sink;
    }

    /**
     * The error of a value that Java computed, see {@link #ERROR_MESSAGE}.
     */
    private static RuntimeException message(long address) {
        final CharSequence message = data(address);
        final int position = position(address);
        return switch ((int) Unsafe.getLong(address + CELL_ERROR_A_OFFSET)) {
            case MESSAGE_IMPLICIT_CAST -> ImplicitCastException.instance().position(position).put(message);
            case MESSAGE_NUMERIC -> NumericException.instance().position(position).put(message);
            default -> CairoException.nonCritical().position(position).put(message);
        };
    }

    /**
     * Appends the shape of {@code dims} INT lengths at {@code address}.
     */
    private static CairoException putShape(CairoException error, long address, long dims) {
        error.put('[');
        for (long i = 0; i < dims; i++) {
            if (i > 0) {
                error.put(',');
            }
            error.put(Unsafe.getInt(address + (i << 2)));
        }
        return error.put(']');
    }

    /**
     * The exception {@code MutableArray} throws for a shape of too many elements.
     */
    private static RuntimeException randomArraySize(long address) {
        final long lengths = Unsafe.getLong(address + CELL_ERROR_DATA_OFFSET);
        final IntList shape = new IntList();
        for (int i = 0, n = Unsafe.getInt(address + CELL_ERROR_DATA_SIZE_OFFSET); i < n; i += Integer.BYTES) {
            shape.add(Unsafe.getInt(lengths + i));
        }
        return CairoException.nonCritical().position((int) Unsafe.getLong(address + CELL_ERROR_A_OFFSET))
                .put("array element count exceeds max [max=").put(Unsafe.getLong(address + CELL_ERROR_B_OFFSET))
                .put(", shape=").put(shape)
                .put(']');
    }

    /**
     * The position a cell error with a text tells.
     */
    private static int errorPosition(long address) {
        return (int) Unsafe.getLong(address + CELL_ERROR_C_OFFSET);
    }

    private static CairoException textError(long address, String message) {
        return CairoException.nonCritical().position(errorPosition(address)).put(message).put(errorText(address));
    }
}
