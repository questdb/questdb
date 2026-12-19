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

import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimal64;
import io.questdb.std.Unsafe;

import java.math.RoundingMode;

/**
 * The DECIMAL arithmetic that the kernels of aggregates and windows share over the values and the accumulators they
 * keep in native state, highest limb first: the additions of the 128- and 256-bit two's-complement accumulators, as
 * Decimal128 and Decimal256 add without a check, modulo 2^128 and 2^256; the order of unscaled values, by which min()
 * and max() compare; and the division of a sum by its count that avg() makes.
 */
final class DecimalLimbs {
    private DecimalLimbs() {
    }

    /**
     * Adds the 128 bits of {@code high} and {@code low} to the 128 bits at {@code address}, modulo 2^128.
     */
    static void add128(long address, long high, long low) {
        final long current = Unsafe.getLong(address + 8);
        final long sum = current + low;
        Unsafe.putLong(address + 8, sum);
        Unsafe.putLong(address, Unsafe.getLong(address) + (Long.compareUnsigned(sum, current) < 0 ? 1 : 0) + high);
    }

    /**
     * Adds {@code carry}, 0 or 1, and the 256 bits of {@code hh}, {@code hl}, {@code lh} and {@code ll} to the 256 bits
     * at {@code address}, modulo 2^256: a carry of 1 with the complement of a value subtracts the value.
     */
    static void add256(long address, long hh, long hl, long lh, long ll, long carry) {
        final long ll0 = Unsafe.getLong(address + 24);
        final long ll1 = ll0 + ll + carry;
        carry = carryOf(ll0, ll1, carry);
        final long lh0 = Unsafe.getLong(address + 16);
        final long lh1 = lh0 + lh + carry;
        carry = carryOf(lh0, lh1, carry);
        final long hl0 = Unsafe.getLong(address + 8);
        final long hl1 = hl0 + hl + carry;
        carry = carryOf(hl0, hl1, carry);
        Unsafe.putLong(address, Unsafe.getLong(address) + hh + carry);
        Unsafe.putLong(address + 8, hl1);
        Unsafe.putLong(address + 16, lh1);
        Unsafe.putLong(address + 24, ll1);
    }

    /**
     * The average of {@code count} values, a positive count, whose sum at {@code scale} is {@code sum}: their quotient at
     * that scale with HALF_EVEN rounding, through {@code scratch}, as legacy's avg() of values whose sum is a long
     * divides it. A quotient at the sum's scale by a positive count fits the sum, so the division cannot fail.
     */
    static long average64(Decimal64 scratch, long sum, int scale, long count) {
        scratch.of(sum, scale);
        scratch.divide(count, 0, scale, RoundingMode.HALF_EVEN);
        return scratch.getValue();
    }

    /**
     * Writes into {@code scratch} the average of {@code count} values, a positive count, whose 128-bit sum at
     * {@code scale} is {@code high} and {@code low}: their quotient at that scale with HALF_EVEN rounding, as legacy's
     * avg() of values whose sum takes 128 bits divides it, which cannot fail as {@link #average64} cannot.
     */
    static void average128(Decimal128 scratch, long high, long low, int scale, long count) {
        scratch.ofRaw(high, low);
        scratch.setScale(scale);
        scratch.divide(0, count, 0, scale, RoundingMode.HALF_EVEN);
    }

    /**
     * Divides {@code sum}, the 256-bit sum of {@code count} values, a positive count, at {@code scale}, by the count
     * into {@code resultScale} with HALF_EVEN rounding, as legacy's avg() of values whose sum takes 256 bits divides
     * it; throws {@link io.questdb.std.NumericException} where the quotient takes more than 76 digits.
     */
    static void average256(Decimal256 sum, int scale, long count, int resultScale) {
        sum.setScale(scale);
        sum.divide(0, 0, 0, count, 0, resultScale, RoundingMode.HALF_EVEN);
    }

    /**
     * Compares the unscaled DECIMAL value of {@code 1 << shift} bytes at {@code a} with the one at {@code b}, by their
     * signed order, as legacy's min() and max() of every width compare: a sign-extended long up to 64 bits, two limbs
     * for 128 bits and four for 256.
     */
    static int compare(long a, long b, int shift) {
        return switch (shift) {
            case 4 -> Decimal128.compare(Unsafe.getLong(a), Unsafe.getLong(a + 8), Unsafe.getLong(b), Unsafe.getLong(b + 8));
            case 5 -> Decimal256.compare(Unsafe.getLong(a), Unsafe.getLong(a + 8), Unsafe.getLong(a + 16), Unsafe.getLong(a + 24),
                    Unsafe.getLong(b), Unsafe.getLong(b + 8), Unsafe.getLong(b + 16), Unsafe.getLong(b + 24));
            default -> Long.compare(read(a, shift), read(b, shift));
        };
    }

    /**
     * The unscaled DECIMAL value of {@code 1 << shift} bytes, at most 8, at {@code address}, sign-extended.
     */
    static long read(long address, int shift) {
        return switch (shift) {
            case 0 -> Unsafe.getByte(address);
            case 1 -> Unsafe.getShort(address);
            case 2 -> Unsafe.getInt(address);
            default -> Unsafe.getLong(address);
        };
    }

    /**
     * The carry out of the sum {@code sum} of {@code augend}, another limb and {@code carry}.
     */
    private static long carryOf(long augend, long sum, long carry) {
        final int comparison = Long.compareUnsigned(sum, augend);
        return comparison < 0 || comparison == 0 && carry != 0 ? 1 : 0;
    }
}
