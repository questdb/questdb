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

package io.questdb.griffin.engine.functions.array;

import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.FlatArrayView;
import io.questdb.std.Numbers;

public final class DoubleArrayReduction {
    private final Operation op;
    private int count;
    private double correction;
    private double value;

    public DoubleArrayReduction(Operation op) {
        this.op = op;
    }

    public double apply(ArrayView array) {
        if (array.isNull()) {
            return op == Operation.COUNT ? 0 : Double.NaN;
        }
        if (array.isVanilla()) {
            final FlatArrayView flat = array.flatView();
            final int start = array.getFlatViewOffset();
            final int length = array.getFlatViewLength();
            return switch (op) {
                case AVG -> flat.avgDouble(start, length);
                case COUNT -> flat.countDouble(start, length);
                case MAX -> flat.maxDouble(start, length);
                case MIN -> flat.minDouble(start, length);
                case SUM -> flat.sumDouble(start, length);
                case STDDEV_POP, STDDEV_SAMP -> {
                    reset();
                    for (int i = start, end = start + length; i < end; i++) {
                        final double element = flat.getDoubleAtAbsIndex(i);
                        if (Numbers.isFinite(element)) {
                            addVariance(element);
                        }
                    }
                    yield standardDeviation();
                }
            };
        }
        reset();
        reduce(array, 0, 0);
        return switch (op) {
            case AVG -> value / count;
            case COUNT -> count;
            case MAX, MIN -> Numbers.isFinite(value) ? value : Double.NaN;
            case STDDEV_POP, STDDEV_SAMP -> standardDeviation();
            case SUM -> value;
        };
    }

    private void add(double element) {
        switch (op) {
            case AVG -> {
                value += element;
                count++;
            }
            case COUNT -> count++;
            case MAX -> {
                if (element > value) {
                    value = element;
                }
            }
            case MIN -> {
                if (element < value) {
                    value = element;
                }
            }
            case STDDEV_POP, STDDEV_SAMP -> addVariance(element);
            case SUM -> {
                if (correction == 0 && Numbers.isNull(value)) {
                    value = 0;
                }
                final double y = element - correction;
                final double sum = value + y;
                correction = sum - value - y;
                value = sum;
            }
        }
    }

    private void addVariance(double element) {
        final double oldMean = value;
        value += (element - value) / ++count;
        correction += (element - value) * (element - oldMean);
    }

    private void reduce(ArrayView array, int dimension, int index) {
        final int length = array.getDimLen(dimension);
        final int stride = array.getStride(dimension);
        if (dimension == array.getDimCount() - 1) {
            for (int i = 0; i < length; i++, index += stride) {
                final double element = array.getDouble(index);
                if (Numbers.isFinite(element)) {
                    add(element);
                }
            }
        } else {
            for (int i = 0; i < length; i++, index += stride) {
                reduce(array, dimension + 1, index);
            }
        }
    }

    private void reset() {
        count = 0;
        correction = 0;
        value = switch (op) {
            case SUM -> Double.NaN;
            case MIN -> Double.POSITIVE_INFINITY;
            case MAX -> Double.NEGATIVE_INFINITY;
            default -> 0;
        };
    }

    private double standardDeviation() {
        final int divisor = op == Operation.STDDEV_POP ? count : count - 1;
        return divisor > 0 ? Math.sqrt(Math.max(0, correction / divisor)) : Double.NaN;
    }

    public enum Operation {
        AVG, COUNT, MAX, MIN, STDDEV_POP, STDDEV_SAMP, SUM
    }
}
