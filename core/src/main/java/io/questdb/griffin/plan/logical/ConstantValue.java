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
import io.questdb.cairo.arr.ArrayView;
import io.questdb.std.BinarySequence;
import io.questdb.std.ByteList;
import io.questdb.std.DoubleList;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;

/**
 * The value of a constant array or BINARY expression that a {@link ConstantExpression} does not hold, as the function
 * code generation builds for the expression reads it, see
 * {@link io.questdb.griffin.BindCallContext#readConstantValue}: a DOUBLE array as its type, shape and elements in
 * row-major order, and a BINARY as its bytes. It compares as = compares the values the functions read, see
 * {@link #isEqualArray} and {@link #isEqualBinary}.
 */
public final class ConstantValue implements Mutable {
    private final ByteList bytes = new ByteList();
    private final DoubleList elements = new DoubleList();
    private final IntList shape = new IntList();
    private boolean isUntypedEmpty;
    private boolean isVanilla;
    private int type = ColumnType.UNDEFINED;

    @Override
    public void clear() {
        bytes.clear();
        elements.clear();
        shape.clear();
        isUntypedEmpty = false;
        isVanilla = false;
        type = ColumnType.UNDEFINED;
    }

    public int getDimCount() {
        return shape.size();
    }

    public int getDimLen(int dimension) {
        return shape.getQuick(dimension);
    }

    public int getType() {
        return type;
    }

    /**
     * Whether the value is a NULL, which this class holds as the NULL type: an array the function reads as
     * {@link ArrayView#isNull()}, or a NULL BINARY.
     */
    public boolean isNull() {
        return ColumnType.isNull(type);
    }

    /**
     * Whether = finds the two arrays equal, as {@link ArrayView#arrayEquals} does: the same type and shape, and either
     * empty, or elements pairwise equal, compared with {@link Numbers#equals(double, double)} when both arrays are
     * vanilla, see {@link ArrayView#isVanilla()}, and with == otherwise.
     */
    public boolean isEqualArray(ConstantValue that) {
        if (type != that.type || !isSameShape(that)) {
            return false;
        }
        for (int i = 0, n = shape.size(); i < n; i++) {
            if (shape.getQuick(i) == 0) {
                return true;
            }
        }
        final boolean isTolerant = isVanilla && that.isVanilla;
        for (int i = 0, n = elements.size(); i < n; i++) {
            final double left = elements.getQuick(i);
            final double right = that.elements.getQuick(i);
            if (isTolerant ? !Numbers.equals(left, right) : left != right) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether = finds the two BINARY values equal: the same bytes.
     */
    public boolean isEqualBinary(ConstantValue that) {
        final int n = bytes.size();
        if (n != that.bytes.size()) {
            return false;
        }
        for (int i = 0; i < n; i++) {
            if (bytes.getQuick(i) != that.bytes.getQuick(i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the array is the empty array of no element type that an
     * {@link io.questdb.griffin.engine.functions.constants.ArrayConstant} holds, which takes the type its consumer
     * assigns, see {@link io.questdb.griffin.engine.functions.constants.ArrayConstant#isUntypedEmpty}.
     */
    public boolean isUntypedEmpty() {
        return isUntypedEmpty;
    }

    /**
     * Reads a DOUBLE array, or an array of no element type; returns false for an array of another element type, which
     * this class does not hold.
     */
    public boolean ofArray(ArrayView array, boolean isUntypedEmpty) {
        clear();
        if (array.isNull()) {
            type = ColumnType.NULL;
            return true;
        }
        final short elementType = array.getElemType();
        if (elementType != ColumnType.DOUBLE && elementType != ColumnType.UNDEFINED) {
            return false;
        }
        type = array.getType();
        this.isUntypedEmpty = isUntypedEmpty;
        isVanilla = array.isVanilla();
        final int dims = array.getDimCount();
        for (int i = 0; i < dims; i++) {
            shape.add(array.getDimLen(i));
        }
        if (!array.isEmpty()) {
            addElements(array, 0, 0);
        }
        return true;
    }

    /**
     * Reads a BINARY; a null sequence is the NULL BINARY.
     */
    public boolean ofBinary(BinarySequence binary) {
        clear();
        if (binary == null) {
            type = ColumnType.NULL;
            return true;
        }
        final long length = binary.length();
        if (length > Integer.MAX_VALUE) {
            return false;
        }
        type = ColumnType.BINARY;
        for (int i = 0; i < length; i++) {
            bytes.add(binary.byteAt(i));
        }
        return true;
    }

    /**
     * Sets the type of the array, as a consumer assigns a type to the untyped empty array, see {@link #isUntypedEmpty}.
     */
    public void ofType(int type) {
        this.type = type;
    }

    private void addElements(ArrayView array, int dim, int flatIndex) {
        final int count = array.getDimLen(dim);
        final int stride = array.getStride(dim);
        final boolean isDeepest = dim == array.getDimCount() - 1;
        for (int i = 0; i < count; i++) {
            if (isDeepest) {
                elements.add(array.getDouble(flatIndex));
            } else {
                addElements(array, dim + 1, flatIndex);
            }
            flatIndex += stride;
        }
    }

    private boolean isSameShape(ConstantValue that) {
        final int dims = shape.size();
        // the type gives the number of dimensions
        assert dims == that.shape.size();
        for (int i = 0; i < dims; i++) {
            if (shape.getQuick(i) != that.shape.getQuick(i)) {
                return false;
            }
        }
        return true;
    }
}
