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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DerivedArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.vm.api.MemoryA;

public enum DoubleArrayMath {
    ADD, DIV, MUL, SUB;

    public ArrayView binary(ArrayView left, ArrayView right, DirectArray out, DerivedArrayView leftView, DerivedArrayView rightView, int type, int position) {
        if (left.isNull() || right.isNull()) {
            out.ofNull();
            return out;
        }
        final int rowType = ColumnType.isArrayWithWeakDims(type)
                ? ColumnType.encodeArrayType(ColumnType.DOUBLE, Math.max(left.getDimCount(), right.getDimCount()))
                : type;
        if (out.getType() != rowType) {
            out.setType(rowType);
        }
        if (left.shapeDiffers(right)) {
            DerivedArrayView.computeBroadcastShape(left, right, out.getShape(), position);
            if (left.shapeDiffers(out)) {
                leftView.of(left);
                leftView.broadcast(out.getShape());
                left = leftView;
            }
            if (right.shapeDiffers(out)) {
                rightView.of(right);
                rightView.broadcast(out.getShape());
                right = rightView;
            }
        } else {
            out.copyShapeFrom(left);
        }
        out.applyShape();
        if (left.isVanilla() && right.isVanilla()) {
            for (int i = 0, n = left.getFlatViewLength(); i < n; i++) {
                out.putDouble(i, apply(left.getDouble(i), right.getDouble(i)));
            }
        } else {
            binary(left, right, 0, 0, 0, out.startMemoryA());
        }
        return out;
    }

    public ArrayView scalar(ArrayView array, double scalar, boolean scalarFirst, DirectArray out) {
        final MemoryA memory = out.copyShapeAndStartMemoryA(array);
        if (array.isVanilla()) {
            for (int i = 0, n = array.getFlatViewLength(); i < n; i++) {
                final double element = array.getDouble(i);
                memory.putDouble(scalarFirst ? apply(scalar, element) : apply(element, scalar));
            }
        } else {
            scalar(array, 0, 0, scalar, scalarFirst, memory);
        }
        return out;
    }

    private double apply(double a, double b) {
        return switch (this) {
            case ADD -> a + b;
            case DIV -> a / b;
            case MUL -> a * b;
            case SUB -> a - b;
        };
    }

    private void binary(ArrayView a, ArrayView b, int dim, int ai, int bi, MemoryA out) {
        final int as = a.getStride(dim);
        final int bs = b.getStride(dim);
        for (int i = 0, n = a.getDimLen(dim); i < n; i++, ai += as, bi += bs) {
            if (dim + 1 == a.getDimCount()) {
                out.putDouble(apply(a.getDouble(ai), b.getDouble(bi)));
            } else {
                binary(a, b, dim + 1, ai, bi, out);
            }
        }
    }

    private void scalar(ArrayView a, int dim, int index, double scalar, boolean first, MemoryA out) {
        final int stride = a.getStride(dim);
        for (int i = 0, n = a.getDimLen(dim); i < n; i++, index += stride) {
            if (dim + 1 == a.getDimCount()) {
                final double element = a.getDouble(index);
                out.putDouble(first ? apply(scalar, element) : apply(element, scalar));
            } else {
                scalar(a, dim + 1, index, scalar, first, out);
            }
        }
    }
}
