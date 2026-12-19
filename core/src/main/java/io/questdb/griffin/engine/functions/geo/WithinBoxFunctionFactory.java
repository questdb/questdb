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

package io.questdb.griffin.engine.functions.geo;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

/**
 * Returns true if point (x, y) is within the bounding box defined by
 * (min_x, min_y) to (max_x, max_y), inclusive.
 * <p>
 * Signature: within_box(x, y, min_x, min_y, max_x, max_y)
 * <p>
 * Edge cases:
 * <ul>
 *   <li>Returns false if any input is NaN</li>
 *   <li>Returns true if point is exactly on the boundary (inclusive)</li>
 *   <li>Returns false if box is inverted (min > max)</li>
 *   <li>Returns false if point coordinate is -0.0 and box boundary is +0.0 (rare edge case)</li>
 * </ul>
 */
@SuppressWarnings("unused")
public class WithinBoxFunctionFactory implements FunctionFactory {
    // Threshold for NaN detection: values with (bits & 0x7FFFFFFFFFFFFFFF) > this are NaN
    private static final long INF_BITS = 0x7FF0000000000000L;

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        if (args.getQuick(2) instanceof ConstantExpression minXExpr
                && args.getQuick(3) instanceof ConstantExpression minYExpr
                && args.getQuick(4) instanceof ConstantExpression maxXExpr
                && args.getQuick(5) instanceof ConstantExpression maxYExpr) {
            final double minX = minXExpr.getDouble();
            final double minY = minYExpr.getDouble();
            final double maxX = maxXExpr.getDouble();
            final double maxY = maxYExpr.getDouble();
            if (Numbers.isNull(minX) || Numbers.isNull(minY) || Numbers.isNull(maxX) || Numbers.isNull(maxY)
                    || minX > maxX || minY > maxY) {
                return bindContext.nextConstant().ofBoolean(false, position);
            }
        }
        return null;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        final Function xFunc = args.getQuick(0);
        final Function yFunc = args.getQuick(1);
        final Function minXFunc = args.getQuick(2);
        final Function minYFunc = args.getQuick(3);
        final Function maxXFunc = args.getQuick(4);
        final Function maxYFunc = args.getQuick(5);

        // Optimization: if bounding box is constant, pre-validate and use optimized function
        if (minXFunc.isConstant() && minYFunc.isConstant() && maxXFunc.isConstant() && maxYFunc.isConstant()) {
            final double minX = minXFunc.getDouble(null);
            final double minY = minYFunc.getDouble(null);
            final double maxX = maxXFunc.getDouble(null);
            final double maxY = maxYFunc.getDouble(null);

            // Check for NaN or inverted box - if invalid, always return false
            if (Numbers.isNull(minX) || Numbers.isNull(minY) || Numbers.isNull(maxX) || Numbers.isNull(maxY)
                    || minX > maxX || minY > maxY) {
                Misc.freeObjList(args);
                return BooleanConstant.FALSE;
            }

            Misc.free(minXFunc);
            Misc.free(minYFunc);
            Misc.free(maxXFunc);
            Misc.free(maxYFunc);
            return new ConstBoxGeoWithinBoxFunction(xFunc, yFunc, minX, minY, maxX, maxY);
        }

        return new GeoWithinBoxFunction(xFunc, yFunc, minXFunc, minYFunc, maxXFunc, maxYFunc);
    }

    @Override
    public String getSignature() {
        return "within_box(DDDDDD)";
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    /**
     * Branchless check if point (x, y) is within box [minX, maxX] x [minY, maxY].
     * Returns true if inside (inclusive), false if outside or any value is NaN.
     */
    private static boolean isWithinBox(double x, double y, double minX, double minY, double maxX, double maxY) {
        // Compute boundary differences
        final double dx1 = x - minX;
        final double dx2 = maxX - x;
        final double dy1 = y - minY;
        final double dy2 = maxY - y;

        // Convert to raw bits for branchless comparison
        final long b1 = Double.doubleToRawLongBits(dx1);
        final long b2 = Double.doubleToRawLongBits(dx2);
        final long b3 = Double.doubleToRawLongBits(dy1);
        final long b4 = Double.doubleToRawLongBits(dy2);

        // Sign check: OR propagates sign bit. Result < 0 if ANY difference is negative.
        final long signCheck = b1 | b2 | b3 | b4;

        // NaN check: A value is NaN iff (bits & 0x7FFFFFFFFFFFFFFF) > INF_BITS.
        // We compute INF_BITS - (bits & 0x7FFFFFFFFFFFFFFF), which is < 0 for NaN.
        // OR propagates negativity: result < 0 if ANY difference is NaN.
        final long n1 = INF_BITS - (b1 & 0x7FFFFFFFFFFFFFFFL);
        final long n2 = INF_BITS - (b2 & 0x7FFFFFFFFFFFFFFFL);
        final long n3 = INF_BITS - (b3 & 0x7FFFFFFFFFFFFFFFL);
        final long n4 = INF_BITS - (b4 & 0x7FFFFFFFFFFFFFFFL);
        final long nanCheck = n1 | n2 | n3 | n4;

        // Point is inside iff both checks pass (both >= 0).
        // OR propagates sign bit: (a | b) >= 0 iff both a >= 0 and b >= 0.
        return (signCheck | nanCheck) >= 0;
    }

    /**
     * Optimized function for the common case where bounding box is constant.
     * Pre-validates box at construction and stores bounds as primitives.
     */
    private static class ConstBoxGeoWithinBoxFunction extends BooleanFunction implements BinaryFunction {
        private final double maxX;
        private final double maxY;
        private final double minX;
        private final double minY;
        private final Function xFunc;
        private final Function yFunc;

        public ConstBoxGeoWithinBoxFunction(
                Function xFunc,
                Function yFunc,
                double minX,
                double minY,
                double maxX,
                double maxY
        ) {
            this.xFunc = xFunc;
            this.yFunc = yFunc;
            this.minX = minX;
            this.minY = minY;
            this.maxX = maxX;
            this.maxY = maxY;
        }

        @Override
        public boolean getBool(Record rec) {
            return isWithinBox(xFunc.getDouble(rec), yFunc.getDouble(rec), minX, minY, maxX, maxY);
        }

        @Override
        public Function getLeft() {
            return xFunc;
        }

        @Override
        public String getName() {
            return "within_box";
        }

        @Override
        public Function getRight() {
            return yFunc;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("within_box(")
                    .val(xFunc).val(',')
                    .val(yFunc).val(',')
                    .val(minX).val(',')
                    .val(minY).val(',')
                    .val(maxX).val(',')
                    .val(maxY).val(')');
        }
    }

    private static class GeoWithinBoxFunction extends BooleanFunction implements MultiArgFunction {
        private final ObjList<Function> args;
        private final Function maxXFunc;
        private final Function maxYFunc;
        private final Function minXFunc;
        private final Function minYFunc;
        private final Function xFunc;
        private final Function yFunc;

        public GeoWithinBoxFunction(
                Function xFunc,
                Function yFunc,
                Function minXFunc,
                Function minYFunc,
                Function maxXFunc,
                Function maxYFunc
        ) {
            this.xFunc = xFunc;
            this.yFunc = yFunc;
            this.minXFunc = minXFunc;
            this.minYFunc = minYFunc;
            this.maxXFunc = maxXFunc;
            this.maxYFunc = maxYFunc;
            this.args = new ObjList<>(6);
            this.args.add(xFunc);
            this.args.add(yFunc);
            this.args.add(minXFunc);
            this.args.add(minYFunc);
            this.args.add(maxXFunc);
            this.args.add(maxYFunc);
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public boolean getBool(Record rec) {
            return isWithinBox(
                    xFunc.getDouble(rec),
                    yFunc.getDouble(rec),
                    minXFunc.getDouble(rec),
                    minYFunc.getDouble(rec),
                    maxXFunc.getDouble(rec),
                    maxYFunc.getDouble(rec)
            );
        }

        @Override
        public String getName() {
            return "within_box";
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("within_box(")
                    .val(xFunc).val(',')
                    .val(yFunc).val(',')
                    .val(minXFunc).val(',')
                    .val(minYFunc).val(',')
                    .val(maxXFunc).val(',')
                    .val(maxYFunc).val(')');
        }
    }
}
