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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.geo.GeoCoordinates;
import io.questdb.griffin.engine.functions.geo.GeoWithinRadiusLatLonFunctionFactory;
import io.questdb.griffin.engine.functions.geo.WithinBoxFunctionFactory;
import io.questdb.griffin.engine.functions.geo.WithinRadiusFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.LongList;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;

final class BatchGeo {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ObjList<FixedWidthKernel> args = new ObjList<>(call.getArgumentCount());
        args.setPos(call.getArgumentCount());
        for (int i = 0; i < args.size(); i++) {
            args.setQuick(i, owner.argument(call.argumentAt(i), ColumnType.DOUBLE, input));
        }
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        return switch (operation) {
            case WITHIN_BOX -> row -> WithinBoxFunctionFactory.isWithinBox(args.getQuick(0).getDouble(row), args.getQuick(1).getDouble(row),
                    args.getQuick(2).getDouble(row), args.getQuick(3).getDouble(row), args.getQuick(4).getDouble(row), args.getQuick(5).getDouble(row)) ? 1 : 0;
            case WITHIN_RADIUS -> row -> {
                final double radius = args.getQuick(4).getDouble(row);
                return radius < 0 ? 0 : WithinRadiusFunctionFactory.isWithinRadius(args.getQuick(0).getDouble(row), args.getQuick(1).getDouble(row),
                        args.getQuick(2).getDouble(row), args.getQuick(3).getDouble(row), radius * radius) ? 1 : 0;
            };
            case GEO_DISTANCE_METERS -> distance(call, args, owner);
            case GEO_WITHIN_RADIUS_LATLON -> radius(call, args, owner);
            default -> throw new AssertionError(operation);
        };
    }

    static FixedWidthKernel within(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final int type = call.argumentAt(0).getDataType();
        if (type == ColumnType.NULL) {
            return new BatchOperands.Constant(0);
        }
        final FixedWidthKernel left = owner.value(call.argumentAt(0), input);
        final int count = call.getArgumentCount() - 1;
        final int[] types = new int[count];
        boolean allFixed = true;
        boolean allConstants = true;
        for (int i = 0; i < count; i++) {
            final BoundExpression arg = call.argumentAt(i + 1);
            types[i] = arg.getDataType();
            allFixed &= (arg.getFunctionFlags() & (BoundExpression.RUNTIME_CONSTANT | BoundExpression.CONSTANT)) != 0 && owner.isRowIndependent(arg);
            allConstants &= (arg.getFunctionFlags() & BoundExpression.CONSTANT) != 0;
        }
        if (!allFixed || allConstants && call.argumentAt(0) instanceof ConstantExpression) {
            final ObjList<FixedWidthKernel> prefix = new ObjList<>(count);
            for (int i = 0; i < count; i++) {
                prefix.add(owner.value(call.argumentAt(i + 1), input));
            }
            return row -> {
                final long geo = left.get(row);
                for (int i = 0; i < count; i++) {
                    if (SqlUtil.implicitCastGeoHashAsGeoHash(geo, type, types[i]) == prefix.getQuick(i).get(row)) {
                        return 1;
                    }
                }
                return 0;
            };
        }
        // the prefixes do not change within an execution, so they normalize into masks once
        final boolean allowUnnormalized = allConstants;
        final LongList prefixes = new LongList(count);
        final LongList masks = new LongList(2 * count);
        final int position = call.getArgumentPosition(0);
        owner.prepare(call, 1, count + 1, (values, positions) -> {
            prefixes.clear();
            masks.clear();
            for (int i = 0; i < count; i++) {
                prefixes.add(GeoHashes.getGeoLong(types[i], values.getQuick(i + 1), null));
            }
            for (int i = 0; i < count; i++) {
                final long hash = prefixes.getQuick(i);
                try {
                    GeoHashes.addNormalizedGeoPrefix(hash, types[i], type, masks);
                } catch (NumericException e) {
                    if (allowUnnormalized) {
                        masks.clear();
                        return;
                    }
                    throw CairoException.nonCritical().position(position).put("could not process geohash: ").put(GeoHashes.toString0(hash, types[i]));
                }
            }
        });
        return row -> {
            final long hash = left.get(row);
            if (masks.size() == 0) {
                // a constant prefix that does not normalize compares as the hash it is
                for (int i = 0; i < count; i++) {
                    if (SqlUtil.implicitCastGeoHashAsGeoHash(hash, type, types[i]) == prefixes.getQuick(i)) {
                        return 1;
                    }
                }
                return 0;
            }
            for (int i = 0, n = masks.size(); i < n; i += 2) {
                if ((hash & masks.getQuick(i + 1)) == masks.getQuick(i)) {
                    return 1;
                }
            }
            return 0;
        };
    }

    private static FixedWidthKernel distance(FunctionExpression call, ObjList<FixedWidthKernel> args, BatchExpressionCompiler owner) {
        final int lat1Pos = call.getArgumentPosition(0);
        final int lon1Pos = call.getArgumentPosition(1);
        final int lat2Pos = call.getArgumentPosition(2);
        final int lon2Pos = call.getArgumentPosition(3);
        final boolean fixed = call.argumentAt(0) instanceof ConstantExpression && call.argumentAt(1) instanceof ConstantExpression;
        final double fixedScale = fixed ? GeoCoordinates.metersPerDegreeLongitude(args.getQuick(0).getDouble(0)) : 0;
        return row -> {
            final double lat1 = args.getQuick(0).getDouble(row);
            final double lon1 = args.getQuick(1).getDouble(row);
            if (fixed && (Double.isNaN(lat1) || Double.isNaN(lon1))) {
                return Double.doubleToRawLongBits(Double.NaN);
            }
            final double lat2 = args.getQuick(2).getDouble(row);
            final double lon2 = args.getQuick(3).getDouble(row);
            if (Double.isNaN(lat1) || Double.isNaN(lon1) || Double.isNaN(lat2) || Double.isNaN(lon2)) {
                return Double.doubleToRawLongBits(Double.NaN);
            }
            if (!fixed) {
                GeoCoordinates.validate(lat1, lon1, lat1Pos, lon1Pos);
            }
            GeoCoordinates.validate(lat2, lon2, lat2Pos, lon2Pos);
            final double scale = fixed ? fixedScale : GeoCoordinates.metersPerDegreeLongitude((lat1 + lat2) * 0.5);
            return Double.doubleToRawLongBits(GeoCoordinates.distance(lat1, lon1, lat2, lon2, scale));
        };
    }

    private static FixedWidthKernel radius(FunctionExpression call, ObjList<FixedWidthKernel> args, BatchExpressionCompiler owner) {
        final int latPos = call.getArgumentPosition(0);
        final int lonPos = call.getArgumentPosition(1);
        final int centerLatPos = call.getArgumentPosition(2);
        final int centerLonPos = call.getArgumentPosition(3);
        final boolean fixed = call.argumentAt(2) instanceof ConstantExpression && call.argumentAt(3) instanceof ConstantExpression
                && call.argumentAt(4) instanceof ConstantExpression;
        final double fixedScale = fixed ? GeoCoordinates.metersPerDegreeLongitude(args.getQuick(2).getDouble(0)) : 0;
        return row -> {
            final double radius = args.getQuick(4).getDouble(row);
            if (Double.isNaN(radius) || radius < 0) {
                return 0;
            }
            final double centerLat = args.getQuick(2).getDouble(row);
            final double centerLon = args.getQuick(3).getDouble(row);
            final double lat = args.getQuick(0).getDouble(row);
            final double lon = args.getQuick(1).getDouble(row);
            if (Double.isNaN(centerLat) || Double.isNaN(centerLon) || Double.isNaN(lat) || Double.isNaN(lon)) {
                return 0;
            }
            if (!fixed) {
                GeoCoordinates.validate(centerLat, centerLon, centerLatPos, centerLonPos);
            }
            GeoCoordinates.validate(lat, lon, latPos, lonPos);
            final double scale = fixed ? fixedScale : GeoCoordinates.metersPerDegreeLongitude(centerLat);
            return GeoWithinRadiusLatLonFunctionFactory.isWithinRadius(lat, lon, centerLat, centerLon, scale, radius * radius) ? 1 : 0;
        };
    }
}
