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

import io.questdb.cairo.CairoException;

public final class GeoCoordinates {
    static final double METERS_PER_DEGREE = 111_320.0;

    public static double distance(double lat1, double lon1, double lat2, double lon2, double metersPerDegreeLongitude) {
        final double dx = (lon2 - lon1) * metersPerDegreeLongitude;
        final double dy = (lat2 - lat1) * METERS_PER_DEGREE;
        return Math.sqrt(dx * dx + dy * dy);
    }

    public static double metersPerDegreeLongitude(double latitude) {
        return METERS_PER_DEGREE * Math.cos(Math.toRadians(latitude));
    }

    public static void validate(double latitude, double longitude, int latitudePosition, int longitudePosition) {
        if (latitude < -90.0 || latitude > 90.0) {
            throw CairoException.nonCritical().position(latitudePosition)
                    .put("latitude must be between -90 and 90 [value=").put(latitude).put(']');
        }
        if (longitude < -180.0 || longitude > 180.0) {
            throw CairoException.nonCritical().position(longitudePosition)
                    .put("longitude must be between -180 and 180 [value=").put(longitude).put(']');
        }
    }

    private GeoCoordinates() {
    }
}
