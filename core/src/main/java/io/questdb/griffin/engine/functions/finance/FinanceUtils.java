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

package io.questdb.griffin.engine.functions.finance;

import io.questdb.std.Numbers;

public class FinanceUtils {

    public static double mid(double bid, double ask) {
        if (Numbers.isNull(bid) || Numbers.isNull(ask)) {
            return Double.NaN;
        }
        return ((ask + bid) / 2.0);
    }

    public static double spread(double bid, double ask) {
        if (Numbers.isNull(bid) || Numbers.isNull(ask)) {
            return Double.NaN;
        } else {
            return (ask - bid);
        }
    }

    public static double spreadBps(double bid, double ask) {
        return spread(bid, ask) / mid(bid, ask) * 10_000;
    }

    public static double weightedMid(double bidSize, double bidPrice, double askPrice, double askSize) {
        if (Numbers.isNull(bidPrice) || Numbers.isNull(bidSize) || Numbers.isNull(askPrice) || Numbers.isNull(askSize)) {
            return Double.NaN;
        }
        final double imbalance = bidSize / (bidSize + askSize);
        return askPrice * imbalance + bidPrice * (1 - imbalance);
    }

}
