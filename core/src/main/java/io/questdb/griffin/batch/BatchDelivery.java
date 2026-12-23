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

/**
 * How the output of a plan reaches its consumer where parallel drivers produce it, which {@link DeliveryPlanning}
 * derives from what the consumer reads and the driver segment at that boundary instantiates.
 *
 * @param mode               what the consumer requires of the arrival order
 * @param consumer           the operation that reads the output, as the plan shows it
 * @param reason             why the mode suffices where the consumer reads no order, or why an ordered delivery is
 *                           chosen for a consumer that reads none; empty for a consumer that reads the order
 * @param isArrivalFailure   the error contract: the first failure of a driver to arrive fails the execution at once,
 *                           where legacy's own plan raises the first error to arrive; otherwise the execution raises the
 *                           error of the earliest failing morsel, as a serial execution does, see
 *                           {@link DriverSegment#failMorsel}
 * @param isConsumerFallible whether the consumer, or a plan that passes the rows on to it, evaluates over the rows what
 *                           can fail, see {@link BatchFallibility#canFailOverRows}, whose errors must then come in
 *                           the order a serial execution raises them
 * @param isPositional       whether the consumer reads nothing of the order but the place of each row among all the rows,
 *                           as a client, a LIMIT or a sort of rows with equal keys does, so that an order that only some
 *                           of the rows keep among themselves tells it nothing, see DeliveryPlanning.OutputOrder
 */
public record BatchDelivery(Mode mode, String consumer, String reason, boolean isArrivalFailure, boolean isConsumerFallible, boolean isPositional) {
    /**
     * The incremental window stage of a live view, which reads its input in scan order.
     */
    static final BatchDelivery LIVE_VIEW_WINDOW = new BatchDelivery(Mode.ORDERED, "the live view window", "", false, true, false);
    /**
     * The local sinks of operators that keep their consumer's state in each driver, such as the lanes of a set
     * directory, which take the rows in any order.
     */
    static final BatchDelivery LOCAL_SINKS = new BatchDelivery(Mode.UNORDERED, "the local sinks", "which keep the consumer's state in each driver", false, true, false);
    /**
     * The result of a statement, which a client reads in the order of the rows where they have one.
     */
    static final BatchDelivery RESULT = new BatchDelivery(Mode.ORDERED, "the result", "", false, false, true);

    /**
     * The delivery to a consumer that reads the rows in order, which can evaluate over them what can fail.
     */
    static BatchDelivery ordered(String consumer) {
        return ordered(consumer, true);
    }

    static BatchDelivery ordered(String consumer, boolean isConsumerFallible) {
        return new BatchDelivery(Mode.ORDERED, consumer, "", false, isConsumerFallible, false);
    }

    /**
     * The delivery in order to a consumer that reads nothing but the place of each row among all the rows.
     */
    static BatchDelivery positional(String consumer, boolean isConsumerFallible) {
        return new BatchDelivery(Mode.ORDERED, consumer, "", false, isConsumerFallible, true);
    }

    /**
     * The delivery to the same consumer of the input of a plan that passes the rows on to it, which evaluates over
     * them what can fail with {@code isStageFallible}.
     */
    BatchDelivery through(boolean isStageFallible) {
        return isStageFallible && !isConsumerFallible ? new BatchDelivery(mode, consumer, reason, isArrivalFailure, true, isPositional) : this;
    }

    /**
     * The delivery to a consumer on one driver, which compares no order token, so a sequenced output reaches it in
     * order. An unordered output reaches it in any order only where {@code isOrderFree} and neither the consumer nor the
     * plans that pass the rows on to it evaluate over them what can fail, as they raise its errors in the order the rows
     * reach them; the drivers raise their own errors as a serial execution does, see DriverSegment#failMorsel.
     */
    BatchDelivery toSerialConsumer(boolean isOrderFree) {
        return switch (mode) {
            case ORDERED -> this;
            case SEQUENCED -> new BatchDelivery(Mode.ORDERED, consumer, "which compares no order tokens", false, isConsumerFallible, isPositional);
            case UNORDERED -> isOrderFree && !isConsumerFallible ? this
                    : new BatchDelivery(Mode.ORDERED, consumer, "which raises errors in serial order", false, isConsumerFallible, isPositional);
        };
    }

    /**
     * The delivery to the same consumer in any order, for {@code reason}.
     */
    BatchDelivery unordered(String reason) {
        return new BatchDelivery(Mode.UNORDERED, consumer, reason, false, isConsumerFallible, isPositional);
    }

    /**
     * The note of the gather that delivers the output to a consumer on one driver, {@code order} naming the order an
     * ordered gather restores.
     */
    String gatherNote(String order) {
        if (mode != Mode.ORDERED) {
            return "delivers ready batches to " + consumer + ", " + reason;
        }
        return reason.isEmpty() ? order + " for " + consumer : order + " for " + consumer + ", " + reason;
    }

    public enum Mode {
        /**
         * The consumer reads the rows as one stream in serial order, which an ordered gather restores.
         */
        ORDERED,
        /**
         * The consumer retains the rows and compares their order tokens, so they arrive in any order.
         */
        SEQUENCED,
        /**
         * The consumer's result does not depend on the order of the rows.
         */
        UNORDERED
    }
}
