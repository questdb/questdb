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
 * @param mode             what the consumer requires of the arrival order
 * @param consumer         the operation that reads the output, as the plan shows it
 * @param reason           why the mode suffices where the consumer reads no order, or why an ordered delivery is chosen
 *                         for a consumer that reads none; empty for a consumer that reads the order
 * @param isArrivalFailure the error contract: the first failure of a driver to arrive fails the execution at once,
 *                         where legacy's own plan raises the first error to arrive; otherwise the execution raises the
 *                         error of the earliest failing morsel, as a serial execution does, see
 *                         {@link DriverSegment#failMorsel}
 */
public record BatchDelivery(Mode mode, String consumer, String reason, boolean isArrivalFailure) {
    /**
     * The incremental window stage of a live view, which reads its input in scan order.
     */
    static final BatchDelivery LIVE_VIEW_WINDOW = new BatchDelivery(Mode.ORDERED, "the live view window", "", false);
    /**
     * The local sinks of operators that keep their consumer's state in each driver, such as the lanes of a set
     * directory, which take the rows in any order.
     */
    static final BatchDelivery LOCAL_SINKS = new BatchDelivery(Mode.UNORDERED, "the local sinks", "which keep the consumer's state in each driver", false);
    /**
     * The result of a statement, which a client reads in the order legacy returns.
     */
    static final BatchDelivery RESULT = new BatchDelivery(Mode.ORDERED, "the result", "", false);

    static BatchDelivery ordered(String consumer) {
        return new BatchDelivery(Mode.ORDERED, consumer, "", false);
    }

    /**
     * The delivery to a consumer on one driver, which compares no order token, so a sequenced output reaches it in
     * order. An unordered output reaches it in any order only with {@code isEvaluationOrderFree}: neither the drivers
     * nor the consumer evaluate what can fail, whose errors must come in the order a serial execution raises them.
     */
    BatchDelivery toSerialConsumer(boolean isEvaluationOrderFree) {
        return switch (mode) {
            case ORDERED -> this;
            case SEQUENCED -> new BatchDelivery(Mode.ORDERED, consumer, "which compares no order tokens", false);
            case UNORDERED -> isEvaluationOrderFree ? this : new BatchDelivery(Mode.ORDERED, consumer, "which raises errors in serial order", false);
        };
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
