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

import io.questdb.griffin.plan.logical.LimitPlan;
import org.jetbrains.annotations.Nullable;

/**
 * How the output of a plan reaches its consumer where parallel drivers produce it, which {@code DeliveryPlanning}
 * derives from what the consumer reads and the driver segment at that boundary instantiates. No delivery restores the
 * order of errors: an execution raises any error of the rows its result reads.
 *
 * @param mode           what the consumer requires of the arrival order
 * @param consumer       the operation that reads the output, as the plan shows it
 * @param reason         why the mode suffices where the consumer reads no order, or why an ordered delivery is chosen for a
 *                       consumer that reads none; empty for a consumer that reads the order
 * @param isPositional   whether the consumer reads nothing of the order but the place of each row among all the rows, as a
 *                       client, a LIMIT or a sort of rows with equal keys does, so that an order that only some of the rows
 *                       keep among themselves tells it nothing, see DeliveryPlanning.OutputOrder
 * @param isSortConsumer whether the consumer is a {@code Sort} or {@code Top K} operator that sorts its entire output
 *                       and only relies on positional arrival order for deterministic tie-breaking
 * @param limit          the LIMIT that has the consumer read a batch of rows at most, or most likely does, where only an
 *                       execution knows its bounds; null for a consumer that reads more
 * @param isLimited      whether any non-sorting LIMIT above the consumer may stop reading early (even when its row count
 *                       exceeds the brief-limit threshold)
 */
public record BatchDelivery(Mode mode, String consumer, String reason, boolean isPositional, boolean isSortConsumer,
                            @Nullable LimitPlan limit, boolean isLimited) {
    /**
     * The incremental window stage of a live view, which reads its input in scan order.
     */
    static final BatchDelivery LIVE_VIEW_WINDOW = ordered("the live view window");
    /**
     * The local sinks of operators that keep their consumer's state in each driver, such as the lanes of a set
     * directory, which take the rows in any order.
     */
    public static final BatchDelivery LOCAL_SINKS = unordered("the local sinks", "which keep the consumer's state in each driver");
    /**
     * The result of a statement, which a client reads in the order of the rows where they have one.
     */
    public static final BatchDelivery RESULT = positional("the result");

    /**
     * The delivery in positional order to a {@code Sort} or {@code Top K} consumer that sorts its entire output.
     */
    public static BatchDelivery forSort(String consumer) {
        return new BatchDelivery(Mode.ORDERED, consumer, "", true, true, null, false);
    }

    /**
     * The delivery to a consumer that reads the rows in order.
     */
    public static BatchDelivery ordered(String consumer) {
        return new BatchDelivery(Mode.ORDERED, consumer, "", false, false, null, false);
    }

    /**
     * The delivery in order to a consumer that reads nothing but the place of each row among all the rows.
     */
    public static BatchDelivery positional(String consumer) {
        return new BatchDelivery(Mode.ORDERED, consumer, "", true, false, null, false);
    }

    /**
     * The delivery to a consumer that retains the rows and compares their order tokens, for {@code reason}.
     */
    public static BatchDelivery sequenced(String consumer, String reason, boolean isPositional) {
        return new BatchDelivery(Mode.SEQUENCED, consumer, reason, isPositional, false, null, false);
    }

    /**
     * The delivery in any order to a consumer that reads none, for {@code reason}.
     */
    public static BatchDelivery unordered(String consumer, String reason) {
        return new BatchDelivery(Mode.UNORDERED, consumer, reason, false, false, null, false);
    }

    /**
     * The delivery to a consumer on one driver, which compares no order token, so a sequenced output reaches it in
     * order.
     */
    public BatchDelivery toSerialConsumer() {
        return mode == Mode.SEQUENCED
                ? new BatchDelivery(Mode.ORDERED, consumer, "which compares no order tokens", isPositional, isSortConsumer, limit, isLimited)
                : this;
    }

    /**
     * Whether the consumer reads a batch of rows at most, or most likely does.
     */
    public boolean isBrief() {
        return limit != null;
    }

    /**
     * The delivery to the same consumer in any order, for {@code reason}.
     */
    public BatchDelivery unordered(String reason) {
        return new BatchDelivery(Mode.UNORDERED, consumer, reason, isPositional, isSortConsumer, limit, isLimited);
    }

    /**
     * The delivery to the same consumer under a non-sorting LIMIT, with {@code briefLimit} non-null when it reads few rows.
     */
    public BatchDelivery limited(@Nullable LimitPlan briefLimit) {
        return new BatchDelivery(mode, consumer, reason, isPositional, isSortConsumer, briefLimit, true);
    }

    /**
     * The delivery to the same consumer with explicit brief {@code limit} and {@code isLimited} flags.
     */
    public BatchDelivery under(@Nullable LimitPlan limit, boolean isLimited) {
        return limit == this.limit && isLimited == this.isLimited
                ? this
                : new BatchDelivery(mode, consumer, reason, isPositional, isSortConsumer, limit, isLimited);
    }

    /**
     * The note of the gather that delivers the output to a consumer on one driver, {@code order} naming the order an
     * ordered gather restores.
     */
    public String gatherNote(String order) {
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
