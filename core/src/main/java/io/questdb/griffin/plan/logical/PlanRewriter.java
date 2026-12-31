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

import io.questdb.griffin.SqlException;

/**
 * Rewrites the nodes of a plan tree that {@link LogicalPlan#rewriteBottomUp} or {@link LogicalPlan#rewriteInputs}
 * reaches: a node's inputs, never the plans of the sub-query cursors its expressions hold.
 */
@FunctionalInterface
public interface PlanRewriter {
    /**
     * Rewrites a node and returns the node that replaces it, or the node itself; {@link LogicalPlan#rewriteBottomUp}
     * hands it a node whose inputs it has rewritten.
     */
    LogicalPlan rewrite(LogicalPlan plan) throws SqlException;
}
