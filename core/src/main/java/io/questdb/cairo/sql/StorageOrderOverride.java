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


package io.questdb.cairo.sql;

import io.questdb.cairo.TableToken;

/**
 * A test hook that declares the order the storage keeps the rows of a table in, for tables a test fills in an order of
 * its own: no storage keeps rows in an order other than its designated timestamp's yet. The planner trusts the declared
 * order, so a test that declares one keeps the table's rows in it.
 */
@FunctionalInterface
public interface StorageOrderOverride {
    /**
     * Replaces {@code order}, the order the metadata of the table {@code token} declares, with the order its storage
     * keeps its rows in, or leaves it for a table the hook does not know. {@code table} resolves the column indexes of
     * the keys.
     */
    void override(TableToken token, TableAccessInfo table, StorageOrder order);
}
