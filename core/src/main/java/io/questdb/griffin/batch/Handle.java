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
 * Names an object of an execution that several physical nodes of a plan share, such as the driver segment that a stage
 * over it reads. A plan holds handles and never the objects of an execution: the physical node that builds the object puts
 * it in the scope of the execution under its handle, and the nodes that read it take it from there, see
 * {@link ExecutionScope}. Handles compare by identity.
 */
public final class Handle<T> {
    private final String name;

    /**
     * {@code name}: what the object is, which the failure of a physical node that reads it before it exists names.
     */
    public Handle(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }
}
