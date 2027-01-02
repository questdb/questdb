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

package io.questdb.griffin;

public final class QueryPendingException extends RuntimeException {
    /**
     * No wait: the thread could go on, and lets others go first.
     */
    public static final QueryPendingException FOR_OTHERS = new QueryPendingException();
    /**
     * A wait for reads of files, which end whatever the other threads of the query do.
     */
    public static final QueryPendingException FOR_READ = new QueryPendingException();
    public static final QueryPendingException INSTANCE = new QueryPendingException();

    private QueryPendingException() {
        super(null, null, false, false);
    }
}
