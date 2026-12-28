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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.sql.SymbolTableSource;

/**
 * A source of one driver of a scan, whose symbol tables are the driver's own views of the dictionaries the drivers of
 * the scan share, so that the legacy functions its kernels evaluate for each row read values of their own. A function
 * that matches the values of a dictionary once as the execution opens reads the shared dictionaries instead, as legacy
 * opens it over the scan's page-frame cursor: its key cache then holds across executions over the same reader, and a
 * driver's batches bring its view of the dictionary the function matched.
 */
interface ScanSymbols {

    /**
     * The dictionaries of the scan's table that every execution over its reader shares, valid while the execution is
     * open: the page-frame cursor of a scan of the table's frames.
     */
    SymbolTableSource getScanSymbols();
}
