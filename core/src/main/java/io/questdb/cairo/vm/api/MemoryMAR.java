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

package io.questdb.cairo.vm.api;

//mapped appendable readable
public interface MemoryMAR extends MemoryMA, MemoryMR, MemoryR {

    @Override
    default long getAppendAddress() {
        long appendOffset = getAppendOffset();
        long pageAddress = getPageAddress(pageIndex(appendOffset));
        return pageAddress != 0 ? pageAddress + offsetInPage(appendOffset) : 0L;
    }

    @Override
    default long getAppendAddressSize() {
        long appendOffset = getAppendOffset();
        return getPageAddress(pageIndex(appendOffset)) != 0 ? getPageSize() - offsetInPage(appendOffset) : 0L;
    }
}
