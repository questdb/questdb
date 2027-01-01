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

package io.questdb.cutlass.http;

import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8Sink;

public interface HttpResponseHeader extends Utf8Sink {
    String CONTENT_DISPOSITION_ATTACHMENT_PREFIX = "Content-Disposition: attachment; filename=\"";

    default void putContentDispositionAttachment(CharSequence fileName, CharSequence fileExtension) {
        putAscii(CONTENT_DISPOSITION_ATTACHMENT_PREFIX);
        HttpSemantics.putQuotedStringContent(this, fileName);
        putAscii(fileExtension).putAscii('"').putEOL();
    }

    default void putContentDispositionAttachment(Utf8Sequence fileName) {
        putAscii(CONTENT_DISPOSITION_ATTACHMENT_PREFIX);
        HttpSemantics.putQuotedStringContent(this, fileName);
        putAscii('"').putEOL();
    }

    void send() throws PeerDisconnectedException, PeerIsSlowToReadException;

    void setCookie(CharSequence name, CharSequence value);

    default void setKeepAlive(CharSequence keepAliveHeader) {
        if (keepAliveHeader != null) {
            put(keepAliveHeader);
        }
    }

    void status(CharSequence httpProtocolVersion, int code, CharSequence contentType, long contentLength);
}
