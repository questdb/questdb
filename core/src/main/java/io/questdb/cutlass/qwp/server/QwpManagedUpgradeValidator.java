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

package io.questdb.cutlass.qwp.server;

import io.questdb.cairo.SecurityContext;
import io.questdb.cutlass.http.HttpRequestHeader;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Seam 2 (Q1 Server): Managed QWP HTTP-Upgrade binding validator inside
 * {@link QwpIngressUpgradeProcessor}.
 *
 * <p>Required upgrade headers (before HTTP 101 Switching Protocols):
 * <ul>
 *   <li>{@code X-QWP-Managed-Format: mc/1}</li>
 *   <li>{@code X-QWP-Managed-Binding: <unpadded-base64url(canonical JSON Binding)>} (&le; 5462 B)</li>
 *   <li>{@code X-QWP-Request-Durable-Ack: true}</li>
 * </ul>
 * Both peers must enforce &ge; 16 KiB HTTP header buffer capacity. Duplicate, missing, oversized,
 * mismatched, or non-durable upgrade requests MUST refuse before 101 (no silent legacy downgrade).
 */
public interface QwpManagedUpgradeValidator {

    String FORMAT_MC1 = "mc/1";
    String HEADER_BINDING = "X-QWP-Managed-Binding";
    String HEADER_DURABLE_ACK = "X-QWP-Request-Durable-Ack";
    String HEADER_ERROR_CODE = "X-QuestDB-Error-Code";
    String HEADER_FORMAT = "X-QWP-Managed-Format";
    int MAX_BINDING_HEADER_BYTES = 5462;
    int MAX_BINDING_JSON_BYTES = 4096;
    int MIN_HTTP_HEADER_CAPACITY_BYTES = 16_384;

    /**
     * Validates a managed QWP HTTP upgrade request BEFORE emitting HTTP 101 Switching Protocols.
     *
     * @param headers         parsed HTTP request headers (including duplicate header tracking)
     * @param securityContext authenticated QWP security context for this upgrade
     * @return a live managed session bound to the active execution gate and canonical binding
     * @throws HandshakeRefusedException if the request is malformed, mismatched, superseded,
     *                                   non-durable, or otherwise unauthorized for this primary
     */
    @NotNull ManagedQwpSession validateUpgrade(
            @NotNull HttpRequestHeader headers,
            @NotNull SecurityContext securityContext
    ) throws HandshakeRefusedException;

    final class HandshakeRefusedException extends Exception {
        private final String errorCode;
        private final int httpStatus;

        public HandshakeRefusedException(int httpStatus, @NotNull String errorCode, @NotNull String message) {
            super(message);
            this.httpStatus = httpStatus;
            this.errorCode = errorCode;
        }

        public @NotNull String errorCode() {
            return errorCode;
        }

        public int httpStatus() {
            return httpStatus;
        }
    }

    interface ManagedQwpSession extends AutoCloseable {
        /**
         * Sentinel return value for {@link #durableUploadedTxn(int)} indicating that the session
         * delegates durable watermark reads to {@code engine.getDurableAckRegistry()}.
         * Distinct from {@link io.questdb.cairo.wal.DurableAckRegistry#TABLE_GONE} ({@code Long.MIN_VALUE})
         * and from all valid seqTxn values ({@code >= -1}).
         */
        long DELEGATE_TO_REGISTRY = Long.MIN_VALUE + 1;

        /**
         * Returns the canonical unpadded base64url binding string echoed verbatim on HTTP 101
         * in {@code X-QWP-Managed-Binding}.
         */
        @NotNull String canonicalBindingHeader();

        /**
         * Returns the canonical managed control format header echoed on HTTP 101 in
         * {@code X-QWP-Managed-Format} (always {@code "mc/1"}).
         */
        @NotNull String canonicalFormatHeader();

        @Override
        void close();

        /**
         * Returns the Raft-committed durable uploaded seqTxn for {@code tableId}, or
         * {@link #DELEGATE_TO_REGISTRY} when the engine's {@code DurableAckRegistry} already
         * reflects the Raft-committed {@code Head} watermark.
         */
        default long durableUploadedTxn(int tableId) {
            return DELEGATE_TO_REGISTRY;
        }

        /**
         * Optional table-directory-aware overload; defaults to {@link #durableUploadedTxn(int)}.
         */
        default long durableUploadedTxn(@Nullable CharSequence tableDirName, int tableId) {
            return durableUploadedTxn(tableId);
        }

        /**
         * Rechecks the live E4 {@code ExecutionGate} (work token validity / revocation / fence)
         * on every incoming write batch and inside the commit fence.
         */
        boolean isWriteAdmitted();

        /**
         * Returns {@code true} when this session supplies Raft-committed durable watermarks directly
         * via {@link #durableUploadedTxn(CharSequence, int)} rather than delegating to
         * {@code engine.getDurableAckRegistry()}.
         * <p>
         * Implementations that validate {@code tableId >= 0} or require a non-null
         * {@code tableDirName} should override this method directly instead of relying on the
         * default sentinel probe.
         */
        default boolean suppliesDurableWatermarks() {
            return durableUploadedTxn(null, -1) != DELEGATE_TO_REGISTRY;
        }
    }
}
