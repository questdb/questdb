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

package io.questdb.cutlass.qwp.codec;

import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpVarint;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Static helpers for serialising outbound QWP egress frames directly into a
 * native buffer.
 * <p>
 * Layout written into a caller-owned native buffer:
 * <pre>
 *   [WebSocket frame header (reserved, patched last)]
 *   [QWP message header (12 bytes)]
 *   [msg_kind (1 byte) | request_id (8 bytes)]
 *   [batch_seq (varint)]                                 -- RESULT_BATCH only
 *   [table block body or control-message body]
 * </pre>
 * <p>
 * The caller reserves {@link #WS_HEADER_RESERVATION} bytes at the start of the
 * buffer so the WebSocket frame header can be written in-place once the payload
 * length is known, without any copy.
 */
public final class QwpEgressFrameWriter {

    /**
     * Upper bound of the bytes {@link #writeQueryStats} writes: four varints and
     * the {@code stats_flags} byte.
     */
    public static final int QUERY_STATS_MAX_BYTES = 4 * QwpVarint.MAX_VARINT_BYTES + 1;
    /**
     * Reservation for the outbound WebSocket frame header. Enough for an
     * unmasked 64-bit extended-length binary frame (2-byte base header +
     * 8-byte extended length).
     */
    public static final int WS_HEADER_RESERVATION = 10;

    private QwpEgressFrameWriter() {
    }

    /**
     * Patches the payload_length field of an already-written message header.
     */
    public static void patchPayloadLength(long msgHeaderAddr, int payloadLength) {
        Unsafe.putInt(msgHeaderAddr + QwpConstants.HEADER_OFFSET_PAYLOAD_LENGTH, payloadLength);
    }

    /**
     * Returns the number of bytes {@link #writeServiceAccount} writes for
     * {@code serviceAccount}.
     */
    public static int serviceAccountSize(@Nullable CharSequence serviceAccount) {
        final int len = utf8Length(serviceAccount);
        return QwpVarint.encodedLength(len) + len;
    }

    /**
     * Writes the body of a {@code CACHE_RESET} frame: msg_kind + reset_mask.
     * {@code resetMask} currently carries only
     * {@link QwpEgressMsgKind#RESET_MASK_DICT}.
     *
     * @return address just past the body
     */
    public static long writeCacheReset(long bufAddr, byte resetMask) {
        Unsafe.putByte(bufAddr, QwpEgressMsgKind.CACHE_RESET);
        Unsafe.putByte(bufAddr + 1, resetMask);
        return bufAddr + 2;
    }

    /**
     * Writes the {@code error_source:u8} trailer of
     * {@link QwpEgressMsgKind#QUERY_FLAG_VARIABLES} that ends a
     * {@code QUERY_ERROR}: {@link QwpEgressMsgKind#ERROR_SOURCE_VARIABLES} or
     * {@link QwpEgressMsgKind#ERROR_SOURCE_SQL}.
     *
     * @return address just past the trailer
     */
    public static long writeErrorSource(long bufAddr, byte errorSource) {
        Unsafe.putByte(bufAddr, errorSource);
        return bufAddr + 1;
    }

    /**
     * Writes the body of an {@code EXEC_DONE} frame: msg_kind + request_id +
     * op_type (CompiledQuery.TYPE_*) + rows_affected (varint). rows_affected is
     * unsigned on the wire, so it must not be negative: clients decoding it as
     * u64 would see 2^64 - 1 for -1.
     *
     * @return address just past the body
     */
    public static long writeExecDone(long bufAddr, long requestId, short opType, long rowsAffected) {
        Unsafe.putByte(bufAddr, QwpEgressMsgKind.EXEC_DONE);
        Unsafe.putLong(bufAddr + 1, requestId);
        Unsafe.putByte(bufAddr + 9, (byte) opType);
        return QwpVarint.encode(bufAddr + 10, rowsAffected);
    }

    /**
     * Writes the fixed 12-byte QWP message header at {@code bufAddr}.
     *
     * @return offset just past the header (= bufAddr + 12)
     */
    public static long writeMessageHeader(long bufAddr, byte version, byte flags, int tableCount, int payloadLength) {
        Unsafe.putInt(bufAddr + QwpConstants.HEADER_OFFSET_MAGIC, QwpConstants.MAGIC_MESSAGE);
        Unsafe.putByte(bufAddr + QwpConstants.HEADER_OFFSET_VERSION, version);
        Unsafe.putByte(bufAddr + QwpConstants.HEADER_OFFSET_FLAGS, flags);
        Unsafe.putShort(bufAddr + QwpConstants.HEADER_OFFSET_TABLE_COUNT, (short) tableCount);
        Unsafe.putInt(bufAddr + QwpConstants.HEADER_OFFSET_PAYLOAD_LENGTH, payloadLength);
        return bufAddr + QwpConstants.HEADER_SIZE;
    }

    /**
     * Writes a QUERY_ERROR frame body from a {@link CharSequence}, encoding UTF-8
     * directly into {@code bufAddr} without the intermediate {@code String} +
     * {@code byte[]} allocation. Truncates if the encoded UTF-8 exceeds {@code msgCapBytes}
     * (caller chooses; spec caps the wire field at 65535 since msg_len is u16).
     *
     * @return address just past the body
     */
    public static long writeQueryError(long bufAddr, long requestId, byte status, CharSequence msg, int msgCapBytes) {
        Unsafe.putByte(bufAddr, QwpEgressMsgKind.QUERY_ERROR);
        Unsafe.putLong(bufAddr + 1, requestId);
        Unsafe.putByte(bufAddr + 9, status);
        long bytesStart = bufAddr + 12;
        int cap = Math.min(msgCapBytes, 0xFFFF);
        int written = writeUtf8Truncated(bytesStart, msg, cap);
        Unsafe.putShort(bufAddr + 10, (short) written);
        return bytesStart + written;
    }

    /**
     * Writes a QUERY_ERROR frame body that ends with the {@code position:i32}
     * trailer of {@link QwpEgressMsgKind#QUERY_FLAG_ERROR_POSITION}. The caller
     * reserves 4 bytes beyond {@code msgCapBytes} for the trailer.
     *
     * @return address just past the body
     */
    public static long writeQueryError(
            long bufAddr,
            long requestId,
            byte status,
            CharSequence msg,
            int msgCapBytes,
            int position
    ) {
        long p = writeQueryError(bufAddr, requestId, status, msg, msgCapBytes);
        Unsafe.putInt(p, position);
        return p + Integer.BYTES;
    }

    /**
     * Writes the statistics block of {@link QwpEgressMsgKind#QUERY_FLAG_STATS}:
     * {@code compile_ns, execute_ns, count_ns, client_wait_ns} as varints and the
     * {@code stats_flags} byte. The durations must be non-negative: the varints
     * are unsigned on the wire. Writes at most {@link #QUERY_STATS_MAX_BYTES}.
     *
     * @return address just past the block
     */
    public static long writeQueryStats(
            long bufAddr,
            long compileNanos,
            long executeNanos,
            long countNanos,
            long clientWaitNanos,
            boolean isJitCompiled
    ) {
        long p = QwpVarint.encode(bufAddr, compileNanos);
        p = QwpVarint.encode(p, executeNanos);
        p = QwpVarint.encode(p, countNanos);
        p = QwpVarint.encode(p, clientWaitNanos);
        Unsafe.putByte(p, isJitCompiled ? QwpEgressMsgKind.STATS_FLAG_JIT_COMPILED : 0);
        return p + 1;
    }

    /**
     * Writes the egress RESULT_BATCH prelude (msg_kind + request_id + batch_seq).
     *
     * @return address just past the prelude
     */
    public static long writeResultBatchPrelude(long bufAddr, long requestId, long batchSeq) {
        Unsafe.putByte(bufAddr, QwpEgressMsgKind.RESULT_BATCH);
        Unsafe.putLong(bufAddr + 1, requestId);
        return QwpVarint.encode(bufAddr + 9, batchSeq);
    }

    /**
     * Writes a RESULT_END frame body: msg_kind + request_id + final_seq + total_rows.
     *
     * @return address just past the body
     */
    public static long writeResultEnd(long bufAddr, long requestId, long finalSeq, long totalRows) {
        Unsafe.putByte(bufAddr, QwpEgressMsgKind.RESULT_END);
        Unsafe.putLong(bufAddr + 1, requestId);
        long p = QwpVarint.encode(bufAddr + 9, finalSeq);
        return QwpVarint.encode(p, totalRows);
    }

    /**
     * Writes a SERVER_INFO frame body at {@code bodyAddr}. {@code clusterId},
     * {@code nodeId}, and the optional {@code zoneId} are each written as
     * u16-length-prefixed UTF-8. Each string is truncated at 65535 UTF-8 bytes
     * (the wire cap) and further truncated at {@code bodyCapBytes} minus the
     * fixed fields so the body always fits the caller's buffer. A null
     * {@code clusterId} or {@code nodeId} is encoded as a zero-length string.
     * <p>
     * The {@code zoneId} field is gated by the {@link QwpEgressMsgKind#CAP_ZONE}
     * bit in {@code capabilities}: when the bit is set, a u16+utf8 trailer is
     * appended (zero-length if {@code zoneId} is null); when the bit is unset,
     * the trailer is omitted entirely so a client built against the zone-less
     * layout sees the byte layout it expects.
     *
     * @return address just past the body, or -1 if {@code bodyCapBytes} is too
     * small to hold the fixed fields (1+1+8+4+8+2+2 = 26 bytes), or 28 bytes
     * when {@code CAP_ZONE} is set
     */
    public static long writeServerInfo(
            long bodyAddr,
            int bodyCapBytes,
            byte role,
            long epoch,
            int capabilities,
            long serverWallNs,
            CharSequence clusterId,
            CharSequence nodeId,
            CharSequence zoneId
    ) {
        final boolean hasZone = (capabilities & QwpEgressMsgKind.CAP_ZONE) != 0;
        final int fixedBytes = 1 + 1 + 8 + 4 + 8 + 2 + 2 + (hasZone ? 2 : 0);
        if (bodyCapBytes < fixedBytes) {
            return -1;
        }
        Unsafe.putByte(bodyAddr, QwpEgressMsgKind.SERVER_INFO);
        Unsafe.putByte(bodyAddr + 1, role);
        Unsafe.putLong(bodyAddr + 2, epoch);
        Unsafe.putInt(bodyAddr + 10, capabilities);
        Unsafe.putLong(bodyAddr + 14, serverWallNs);
        long clusterLenAddr = bodyAddr + 22;
        long clusterStart = clusterLenAddr + 2;
        int remaining = bodyCapBytes - fixedBytes;
        int clusterBudget = Math.min(0xFFFF, Math.max(0, remaining));
        int clusterWritten = writeUtf8Truncated(clusterStart, clusterId, clusterBudget);
        Unsafe.putShort(clusterLenAddr, (short) clusterWritten);
        long nodeLenAddr = clusterStart + clusterWritten;
        long nodeStart = nodeLenAddr + 2;
        remaining -= clusterWritten;
        int nodeBudget = Math.min(0xFFFF, Math.max(0, remaining));
        int nodeWritten = writeUtf8Truncated(nodeStart, nodeId, nodeBudget);
        Unsafe.putShort(nodeLenAddr, (short) nodeWritten);
        long bodyEnd = nodeStart + nodeWritten;
        if (hasZone) {
            long zoneLenAddr = bodyEnd;
            long zoneStart = zoneLenAddr + 2;
            remaining -= nodeWritten;
            int zoneBudget = Math.min(0xFFFF, Math.max(0, remaining));
            int zoneWritten = writeUtf8Truncated(zoneStart, zoneId, zoneBudget);
            Unsafe.putShort(zoneLenAddr, (short) zoneWritten);
            bodyEnd = zoneStart + zoneWritten;
        }
        return bodyEnd;
    }

    /**
     * Writes the {@code service_account} trailer of
     * {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT}: the UTF-8 length of
     * {@code serviceAccount} as a varint, then its UTF-8 bytes, whole. Null or
     * empty, for a connection that runs as its principal, writes a zero length.
     * Writes {@link #serviceAccountSize} bytes.
     *
     * @return address just past the trailer
     */
    public static long writeServiceAccount(long bufAddr, @Nullable CharSequence serviceAccount) {
        final int len = utf8Length(serviceAccount);
        final long p = QwpVarint.encode(bufAddr, len);
        return p + writeUtf8Truncated(p, serviceAccount, len);
    }

    /**
     * Returns the number of bytes {@link #writeUtf8Truncated} writes for
     * {@code s} when nothing truncates it.
     */
    private static int utf8Length(@Nullable CharSequence s) {
        if (s == null) {
            return 0;
        }
        int len = 0;
        for (int i = 0, n = s.length(); i < n; i++) {
            final char c = s.charAt(i);
            if (c < 0x80) {
                len++;
            } else if (c < 0x800) {
                len += 2;
            } else if (Character.isHighSurrogate(c) && i + 1 < n && Character.isLowSurrogate(s.charAt(i + 1))) {
                i++;
                len += 4;
            } else {
                len += 3;
            }
        }
        return len;
    }

    /**
     * UTF-8 encodes {@code s} directly into the native buffer at {@code dst},
     * truncating if the encoded size exceeds {@code cap} bytes. Avoids the
     * {@code String.getBytes(UTF_8)} + {@code byte[]} round-trip that the error
     * and handshake paths would otherwise pay on every hot-path frame. Never
     * writes a partial multi-byte sequence -- if the next code unit would
     * overflow the cap, encoding stops before the first byte of that unit.
     *
     * @return number of bytes written, always in {@code [0, cap]}
     */
    private static int writeUtf8Truncated(long dst, CharSequence s, int cap) {
        if (s == null || cap <= 0) {
            return 0;
        }
        int charLen = s.length();
        int written = 0;
        for (int i = 0; i < charLen && written < cap; i++) {
            char c = s.charAt(i);
            if (c < 0x80) {
                if (written + 1 > cap) break;
                Unsafe.putByte(dst + written, (byte) c);
                written++;
            } else if (c < 0x800) {
                if (written + 2 > cap) break;
                Unsafe.putByte(dst + written, (byte) (0xC0 | (c >> 6)));
                Unsafe.putByte(dst + written + 1, (byte) (0x80 | (c & 0x3F)));
                written += 2;
            } else if (Character.isHighSurrogate(c) && i + 1 < charLen
                    && Character.isLowSurrogate(s.charAt(i + 1))) {
                if (written + 4 > cap) break;
                int cp = Character.toCodePoint(c, s.charAt(i + 1));
                i++;
                Unsafe.putByte(dst + written, (byte) (0xF0 | (cp >> 18)));
                Unsafe.putByte(dst + written + 1, (byte) (0x80 | ((cp >> 12) & 0x3F)));
                Unsafe.putByte(dst + written + 2, (byte) (0x80 | ((cp >> 6) & 0x3F)));
                Unsafe.putByte(dst + written + 3, (byte) (0x80 | (cp & 0x3F)));
                written += 4;
            } else {
                if (written + 3 > cap) break;
                Unsafe.putByte(dst + written, (byte) (0xE0 | (c >> 12)));
                Unsafe.putByte(dst + written + 1, (byte) (0x80 | ((c >> 6) & 0x3F)));
                Unsafe.putByte(dst + written + 2, (byte) (0x80 | (c & 0x3F)));
                written += 3;
            }
        }
        return written;
    }

}
