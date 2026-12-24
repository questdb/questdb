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

package io.questdb.cutlass.qwp.protocol;

/**
 * Constants for the QWP v1 binary protocol.
 * <p>
 * All little-endian encoding in this protocol is byte-level: multi-byte and
 * multi-word values are stored with the least significant byte at the lowest
 * address.
 */
public final class QwpConstants {

    public static final byte COMPRESSION_NONE = 0;
    public static final byte COMPRESSION_ZSTD = 1;
    // Server-side clamp for the level requested by the client via
    // X-QWP-Accept-Encoding: zstd;level=N. zstd levels 10 and above drop to
    // <20 MB/s compress speed, which lets a slow/malicious client pin a
    // worker thread for seconds per batch.
    public static final int COMPRESSION_ZSTD_MAX_LEVEL = 9;
    public static final int COMPRESSION_ZSTD_MIN_LEVEL = 1;
    /**
     * Default maximum batch size in bytes (16 MB).
     */
    public static final int DEFAULT_MAX_BATCH_SIZE = 16 * 1024 * 1024;

    /**
     * Default maximum bytes the egress connection-scoped SYMBOL dict may hold
     * before the server emits a {@code CACHE_RESET} and starts over.
     */
    public static final int DEFAULT_MAX_EGRESS_DICT_HEAP_BYTES = 8 * 1024 * 1024;
    /**
     * Default maximum entry count the egress connection-scoped SYMBOL dict may
     * hold before the server emits a {@code CACHE_RESET} and starts over.
     */
    public static final int DEFAULT_MAX_EGRESS_DICT_ENTRIES = 100_000;
    /**
     * Default maximum rows per table in a batch.
     */
    public static final int DEFAULT_MAX_ROWS_PER_TABLE = 1_000_000;
    /**
     * Default maximum number of distinct tables per connection or UDP receiver.
     */
    public static final int DEFAULT_MAX_TABLES_PER_CONNECTION = 10_000;
    public static final long DEFAULT_MAX_UNCOMMITTED_ROWS = 1_000_000;
    /**
     * Default idle time (millis) after the last data frame before a keepalive
     * PING returns the connection's idle WAL writers to the pool. 0 disables.
     */
    public static final long DEFAULT_MIN_IDLE_MS_BEFORE_WRITER_RELEASE = 30_000;
    /**
     * The highest QWP version the query endpoint ({@code /read/v1}) negotiates,
     * {@link #VERSION_3}. Ingress stays at {@link #VERSION}.
     */
    public static final byte EGRESS_MAX_VERSION = 3;
    /**
     * Flag bit: connection control message (currently schema discovery).
     */
    public static final byte FLAG_CONTROL = 0x20;
    /**
     * Flag bit: defer WAL commit. The server appends rows to WAL writers
     * but does not commit them until a subsequent message without this flag.
     * Allows clients to split a logical batch across multiple messages that
     * individually fit within the WebSocket recv buffer.
     */
    public static final byte FLAG_DEFER_COMMIT = 0x01;
    /**
     * Flag bit: Delta symbol dictionary encoding enabled.
     * When set, symbol columns use global IDs and send only new dictionary entries.
     */
    public static final byte FLAG_DELTA_SYMBOL_DICT = 0x08;
    /**
     * Flag bit: side-effect-free durable-ack progress poll. This control frame
     * has zero tables and zero payload and is accepted only on a connection
     * that negotiated durable acknowledgements.
     * <p>
     * Side-effect-free refers to the engine only: the poll writes no rows and
     * closes no deferred-commit group. It is NOT free on the wire. The server
     * assigns it a message sequence exactly like a data frame, and the next
     * cumulative {@link #STATUS_OK} ack names that sequence once no deferred
     * rows remain uncommitted. A client that sends a poll must therefore
     * allocate a sequence for it in the same space it uses for data frames,
     * and must not map the resulting ack back onto a data frame's
     * store-and-forward record -- doing so would trim a record the server has
     * not committed. Clients that poll with a WebSocket PING instead consume
     * no sequence and are unaffected.
     */
    public static final byte FLAG_DURABLE_ACK_POLL = 0x02;
    /**
     * Flag bit: Gorilla timestamp encoding enabled.
     */
    public static final byte FLAG_GORILLA = 0x04;
    /**
     * Flag bit: the region starting at {@code delta_symbol_dict} (or the first
     * table block if no delta dict is present) is zstd-compressed. The prelude
     * remains uncompressed so the I/O thread can dispatch on msg_kind / batch_seq
     * without paying the decompress cost. Set only on {@code RESULT_BATCH} frames
     * and only after the handshake negotiated {@code zstd}.
     */
    public static final byte FLAG_ZSTD = 0x10;
    /**
     * Offset of flags byte in header.
     */
    public static final int HEADER_OFFSET_FLAGS = 5;
    /**
     * Offset of magic bytes in header (4 bytes).
     */
    public static final int HEADER_OFFSET_MAGIC = 0;
    /**
     * Offset of payload length (uint32, little-endian) in header.
     */
    public static final int HEADER_OFFSET_PAYLOAD_LENGTH = 8;
    /**
     * Offset of table count (uint16, little-endian) in header.
     */
    public static final int HEADER_OFFSET_TABLE_COUNT = 6;
    /**
     * Offset of version byte in header.
     */
    public static final int HEADER_OFFSET_VERSION = 4;
    /**
     * Size of the message header in bytes.
     */
    public static final int HEADER_SIZE = 12;
    /**
     * {@link #TYPE_INTERVAL} unit: the bounds are TIMESTAMP values, microseconds
     * since the epoch, both inclusive.
     */
    public static final byte INTERVAL_UNIT_MICROS = 1;
    /**
     * {@link #TYPE_INTERVAL} unit: the bounds are TIMESTAMP_NS values,
     * nanoseconds since the epoch, both inclusive.
     */
    public static final byte INTERVAL_UNIT_NANOS = 2;
    /**
     * {@link #TYPE_INTERVAL} unit: the bounds are plain integers, the operands
     * of the {@code lo:hi} range that slices arrays. The range includes
     * {@code lo} and excludes {@code hi}, so {@code arr[1:3]} takes the first
     * two elements of {@code arr}.
     */
    public static final byte INTERVAL_UNIT_RAW = 0;
    /**
     * Magic bytes for QWP v1 message: "QWP1" (ASCII).
     */
    public static final int MAGIC_MESSAGE = 0x31505751; // "QWP1" in little-endian
    /**
     * Maximum columns per table (QuestDB limit).
     */
    public static final int MAX_COLUMNS_PER_TABLE = 2048;
    /**
     * Default maximum column name length in bytes. The server uses
     * {@code cairo.max.file.name.length} instead.
     */
    public static final int MAX_COLUMN_NAME_LENGTH = 127;
    /**
     * Maximum symbol dictionary entries per column or per connection.
     */
    public static final int MAX_SYMBOL_DICTIONARY_SIZE = 2_000_000;
    /**
     * Default maximum table name length in bytes. The server uses
     * {@code cairo.max.file.name.length} instead.
     */
    public static final int MAX_TABLE_NAME_LENGTH = 127;
    public static final byte SCHEMA_FEEDBACK_MODE_INVALIDATE_ALL = (byte) 0xC0;
    public static final byte SCHEMA_FEEDBACK_MODE_MASK = (byte) 0xC0;
    public static final byte SCHEMA_FEEDBACK_MODE_RESERVED = 0x40;
    public static final byte SCHEMA_FEEDBACK_MODE_UPDATES = (byte) 0x80;
    /**
     * {@link #STATUS_SERVER_INFO} capability bit: this connection negotiated
     * durable acknowledgements.
     * <p>
     * The verdict travels in-band rather than on the handshake because neither
     * handshake carrier can deliver it to a browser. {@code X-QWP-Durable-Ack}
     * is unreadable from page JavaScript, and the
     * {@code questdb.qwp.durable-ack.v1} subprotocol cannot carry it either:
     * a browser fails the whole connection when it offered a subprotocol and
     * the 101 names none (WHATWG "establish a WebSocket connection"), so
     * withholding the echo destroys the connection the client needs in order
     * to be told that durable ACK is unavailable. The echo therefore confirms
     * only that the server speaks the browser negotiation, and this bit
     * carries whether the capability is actually on.
     */
    public static final byte SERVER_INFO_CAP_DURABLE_ACK = 0x01;
    /**
     * Status: Egress-only. Query aborted because the client sent a {@code CANCEL}
     * frame or the server invoked explicit cancellation.
     */
    public static final byte STATUS_CANCELLED = 0x0A;
    /**
     * A delta symbol dictionary whose start id runs past the connection dictionary.
     * Distinct from {@link #STATUS_PARSE_ERROR} because the verdict depends on
     * per-connection SERVER state, not on the frame's bytes: the identical frame is
     * accepted once the sender has re-registered its dictionary. A client should treat
     * it as retriable and re-register from id 0.
     */
    public static final byte STATUS_DICTIONARY_GAP = 0x0D;
    /**
     * Status: Per-table durable-upload acknowledgment.
     * <p>
     * Sent by the server (only when the client opted in via the
     * {@code X-QWP-Request-Durable-Ack} handshake header or the browser-safe
     * {@code questdb.qwp.durable-ack.v1} WebSocket subprotocol) when WAL
     * segments have been uploaded to the configured object store.
     * Payload: 1-byte status + 2-byte tableCount +
     * [2-byte nameLen + nameLen bytes UTF-8 table name + 8-byte seqTxn] per table.
     * Only tables whose durable seqTxn progressed since the last durable ack
     * are included. Not emitted on servers without primary replication enabled.
     */
    public static final byte STATUS_DURABLE_ACK = 0x02;
    /**
     * Status: Server error.
     */
    public static final byte STATUS_INTERNAL_ERROR = 0x06;
    /**
     * Status: Egress-only. Query aborted because a server-side limit was hit
     * (query timeout, memory cap, circuit breaker, OOM).
     */
    public static final byte STATUS_LIMIT_EXCEEDED = 0x0B;
    /**
     * Status: Per-table local-durability acknowledgment.
     * <p>
     * Sent by the server (only when the client's granted durable-ack tier set
     * includes {@code local}) when the tables' sequencer records have been
     * fdatasync'd to the local disk -- the acked transactions survive power
     * loss. Same payload layout as {@link #STATUS_DURABLE_ACK}:
     * 1-byte status + 2-byte tableCount +
     * [2-byte nameLen + nameLen bytes UTF-8 table name + 8-byte seqTxn] per table.
     * Only tables whose local-durable seqTxn progressed since the last local
     * durable ack are included. Weaker than {@link #STATUS_DURABLE_ACK}: local
     * durability does not survive the loss of the server's disk.
     */
    public static final byte STATUS_LOCAL_DURABLE_ACK = 0x0E;
    /**
     * Status: Reserved. Node cannot accept writes (read-only replica /
     * demoting primary). Servers currently signal this state with a
     * reconnect-eligible {@code NORMAL_CLOSURE} close instead of a NACK (see
     * the role-change close in {@code QwpIngressProcessorState}); the byte is
     * reserved so a future server can NACK it mid-stream once deployed client
     * fleets classify it as retriable-with-endpoint-rotation rather than
     * unknown/terminal.
     */
    public static final byte STATUS_NOT_WRITABLE = 0x0C;
    /**
     * Status: Batch accepted successfully.
     */
    public static final byte STATUS_OK = 0x00;
    /**
     * Status: Malformed message.
     */
    public static final byte STATUS_PARSE_ERROR = 0x05;
    /**
     * Status: Egress-only. The query ran past the per-query timeout the client
     * sent with it ({@code QwpEgressMsgKind#QUERY_FLAG_TIMEOUT}). Reported only
     * to requests that carried a timeout; a timeout of any other request keeps
     * {@link #STATUS_LIMIT_EXCEEDED}. The connection stays open.
     */
    public static final byte STATUS_QUERY_TIMEOUT = 0x0E;
    /**
     * Status: Column type incompatible.
     */
    public static final byte STATUS_SCHEMA_MISMATCH = 0x03;
    /**
     * Status: Authorization failure.
     */
    public static final byte STATUS_SECURITY_ERROR = 0x08;
    /**
     * Browser-requested ingress handshake frame. Payload:
     * 1-byte status + 4-byte effective batch cap in bytes + 1-byte capability
     * mask (see {@link #SERVER_INFO_CAP_DURABLE_ACK}).
     */
    public static final byte STATUS_SERVER_INFO = 0x01;
    /**
     * Status: Write failure (e.g., table not accepting writes).
     */
    public static final byte STATUS_WRITE_ERROR = 0x09;
    /**
     * Column type: BINARY (length-prefixed opaque bytes).
     * Wire format: identical to VARCHAR — (N+1) x uint32 offsets + concatenated bytes.
     */
    public static final byte TYPE_BINARY = 0x17;
    /**
     * Column type: BOOLEAN (1 bit per value, packed).
     */
    public static final byte TYPE_BOOLEAN = 0x01;
    /**
     * Column type: BYTE (int8).
     */
    public static final byte TYPE_BYTE = 0x02;
    /**
     * Column type: CHAR (2-byte UTF-16 code unit).
     */
    public static final byte TYPE_CHAR = 0x16;
    /**
     * Column type: DATE (int64 milliseconds since epoch).
     */
    public static final byte TYPE_DATE = 0x0B;
    /**
     * Column type: DECIMAL128 (16 bytes, 38 digits precision).
     * Wire format: [scale (1B)] + [little-endian unscaled value (16B)]. On a
     * connection that negotiated {@link #VERSION_3}, the column's descriptor
     * in the schema of a query result adds the precision (1B) after the type
     * code.
     */
    public static final byte TYPE_DECIMAL128 = 0x14;
    /**
     * Column type: DECIMAL256 (32 bytes, 77 digits precision).
     * Wire format: [scale (1B)] + [little-endian unscaled value (32B)]. On a
     * connection that negotiated {@link #VERSION_3}, the column's descriptor
     * in the schema of a query result adds the precision (1B) after the type
     * code.
     */
    public static final byte TYPE_DECIMAL256 = 0x15;
    /**
     * Column type: DECIMAL64 (8 bytes, 18 digits precision).
     * Wire format: [scale (1B)] + [little-endian unscaled value (8B)]. On a
     * connection that negotiated {@link #VERSION_3}, the column's descriptor
     * in the schema of a query result adds the precision (1B) after the type
     * code.
     */
    public static final byte TYPE_DECIMAL64 = 0x13;
    /**
     * Column type: DOUBLE (IEEE 754 float64).
     */
    public static final byte TYPE_DOUBLE = 0x07;
    /**
     * Column type: DOUBLE_ARRAY (N-dimensional array of IEEE 754 float64).
     * Wire format: [nDims (1B)] [dim1_len (4B)]...[dimN_len (4B)] [flattened values (LE)].
     * On a connection that negotiated {@link #VERSION_3}, the column's
     * descriptor in the schema of a query result adds the dimensions of its
     * type (1B) after the type code, 0 when the type leaves them open.
     */
    public static final byte TYPE_DOUBLE_ARRAY = 0x11;
    /**
     * Column type: FLOAT (IEEE 754 float32).
     */
    public static final byte TYPE_FLOAT = 0x06;
    /**
     * Column type: GEOHASH (varint bits + packed geohash).
     */
    public static final byte TYPE_GEOHASH = 0x0E;
    /**
     * Column type: INT (int32, little-endian).
     */
    public static final byte TYPE_INT = 0x04;
    /**
     * Column type: INTERVAL, two int64 bounds. TIMESTAMP and TIMESTAMP_NS
     * bounds are both inclusive; a raw {@code lo:hi} range excludes its upper
     * bound, see {@link #INTERVAL_UNIT_RAW}. Query results carry it on a
     * connection that negotiated {@link #VERSION_3}; ingress does not accept
     * it. Wire format: the null flag and bitmap, a 1-byte unit
     * ({@link #INTERVAL_UNIT_RAW}, {@link #INTERVAL_UNIT_MICROS} or
     * {@link #INTERVAL_UNIT_NANOS}), then lo and hi, little-endian, for each
     * non-null value.
     */
    public static final byte TYPE_INTERVAL = 0x19;
    /**
     * Column type: IPv4 (32-bit address). Wire format: 4 bytes LE, identical to INT.
     * NULL is signalled via the standard null bitmap; the int payload for non-null rows
     * is the address bits (network byte order on the wire? No — little-endian like INT).
     * Note: QuestDB stores IPv4 NULL as the bit pattern 0 (i.e. 0.0.0.0), so the address
     * 0.0.0.0 cannot be represented as non-null in QuestDB regardless of the wire type.
     */
    public static final byte TYPE_IPV4 = 0x18;
    /**
     * Column type: LONG (int64, little-endian).
     */
    public static final byte TYPE_LONG = 0x05;
    /**
     * Column type: LONG128, a 128-bit value as two int64 halves. Query results
     * carry it on a connection that negotiated {@link #VERSION_3}; ingress does
     * not accept it. Wire format: the null flag and bitmap, then the low and
     * the high half, little-endian, of each non-null value, as UUID. A value
     * whose two halves are both {@code Long.MIN_VALUE} is NULL.
     */
    public static final byte TYPE_LONG128 = 0x1C;
    /**
     * Column type: LONG256 (32 bytes, little-endian).
     */
    public static final byte TYPE_LONG256 = 0x0D;

    /**
     * Column type: LONG_ARRAY (N-dimensional array of int64).
     * Wire format: [nDims (1B)] [dim1_len (4B)]...[dimN_len (4B)] [flattened values (LE)].
     * On a connection that negotiated {@link #VERSION_3}, the column's
     * descriptor in the schema of a query result adds the dimensions of its
     * type (1B) after the type code, 0 when the type leaves them open.
     */
    public static final byte TYPE_LONG_ARRAY = 0x12;
    /**
     * Column type: NULL, the type of an untyped NULL such as the {@code NULL}
     * and {@code NaN} literals, whose every value is NULL. Query results carry
     * it on a connection that negotiated {@link #VERSION_3}; ingress does not
     * accept it. Wire format: nothing, the column has no data in a table block,
     * not even the null flag.
     */
    public static final byte TYPE_NULL = 0x1A;
    /**
     * Column type: SHORT (int16, little-endian).
     */
    public static final byte TYPE_SHORT = 0x03;
    /**
     * Column type: STRING, QuestDB's UTF-16 string type, as UTF-8 on the wire.
     * Query results carry it on a connection that negotiated
     * {@link #VERSION_3}; a version 1 connection sends a STRING column as
     * {@link #TYPE_VARCHAR}. Ingress does not accept it. Wire format:
     * identical to VARCHAR -- (N+1) x uint32 offsets + concatenated UTF-8
     * bytes.
     */
    public static final byte TYPE_STRING = 0x1B;
    /**
     * Column type: SYMBOL (dictionary-encoded string).
     */
    public static final byte TYPE_SYMBOL = 0x09;
    /**
     * Column type: TIMESTAMP (int64 microseconds since epoch).
     * Use this for timestamps beyond nanosecond range (year > 2262).
     */
    public static final byte TYPE_TIMESTAMP = 0x0A;
    /**
     * Column type: TIMESTAMP_NANOS (int64 nanoseconds since epoch).
     * Use this for full nanosecond precision (limited to years 1677-2262).
     */
    public static final byte TYPE_TIMESTAMP_NANOS = 0x10;
    /**
     * Column type: UUID (16 bytes, little-endian).
     */
    public static final byte TYPE_UUID = 0x0C;

    /**
     * Column type: VARCHAR (length-prefixed UTF-8, aux storage).
     */
    public static final byte TYPE_VARCHAR = 0x0F;
    /**
     * The first QWP protocol version, and the only one ingress speaks: on
     * ingress the per-frame version byte is always written as this value and
     * validated to equal it. The query endpoint negotiates up to
     * {@link #EGRESS_MAX_VERSION}.
     */
    public static final byte VERSION = 1;
    /**
     * QWP version 2, which no endpoint negotiates. QuestDB 9.4.0 to 9.4.2
     * negotiate it on the query endpoint for an earlier wire format: version 1
     * with the {@code SERVER_INFO} frame, and table blocks that carry a schema
     * mode and a schema id. Their clients ask for version 2 and would misread
     * a new format under that number, and those servers answer version 2, with
     * their own format, to a client that asks for more. The version after
     * {@link #VERSION} is {@link #VERSION_3} instead.
     */
    public static final byte VERSION_2_RETIRED = 2;
    /**
     * QWP version 3, which only the query endpoint negotiates. Its query
     * results may carry INTERVAL, NULL and LONG128 columns,
     * {@link #TYPE_INTERVAL}, {@link #TYPE_NULL} and {@link #TYPE_LONG128}; a
     * version 1 connection gets a query error for a result with a column of
     * any of these types. A STRING column goes out as {@link #TYPE_STRING},
     * not as {@link #TYPE_VARCHAR}, and the column descriptors of the schema
     * name the precision of a DECIMAL column and the dimensions of an array
     * column, one byte after the type code. It follows version 1, see
     * {@link #VERSION_2_RETIRED}.
     */
    public static final byte VERSION_3 = 3;

    private QwpConstants() {
        // utility class
    }

    /**
     * Returns the per-value size in bytes as encoded on the wire. BOOLEAN returns 0
     * because it is bit-packed (1 bit per value). GEOHASH returns -1 because it uses
     * variable-width encoding (varint precision + ceil(precision/8) bytes per value).
     *
     * @param typeCode the column type code (without nullable flag)
     * @return size in bytes, 0 for bit-packed (BOOLEAN), or -1 for variable-width types
     */
    public static int getFixedTypeSize(byte typeCode) {
        return switch (typeCode) {
            case TYPE_BOOLEAN -> 0; // Special: bit-packed
            case TYPE_BYTE -> 1;
            case TYPE_SHORT, TYPE_CHAR -> 2;
            case TYPE_INT, TYPE_IPV4, TYPE_FLOAT -> 4;
            case TYPE_LONG, TYPE_DOUBLE, TYPE_TIMESTAMP, TYPE_TIMESTAMP_NANOS, TYPE_DATE, TYPE_DECIMAL64 -> 8;
            case TYPE_UUID, TYPE_DECIMAL128 -> 16;
            case TYPE_LONG256, TYPE_DECIMAL256 -> 32;
            case TYPE_GEOHASH -> -1; // Variable width: varint precision + packed values
            default -> -1; // Variable width
        };
    }

    /**
     * Returns a human-readable name for the type code.
     *
     * @param typeCode QWP v1 type code
     * @return human-readable type name
     */
    public static String getTypeName(byte typeCode) {
        return switch (typeCode) {
            case TYPE_BOOLEAN -> "BOOLEAN";
            case TYPE_BYTE -> "BYTE";
            case TYPE_SHORT -> "SHORT";
            case TYPE_CHAR -> "CHAR";
            case TYPE_BINARY -> "BINARY";
            case TYPE_IPV4 -> "IPv4";
            case TYPE_INT -> "INT";
            case TYPE_LONG -> "LONG";
            case TYPE_FLOAT -> "FLOAT";
            case TYPE_DOUBLE -> "DOUBLE";
            case TYPE_VARCHAR -> "VARCHAR";
            case TYPE_STRING -> "STRING";
            case TYPE_SYMBOL -> "SYMBOL";
            case TYPE_TIMESTAMP -> "TIMESTAMP";
            case TYPE_TIMESTAMP_NANOS -> "TIMESTAMP_NANOS";
            case TYPE_DATE -> "DATE";
            case TYPE_UUID -> "UUID";
            case TYPE_LONG128 -> "LONG128";
            case TYPE_LONG256 -> "LONG256";
            case TYPE_GEOHASH -> "GEOHASH";
            case TYPE_DOUBLE_ARRAY -> "DOUBLE_ARRAY";
            case TYPE_LONG_ARRAY -> "LONG_ARRAY";
            case TYPE_DECIMAL64 -> "DECIMAL64";
            case TYPE_DECIMAL128 -> "DECIMAL128";
            case TYPE_DECIMAL256 -> "DECIMAL256";
            case TYPE_INTERVAL -> "INTERVAL";
            case TYPE_NULL -> "NULL";
            default -> "UNKNOWN(" + typeCode + ")";
        };
    }

    /**
     * Returns true if the type code represents a fixed-width type.
     *
     * @param typeCode the column type code (without nullable flag)
     * @return true if fixed-width
     */
    public static boolean isFixedWidthType(byte typeCode) {
        return switch (typeCode) {
            case TYPE_BOOLEAN, TYPE_BYTE, TYPE_SHORT, TYPE_CHAR,
                 TYPE_INT, TYPE_IPV4, TYPE_LONG, TYPE_FLOAT, TYPE_DOUBLE,
                 TYPE_TIMESTAMP, TYPE_TIMESTAMP_NANOS, TYPE_DATE,
                 TYPE_UUID, TYPE_LONG256,
                 TYPE_DECIMAL64, TYPE_DECIMAL128, TYPE_DECIMAL256 -> true;
            default -> false;
        };
    }
}
