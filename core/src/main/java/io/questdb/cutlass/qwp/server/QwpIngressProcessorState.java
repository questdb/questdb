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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitFailedException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.DurabilityTier;
import io.questdb.cairo.wal.DurableAckRegistry;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cutlass.http.ConnectionAware;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.line.tcp.ConnectionSymbolCache;
import io.questdb.cutlass.line.tcp.DefaultColumnTypes;
import io.questdb.cutlass.line.tcp.QwpWalAppender;
import io.questdb.cutlass.line.tcp.WalTableUpdateDetails;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpMessageCursor;
import io.questdb.cutlass.qwp.protocol.QwpMessageHeader;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import io.questdb.cutlass.qwp.protocol.QwpTableBlockCursor;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.CharSequenceLongHashMap;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.LongList;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.locks.Lock;

/**
 * State management for QWP v1 processing.
 */
public class QwpIngressProcessorState implements QuietCloseable, ConnectionAware {
    static final int SEND_STATE_READY = 0;
    // Bounded grace the server waits for the client's CLOSE echo after sending a
    // role-change CLOSE whose final durable ack must not be lost. Closing the fd
    // immediately races the client's receive path: an abortive close (RST,
    // triggered by unread in-flight client frames) discards the client's unread
    // [durable ack][CLOSE] tail, forcing a full-corpus replay. RFC 6455 s5.5.1
    // instead: hold the fd open and keep reading until the echo proves the
    // client consumed the stream up to our CLOSE.
    //
    // Like ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS below, this is NOT a wall-clock
    // teardown bound -- expiry is polled only on inbound recv re-entry, so it is
    // a stall guard against a wedged-but-chatty peer. beginCloseEchoWaitIfEligible
    // half-closes the write side when it arms the wait (deferred while the socket
    // still owes TLS ciphertext, see hasPendingCloseEchoHalfClose), so a peer
    // that reads the CLOSE and falls silent still gets an EOF to react to. A peer
    // that answers neither the CLOSE nor the FIN escapes this budget entirely and
    // is left to the transport reaper.
    public static final long CLOSE_ECHO_WAIT_GRACE_MICROS = 5_000_000;
    // Bounded grace a role-change close may be deferred while
    // committed-but-not-yet-durably-uploaded work drains. The demote cascade
    // flips the engine read-only FIRST and completes pending WAL uploads AFTERWARDS,
    // so at gate-reject time the durable-ack watermark can lag this connection's
    // committed work by the in-flight upload latency; closing inside that lag loses
    // the final durable ack forever and forces a duplicate-producing client replay.
    //
    // NOTE: not a wall-clock teardown bound. Completion -- coverage OR expiry --
    // is evaluated ONLY on inbound, recv-driven re-entry: a gate-refused data
    // frame (handleBinaryMessage) or the client's durable-ack keepalive PING
    // (handlePing). A conformant client completes in milliseconds; a fully silent
    // client lingers deferred until the transport idle reaper tears the
    // connection down via onConnectionClosed (best-effort final flush, no CLOSE
    // frame). 10s is a stall guard for the live-client path.
    public static final long ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS = 10_000_000;
    // Budget for the post-CLOSE read-drain (gracefulCloseAndDrain in
    // QwpIngressUpgradeProcessor): after a server-initiated fatal CLOSE + FIN the
    // connection lingers, discarding inbound bytes, until the peer closes or this
    // deadline expires. Closing the fd under in-flight client frames would RST the
    // connection and destroy the final ACK/durable-ACK + CLOSE still queued in the
    // peer's receive buffer (Windows purges the rx queue on RST) -- the client
    // would replay batches the server already owns. Like the upload grace above,
    // the deadline is measured in MicrosecondClock ticks but enforced only on
    // inbound events: a conformant client reads the CLOSE and closes within
    // milliseconds (FIN exit); a live writer that never reads is cut off here; a
    // fully silent peer is reaped by the transport idle timeout.
    public static final long CLOSE_DRAIN_TIMEOUT_MICROS = 5_000_000;
    static final int SEND_STATE_RESUME_ACK = 1;
    static final int SEND_STATE_RESUME_ACK_THEN_CLOSE = 7;
    static final int SEND_STATE_RESUME_ACK_THEN_ERROR = 3;
    static final int SEND_STATE_RESUME_CLOSE = 6;
    // Parked close RESPONSE to a client-initiated CLOSE. Distinct from
    // SEND_STATE_RESUME_CLOSE (a parked server-initiated fatal CLOSE): this
    // resume path must tear the connection down unconditionally -- the client's
    // CLOSE is already consumed, so the handshake completes the instant the tail
    // flushes and no close-echo wait may be armed.
    static final int SEND_STATE_RESUME_CLOSE_RESPONSE = 11;
    // Continuation for a client-initiated CLOSE that arrived while an
    // ack/durable-ack send was parked. The parked frame carries the client's LAST
    // cumulative/durable ack -- dropping it makes a store-and-forward client
    // replay committed work after reconnect. The resume path finishes the ack,
    // emits the close response with pendingCloseResponseCode, then disconnects.
    static final int SEND_STATE_RESUME_ACK_THEN_CLOSE_RESPONSE = 12;
    static final int SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE_RESPONSE = 13;
    static final int SEND_STATE_RESUME_SCHEMA = 14;
    static final int SEND_STATE_RESUME_DRAIN_THEN_CLOSE = 10;
    static final int SEND_STATE_RESUME_DURABLE_ACK = 4;
    static final int SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE = 8;
    static final int SEND_STATE_RESUME_DURABLE_ACK_THEN_ERROR = 5;
    static final int SEND_STATE_RESUME_ERROR = 2;
    static final int SEND_STATE_RESUME_PONG = 9;
    private static final Log LOG = LogFactory.getLog(QwpIngressProcessorState.class);
    // The commit batch's tables, in the order they joined it, which is the order of
    // their first frames: the first commitBatchEntryCount entries. The entries past them
    // wait for reuse. See the commit batch fields below.
    private final ObjList<CommitBatchEntry> commitBatchEntries = new ObjList<>();
    private final QwpTudCache.CommittedTxnConsumer committedTxnConsumer = this::recordCommittedTable;
    private final LineHttpProcessorConfiguration configuration;
    // Delta symbol dictionary for this connection
    private final ObjList<String> connectionSymbolDict = new ObjList<>();
    private final StringSink deferredCloseReason = new StringSink();
    private final StringSink deferredErrorMessage = new StringSink();
    // The four *SchemaFeedback sets are bounded by QwpTudCache's configured
    // distinct-table cap, plus at most the terminal table name whose TUD lookup
    // exceeded that cap. deferredSchemaFeedback holds the feedback of frames whose
    // rows are appended but not committed: the open FLAG_DEFER_COMMIT group's or
    // the commit batch's. The two never coexist: a batch opens only with no
    // deferred group open, and a deferred frame commits the batch first.
    private final LowerCaseCharSequenceObjHashMap<String> deferredSchemaFeedback = new LowerCaseCharSequenceObjHashMap<>();
    // First frame sequence that buffered uncommitted FLAG_DEFER_COMMIT rows per table name.
    // Populated only on durable-ack connections so deferred commits attribute post-detach
    // errors to the table's own first frame rather than the group-closing frame.
    private final CharSequenceLongHashMap deferredTableFirstSequences = new CharSequenceLongHashMap();
    private final CharSequenceLongHashMap durableProgressSnapshot = new CharSequenceLongHashMap();
    private final CairoEngine engine;
    private final StringSink error = new StringSink();
    // Released TableIncarnation objects, reused so steady-state durable-ack tracking allocates nothing.
    private final ObjList<TableIncarnation> incarnationPool = new ObjList<>();
    private final CharSequenceLongHashMap lastDurableSeqTxns = new CharSequenceLongHashMap();
    // Watermark of the additive LOCAL stream (LOCAL|REPLICATED grants only):
    // highest local-fsync seqTxn already reported per table via
    // STATUS_LOCAL_DURABLE_ACK. Never consulted for coverage and never pruned
    // by the local stream itself -- see onDurableAckSent.
    private final CharSequenceLongHashMap lastLocalDurableSeqTxns = new CharSequenceLongHashMap();
    // Snapshot of the additive LOCAL stream's progress, sibling of
    // durableProgressSnapshot; populated by collectDurableProgress when both
    // tiers are granted.
    private final CharSequenceLongHashMap localDurableProgressSnapshot = new CharSequenceLongHashMap();
    private final long maxBufferSize;
    private final int maxResponseErrorMessageLength;
    private final LowerCaseCharSequenceObjHashMap<String> messageSchemaFeedback = new LowerCaseCharSequenceObjHashMap<>();
    private final LowerCaseCharSequenceObjHashMap<String> pendingAckSchemaFeedback = new LowerCaseCharSequenceObjHashMap<>();
    private final CharSequenceLongHashMap pendingAckSeqTxns = new CharSequenceLongHashMap();
    // Wire seqTxn of the latest commit per table name that no durable ack has covered yet, for the
    // name's current incarnation (tableIncarnations). Older incarnations still owed an ack sit in
    // retiredIncarnations.
    private final CharSequenceLongHashMap pendingDurableSeqTxns = new CharSequenceLongHashMap();
    private final LowerCaseCharSequenceObjHashMap<String> pendingErrorSchemaFeedback = new LowerCaseCharSequenceObjHashMap<>();
    private final StringSink rejectMsg = new StringSink();
    // Earlier incarnations of a table name (drop + re-create, or rename + re-create) whose commits this
    // connection still owes a durable ack, oldest first. Empty in steady state; see recordCommittedTable.
    private final ObjList<TableIncarnation> retiredIncarnations = new ObjList<>();
    private final StringSink roleChangeCloseReason = new StringSink();
    private final CharSequenceLongHashMap resumeAckSeqTxns = new CharSequenceLongHashMap();
    // scratch for the table name decoded from a DESCRIBE control message
    private final StringSink schemaControlTableName = new StringSink();
    private final ConnectionSymbolCache symbolCache = new ConnectionSymbolCache();
    // Per table name, the directory this connection last committed to and how that incarnation's
    // seqTxns map onto the wire. Kept for the connection's lifetime -- the client keeps its per-name
    // watermarks just as long -- and populated only when durable ack is enabled.
    private final CharSequenceObjHashMap<TableIncarnation> tableIncarnations = new CharSequenceObjHashMap<>();
    private final StringSink unreplicableReason = new StringSink();
    private final StringSink unreplicableTableName = new StringSink();
    private long bufferAddress;
    private int bufferPosition;
    private int bufferSize;
    // Deadline (MicrosecondClock ticks) for the post-CLOSE read-drain, or -1 when
    // no drain is in progress. Armed by gracefulCloseAndDrain after the fatal
    // CLOSE frame and FIN went out; while set, inbound frames are discarded
    // without touching the engine and the fd stays open so the peer can finish
    // reading the goodbye. Survives per-message clear(); reset on onDisconnected.
    private long closeDrainDeadline = -1;
    private Status currentStatus = Status.OK;
    private int deferredCloseCode = -1;
    private long deferredErrorSequence = -1;
    private byte deferredErrorStatus;
    private boolean durableAckEnabled;
    // Connection's granted durability tier set (DurabilityTier bitmask). The
    // strongest granted tier drives the primary durable-ack cycle -- frontier
    // selection, coverage, pruning. When both tiers are granted, an additive
    // LOCAL stream reports the local-fsync frontier separately via
    // STATUS_LOCAL_DURABLE_ACK -- see collectDurableProgress.
    private int durableAckTiers = DurabilityTier.NONE;
    private long fd = -1;
    // Whether onHeadersReady wrote the 101 bytes into the send buffer but
    // deferred the actual rawSocket.send to onRequestComplete. Set true in
    // onHeadersReady, cleared in finalizeHandshake() after the send (and any
    // resumeSend re-flush) completes. The contract that onHeadersReady cannot
    // throw PeerIsSlowToReadException means a small send-fragmentation cap
    // (DEBUG_HTTP_FORCE_SEND_FRAGMENTATION_CHUNK_SIZE) could otherwise drop
    // the second-fragment send without ever surfacing to the park/resume path.
    private boolean handshakeFlushPending;
    // Survives per-message clears until the receive pass records its completion time.
    private boolean hasProcessedDataInRecvPass;
    private long highestProcessedSequence = -1;
    private boolean isDurableProgressSnapshotFullyUploaded;
    // True while the durable-ack frame being sent (or parked mid-send) belongs
    // to the additive LOCAL stream of a LOCAL|REPLICATED grant. onDurableAckSent
    // consults it to advance the correct stream's watermark; it survives a
    // blocked send so the resume path advances the right stream too.
    private boolean isSendingLocalDurableAck;
    private long lastAckedSequence = -1;
    // Completion time of the last receive pass containing data; handlePing checks the idle threshold.
    private long lastDataPassEndMicros;
    private long messageSequence;
    private byte negotiatedVersion = QwpConstants.VERSION;
    // Bytes that onHeadersReady staged in the raw response buffer waiting to
    // be flushed by onRequestComplete. Carried across the two calls so
    // resumeSend can finalise after a parked write.
    private int pendingHandshakeBytes;
    private int recvBufferLen;
    private long resumeAckSequence = -1;
    // Normalized close code to echo in the deferred close response once the
    // parked ack ahead of it drains (SEND_STATE_RESUME_ACK_THEN_CLOSE_RESPONSE
    // / SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE_RESPONSE), or -1 when no
    // client-close continuation is armed. Reset on onDisconnected().
    private int pendingCloseResponseCode = -1;
    // Set when a message or commit is refused because the node just flipped to a
    // read-only replica (an in-place PRIMARY->REPLICA demote). A TRANSIENT failover, not a
    // permanent auth failure -- the upgrade processor closes the connection with a
    // reconnect-eligible code instead of sending a SECURITY_ERROR that a
    // store-and-forward client would treat as a terminal HALT.
    private boolean roleChangeClosePending;
    // Deadline (MicrosecondClock ticks) for the close-echo wait, or -1 when no
    // wait is in progress. While set, the connection exists only to observe the
    // client's CLOSE echo (or FIN): inbound data frames are discarded, PINGs are
    // not answered, and no further acks are flushed. Survives per-message clears;
    // reset only on onDisconnected().
    private long closeEchoDeadline = -1;
    // Set when frame sync is lost during the close-echo wait: an inbound frame's
    // declared payload exceeds the recv buffer, so the echo can never be
    // recognised. While set the recv path must not parse buffered bytes (a
    // re-parse could misread mid-frame garbage as a fake CLOSE opcode) and
    // read-and-discards instead. Reset only on onDisconnected().
    private boolean hasLostCloseEchoSync;
    // Set when the arming half-close could not go out because the TLS socket still
    // held ciphertext of the CLOSE record (FIN would truncate it). While set,
    // every recv-driven re-entry retries the half-close. Always false for a plain
    // socket. Reset only on onDisconnected().
    private boolean hasPendingCloseEchoHalfClose;
    // Deadline (MicrosecondClock ticks) for a deferred role-change close, or -1
    // when no deferral is in progress. Unlike roleChangeClosePending this survives
    // per-message clear()/clearMessageState(): the deferral spans multiple inbound
    // events (gate-rejected frames, keepalive PINGs) until the durable-upload
    // registry covers pendingDurableSeqTxns or the grace budget expires.
    private long roleChangeCloseDeferredDeadline = -1;
    // Set immediately before the role-change CLOSE frame is emitted, whether or
    // not the close deferred first: eligibility depends on WHAT the close
    // delivers (the final durable ack flushed right before the CLOSE), not on
    // whether uploads happened to lag at the first rejected frame. It must NOT be
    // set while a deferral is merely armed -- the mark survives per-message
    // clears and parked-close resumes, so an early set would keep it true for the
    // whole grace budget with no CLOSE on the wire, and any unrelated fatal close
    // in that window would inherit role-change semantics.
    private boolean roleChangeCloseInitiated;
    // Lowest sequence number consumed from the wire but neither committed nor
    // answered with an error response. Only the role-change close path can
    // leave a sequence in this limbo: it consumes the sequence, then either
    // closes the connection or defers the close -- in both cases without an
    // error response, because the refusal is TRANSIENT and the client is
    // expected to replay from its acked watermark after the reconnect-eligible
    // close. Cleared only on disconnect: once a sequence is unresolved, the
    // connection's sole legitimate exit is that close. The cumulative-ack
    // watermark must never reach this sequence -- a cumulative OK ack confirms
    // every sequence up to and including its value, so an ack at or past an
    // unresolved sequence would make a store-and-forward client trim rows the
    // server never wrote. Enforced in setHighestProcessedSequence.
    private long firstUnresolvedSequence = -1;
    private SecurityContext securityContext;
    private boolean isSchemaEnabled;
    // Lowest sequence of a FLAG_DEFER_COMMIT frame that appended NO rows and is
    // still uncovered; -1 when there is none. Survives per-message clear();
    // reset by a successful commitAll and by onDisconnected().
    private long firstRowlessDeferredSequence = -1;
    // True when the message currently being processed appended at least one row.
    // Reset at the top of every prepareMessage(), so it describes THIS frame and
    // not the connection. A frame that registers symbols and nothing else -- the
    // client's dictionary-chunk frames, which carry tableCount=0 and
    // FLAG_DEFER_COMMIT -- leaves it false.
    private boolean messageAppendedRows;
    // True while WAL rows appended by FLAG_DEFER_COMMIT frames remain
    // uncommitted. Updated from the force-commit traversal after every deferred
    // frame, cleared when commitAll() succeeds (the group-closing commit frame)
    // or when clear() rolls the rows back, and set
    // outright by markUncommittedDeferredRows where the fact is known without a
    // cache to ask. While true, the cumulative-ack watermark must not advance:
    // a cumulative OK ack confirms every sequence up to and including its
    // value, so covering an uncommitted deferred frame would let a
    // store-and-forward client trim slots whose rows the server can still roll
    // back -- silent data loss. This is the contract stated (but previously not
    // enforced) by the deferred-commit feature (#7144): "the client's
    // store-and-forward replays all unacknowledged messages on reconnect" --
    // deferred frames must therefore stay unacknowledged until their rows are
    // committed. Enforced in setHighestProcessedSequence as a last resort; the
    // upgrade processor's ack path must not attempt the advance to begin with.
    private boolean uncommittedDeferredRows;
    private boolean isLastResolvedAllReplicableUploaded;
    private boolean isPipelineBrokenByUnreplicableWork;
    private boolean isUnreplicableErrorSent;
    private long pendingCommitSequence = -1;
    private long unreplicableSequence = -1;
    // Commit batch: consecutive plain frames of one receive pass, of any tables, whose
    // rows are appended to their tables' writers and committed together, one WAL txn
    // per table (commitBatchEntries). A commit is a sequencer txn, a txn-log record, an
    // ack-watermark step and an apply-job unit of work, which one-row frames cannot
    // amortize. The frames' sequences stay out of the cumulative-ack watermark until
    // those commits. The upgrade processor commits the batch when the receive pass
    // drains, at the first data frame that cannot join (joinCommitBatch), and before
    // any other frame: a deferred frame, a durable-ack poll, a control frame, a
    // fragment or an oversized frame. Each table stays below the max-uncommitted-rows
    // cap, so the batch needs no bound of its own. Reset by clear(), which rolls the
    // rows back.
    //
    // While a batch is pending, every uncommitted row of the connection belongs to it,
    // and nothing but the batch commit touches a batch table's writer: a frame joining
    // a table already in the batch skips the table lookup and cannot create columns,
    // so it only appends its block, cancels it, or rewinds it (rewindFrame), and nothing
    // evicts a batch table's cache entry. A positive check that each writer still holds
    // exactly its batch rows (isCommitBatchEntryIntact), not a report from every path
    // that might commit or discard rows, decides whether the batch may be acknowledged.
    //
    // A table is checked as it joins for what would refuse its commit at every replay: it
    // was dropped, renamed, hard-suspended while suspended tables deny writes, or this
    // connection may not insert into it. A refused table never joins, so its first frame
    // ends the batch, the frames before it commit, and that frame gets the refusal.
    //
    // The tables commit one at a time, in the order they joined, under the role-switch
    // read lock, held across all their sequencing and read for the node's role once: a
    // batch pays little for a role switch, which is rare. A role switch that waits for the
    // lock gets it after the batch's last table, never between two tables, whose rows the
    // batch's frames can interleave. Under SYNC and ADAPTIVE each table's commit first
    // runs its file syncs, the event append and the flush of its private WAL files,
    // before the lock (WalWriter.prepareCommit), so the lock covers the role check and
    // the sequencing only. That still includes the sequencer-log fdatasync of each table
    // under SYNC or ADAPTIVE with no group window, about 1-2 ms per table, and the replay
    // of a concurrent structure change. A failed prepare refuses the whole batch with
    // nothing committed. A read-only node refuses the whole batch. A failed
    // commit -- a storage fault, or a DROP, RENAME, SUSPEND WAL or REVOKE that landed
    // while the table waited in the batch -- stops the commits. The frames before
    // the failed table's first frame hold rows of tables that committed and nothing else,
    // so the watermark covers them, and the client replays the rest: rows that those
    // later frames added to the committed tables arrive a second time. A prepared writer
    // that a failed batch leaves behind is discarded with the table cache, never reused.
    //
    // A frame that fails or cannot join ends the batch, which commits as it stands before
    // the frame is answered. Before a frame's first block of a table appends, the table's
    // writer marks a savepoint, so rewindFrame can remove the frame's rows and keep the
    // batch's. If that rewind fails, or the frame's failure marked the table cache
    // distressed, the batch cannot commit. The upgrade processor then abandons it with
    // nothing committed and NACKs the failed frame, and the client replays the batch.
    private int commitBatchEntryCount;
    // Test hook run between the prepare phase of a batch commit and its lock; null in production.
    private Runnable afterPreparePhaseHook;
    private long failedCommitBatchSequence = -1;
    private long firstCommitBatchSequence = -1;
    private long lastCommitBatchSequence = -1;
    private QwpMessageCursor preparedMessageCursor;
    private QwpTableBlockCursor preparedTableBlock;
    // Batch commits that ran the prepare phase, for tests.
    private int preparePhaseCount;
    private int sendState = SEND_STATE_READY;
    // Memory for a server frame larger than the send buffer, see stageFrame.
    private long stagedFrameAddress;
    private int stagedFrameCapacity;
    // Bytes of the staged frame already copied to the send buffer.
    private int stagedFrameCopied;
    // Size of the staged frame while some of it has not reached the send buffer, otherwise 0.
    private int stagedFrameSize;
    private QwpStreamingDecoder streamingDecoder;
    private QwpTudCache tudCache;
    private QwpWalAppender walAppender;
    private boolean wsHandshakeSent;

    public QwpIngressProcessorState(
            int initBufferSize,
            int maxResponseContentLength,
            CairoEngine engine,
            LineHttpProcessorConfiguration configuration
    ) {
        assert initBufferSize > 0;
        this.engine = engine;
        this.configuration = configuration;
        this.maxBufferSize = Math.min(configuration.getMaxRecvBufferSize(), Integer.MAX_VALUE);
        this.maxResponseErrorMessageLength = Math.max(0, (int) ((maxResponseContentLength - 100) / 1.5));
        try {
            this.streamingDecoder = new QwpStreamingDecoder(
                    configuration.getQwpMaxRowsPerTable(),
                    TableUtils.effectiveMaxFileNameLength(engine.getConfiguration().getMaxFileNameLength())
            );
            this.walAppender = new QwpWalAppender(
                    configuration.autoCreateNewColumns(),
                    engine.getConfiguration().getMaxFileNameLength(),
                    engine.getConfiguration().getMaxSqlRecompileAttempts()
            );
            this.walAppender.setSymbolCache(symbolCache);

            final DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(configuration);
            this.tudCache = new QwpTudCache(
                    engine,
                    configuration.autoCreateNewColumns(),
                    configuration.autoCreateNewTables(),
                    defaultColumnTypes,
                    configuration.getDefaultPartitionBy(),
                    -1,
                    configuration.getQwpMaxUncommittedRows()
            );
            // Salvage commits in evictStaleTud bypass commitAll(consumer), so
            // the cache needs its own hook into recordCommittedTable to keep
            // durable-ack bookkeeping in sync with a salvaged txn.
            this.tudCache.setCommittedTxnConsumer(committedTxnConsumer);
            // Each table keeps its schema parse on its cache entry, so the parses
            // never outlive the tables this connection holds open.
            this.streamingDecoder.setSchemaCache(tudCache);

            this.bufferSize = initBufferSize;
            this.bufferAddress = Unsafe.malloc(bufferSize, MemoryTag.NATIVE_HTTP_CONN);
            this.bufferPosition = 0;
        } catch (Throwable e) {
            close();
            throw e;
        }
    }

    public void addData(long lo, long hi) {
        hasProcessedDataInRecvPass = true;
        int len = (int) (hi - lo);
        if (len <= 0) {
            return;
        }
        long required = (long) bufferPosition + len;
        if (required > maxBufferSize) {
            rejectMsg.clear();
            rejectMsg.put("message size exceeds maximum buffer size of ").put(maxBufferSize).put(" bytes");
            reject(Status.PARSE_ERROR, rejectMsg, fd);
            return;
        }
        ensureCapacity((int) required);
        Unsafe.copyMemory(lo, bufferAddress + bufferPosition, len);
        bufferPosition += len;
    }

    public void clear() {
        tudCache.clear();
        error.clear();
        currentStatus = Status.OK;
        bufferPosition = 0;
        clearPreparedMessage();
        streamingDecoder.reset();
        handshakeFlushPending = false;
        pendingHandshakeBytes = 0;
        roleChangeClosePending = false;
        // tudCache.clear() above rolled back any uncommitted deferred rows;
        // the deferred group is gone, its frames were never acked, and the
        // client replays them from its acked watermark.
        uncommittedDeferredRows = false;
        deferredTableFirstSequences.clear();
        pendingCommitSequence = -1;
        resetCommitBatch();
    }

    /**
     * Resets per-message parsing buffers without rolling back WAL state.
     * Used between deferred-commit messages where the accumulated WAL
     * rows must survive until the final commit.
     */
    public void clearMessageState() {
        error.clear();
        currentStatus = Status.OK;
        bufferPosition = 0;
        clearPreparedMessage();
        streamingDecoder.reset();
        roleChangeClosePending = false;
    }

    @Override
    public void close() {
        clearPreparedMessage();
        final var tudCacheToFree = tudCache;
        tudCache = null;
        Throwable cleanupFailure = Misc.freeBestEffort(null, tudCacheToFree);
        final var streamingDecoderToFree = streamingDecoder;
        streamingDecoder = null;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, streamingDecoderToFree);
        final var walAppenderToFree = walAppender;
        walAppender = null;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, walAppenderToFree);
        // The native buffer free cannot throw and must run even when a free
        // above failed -- previously a tudCache close failure leaked it.
        if (bufferAddress != 0) {
            Unsafe.free(bufferAddress, bufferSize, MemoryTag.NATIVE_HTTP_CONN);
            bufferAddress = 0;
        }
        freeStagedFrame();
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    /**
     * Collects per-table durable progress from the registry. Returns the
     * snapshot map (owned by this instance) containing only tables whose
     * durable seqTxn has advanced since the last durable ack was sent. The
     * same traversal also determines whether the registry covers all pending
     * work; callers can read that result via
     * {@link #isDurableProgressSnapshotFullyUploaded()} until the next call.
     * The caller must consume the map before the next call.
     * <p>
     * The primary snapshot reads the frontier of the strongest granted tier ({@link #durableAckTiers}):
     * <ul>
     *   <li>{@link DurabilityTier#REPLICATED} granted: {@link DurableAckRegistry#getReplicatedDurableSeqTxn(CharSequence)},
     *       uploaded to an object store (Enterprise replication only)</li>
     *   <li>otherwise ({@link DurabilityTier#LOCAL}): {@link DurableAckRegistry#getLocalDurableSeqTxn(CharSequence)},
     *       fdatasynced to local disk (ADAPTIVE tables)</li>
     * </ul>
     * It does not take the max of both: the local frontier is never behind the replicated one, so a max would
     * downgrade a REPLICATED client's guarantee to LOCAL.
     * <p>
     * When both tiers are granted, the same traversal also fills the additive LOCAL stream's snapshot
     * ({@link #getLocalDurableProgressSnapshot()}) from the local frontier. That stream is an early progress
     * signal: it never decides coverage and never prunes the pending set; the replicated stream owns both.
     * <p>
     * Reported values are wire seqTxns (see {@link #recordCommittedTable}) and never exceed the
     * connection's own pending value for the table, so a registry sentinel such as Enterprise's
     * {@code Long.MAX_VALUE} drop marker never reaches the client. A directory the registry reports as
     * {@link DurableAckRegistry#TABLE_GONE} covers everything this connection committed to it.
     * <p>
     * Only iterates tables with outstanding durable work, not every table
     * the connection has ever written to.
     */
    public CharSequenceLongHashMap collectDurableProgress(DurableAckRegistry registry) {
        durableProgressSnapshot.clear();
        localDurableProgressSnapshot.clear();
        isDurableProgressSnapshotFullyUploaded = true;
        if (!durableAckEnabled) {
            return durableProgressSnapshot;
        }
        // Primary frontier: the strongest granted tier, as in isDurableWorkFullyCovered, so the fused coverage
        // result below answers the same question that predicate does.
        final boolean isReplicatedPrimary = DurabilityTier.hasReplicated(durableAckTiers);
        final boolean hasAdditiveLocalStream = isReplicatedPrimary && DurabilityTier.hasLocal(durableAckTiers);
        if (isReplicatedPrimary && !isUnreplicableErrorSent) {
            unreplicableTableName.clear();
            unreplicableReason.clear();
            unreplicableSequence = -1;
        }
        ObjList<CharSequence> tableNames = pendingDurableSeqTxns.keys();
        for (int i = 0, n = tableNames.size(); i < n; i++) {
            CharSequence tableName = tableNames.getQuick(i);
            TableIncarnation incarnation = tableIncarnations.get(tableName);
            if (incarnation == null) {
                isDurableProgressSnapshotFullyUploaded = false;
                continue;
            }
            final long pendingSeqTxn = pendingDurableSeqTxns.get(tableName);
            final long coveredSeqTxn = resolveCoveredSeqTxn(registry, isReplicatedPrimary, tableName, incarnation, pendingSeqTxn, isReplicatedPrimary);
            if (!isLastResolvedAllReplicableUploaded) {
                isDurableProgressSnapshotFullyUploaded = false;
            }
            if (coveredSeqTxn > lastDurableSeqTxns.get(tableName)) {
                durableProgressSnapshot.put(tableName, coveredSeqTxn);
            }
            if (hasAdditiveLocalStream) {
                final long localSeqTxn = resolveCoveredSeqTxn(registry, false, tableName, incarnation, pendingSeqTxn, false);
                if (localSeqTxn > lastLocalDurableSeqTxns.get(tableName)) {
                    localDurableProgressSnapshot.put(tableName, localSeqTxn);
                }
            }
        }
        return durableProgressSnapshot;
    }

    /**
     * Abandons the commit batch whose rows cannot be acknowledged: pins the
     * cumulative-ack watermark below the frame the client replays first, so the client
     * replays from it, and distresses the table cache, so the next {@link #clear()}
     * frees every writer and rolls back what the batch has not committed. After a
     * failed {@link #commitBatch()} that frame is the failed table's first, otherwise
     * the batch's first. The caller owes that {@code clear()} and the response; capture
     * the error and the role-change flag first, because {@code clear()} resets both.
     */
    public void abandonCommitBatch() {
        markSequenceUnresolved(failedCommitBatchSequence != -1 ? failedCommitBatchSequence : firstCommitBatchSequence);
        tudCache.setDistressed();
        resetCommitBatch();
        // The batch's rows roll back, so its frames' schema feedback goes out with the error.
        failUncommittedSchemaFeedback();
    }

    /**
     * Clears the error of a frame that failed without leaving rows in the commit batch,
     * so that the batch commit owed before answering the frame reports its own.
     * <p>
     * The role-change flag is part of that error: the read-only gate sets it with
     * the refusal, and a demote that reverts before the batch's commit leaves the
     * commit successful. The caller has already captured the flag for the close
     * it owes this frame; left set here, it would report the successful commit
     * as failed and pin the ack watermark below rows the WAL holds, so the
     * client's replay after the close would duplicate them.
     */
    public void clearFrameErrorForBatchCommit() {
        error.clear();
        currentStatus = Status.OK;
        roleChangeClosePending = false;
    }

    /**
     * Commits the commit batch, one table at a time in the order the tables joined it,
     * and advances the cumulative-ack watermark over what it committed. A table commits
     * only while the table cache is healthy and the table's writer holds exactly its
     * batch rows.
     * <p>
     * The commits sequence under the role-switch read lock, held across all of them, and
     * the batch is refused as a whole, with nothing committed, when the node is read-only
     * under it. A role switch that waits for the lock gets it only after the last table's
     * commit, so a demote never splits the batch. Under SYNC and ADAPTIVE every table first
     * prepares its commit outside the lock ({@link WalWriter#prepareCommit()}): the event
     * append and the flush of its private WAL files. The lock then covers only the role
     * check and the sequencing, which under SYNC, or ADAPTIVE with no group window, still
     * fdatasyncs the sequencer log per table. A failed prepare refuses the whole batch with
     * nothing committed, at its first frame. A group flush that falls due while the tables
     * sequence runs after the unlock, and its failure does not fail the batch. QuestDB commits each table on its own, so a table
     * that fails after an earlier one committed leaves rows the client replays twice: a
     * storage fault, or a DROP, RENAME, SUSPEND WAL or REVOKE that lands while the table
     * waits in the batch. Refusals that hold already as a table joins keep it out of the
     * batch instead, see {@link #joinCommitBatch}.
     * <p>
     * On success the watermark is past the batch. On a failure the commits stop, and:
     * this state is in error, with {@code roleChangeClosePending} set for a read-only
     * refusal; the watermark is past the frames before the failed table's first frame,
     * whose rows all belong to tables that committed; {@link #getCommitBatchFailureSequence()}
     * names that first frame, which the client replays first; and the batch is still
     * pending, so the caller takes the batch-lost path ({@link #abandonCommitBatch()}).
     * Rows that the replayed frames added to tables that committed are in the WAL too,
     * and arrive a second time.
     */
    public boolean commitBatch() {
        final int n = commitBatchEntryCount;
        if (n > 0 && !commitBatchEntries(n)) {
            return false;
        }
        final long lastSeq = lastCommitBatchSequence;
        resetCommitBatch();
        setHighestProcessedSequence(lastSeq);
        // The ack that covers the batch carries its frames' schema feedback.
        promoteUncommittedSchemaFeedback();
        return true;
    }

    /**
     * The frame a failed {@link #commitBatch()} NACKs: the failed table's first frame,
     * where the client's replay starts. -1 when no batch commit has failed.
     */
    public long getCommitBatchFailureSequence() {
        return failedCommitBatchSequence;
    }

    /**
     * The number of tables this connection holds open whose entry keeps a schema parse.
     */
    @TestOnly
    public int getCachedSchemaCount() {
        return tudCache.getCachedSchemaCount();
    }

    @TestOnly
    public int getCommitBatchTableCount() {
        return commitBatchEntryCount;
    }

    /**
     * The number of batch commits that prepared their tables outside the role-switch lock.
     */
    @TestOnly
    public int getPreparePhaseCount() {
        return preparePhaseCount;
    }

    /**
     * The writer of the commit batch's table at {@code index}, in the order the tables
     * joined. Lets a test touch a batch table's rows behind the batch's back, which no
     * production path does.
     */
    @TestOnly
    public WalWriter getCommitBatchWriter(int index) {
        assert index < commitBatchEntryCount;
        return commitBatchEntries.getQuick(index).writer;
    }

    public long getFirstCommitBatchSequence() {
        return firstCommitBatchSequence;
    }

    /**
     * False once the table cache is distressed: a frame's failure left the connection's
     * writers in doubt, or rewinding a frame failed. A distressed cache commits nothing,
     * so the commit batch can then only be abandoned, see {@link #abandonCommitBatch()}.
     */
    public boolean isCommitBatchIntact() {
        return !tudCache.isDistressed();
    }

    public boolean isCommitBatchPending() {
        return firstCommitBatchSequence != -1;
    }

    /**
     * Appends the prepared plain frame to the commit batch, or opens a batch with it
     * when none is pending. Each table block goes to its table's writer: a table already
     * in the batch takes no table lookup and may create no column; a table new to the
     * batch takes the lookup, which may create the table and its columns, and joins with
     * this frame's sequence as its first. A block without rows joins nothing; for a table
     * outside the batch it still takes the lookup, as on the normal path. Before the
     * frame's first block of a table appends, the table's writer marks a savepoint.
     * <p>
     * A block cannot join when its table's batch rows changed under it, another
     * connection altered or dropped the table, the block needs a new column, or its
     * rows would reach the table's max-uncommitted-rows cap, at which the appender
     * would commit on its own. A table new to the batch whose commit would be refused does
     * not join either: the frame fails with the refusal. Nor can a frame that failed in
     * its preparation, or one that closes a deferred group.
     *
     * @return true when every block joined. False when this frame failed or cannot join:
     * the writers it appended to are back at their savepoints and the tables it brought
     * into the batch left it, so the batch can commit as it stands, unless
     * {@link #isCommitBatchIntact()} is false. A frame that failed leaves this state in
     * error; one that only could not join is prepared again from its first block.
     */
    public boolean joinCommitBatch(long seq) {
        assert !isDeferCommit();
        if (!isOk() || preparedMessageCursor == null || uncommittedDeferredRows || firstRowlessDeferredSequence != -1) {
            // Failed in its preparation, before touching a writer, or closes a deferred group.
            return false;
        }
        // A boundary commit may separate preparation from engine access, as on the
        // normal path. Frames that join a pending batch follow their preparation directly.
        if (!isCommitBatchPending() && !isLiveWriteAllowed()) {
            return false;
        }
        QwpTableBlockCursor block = preparedTableBlock;
        // Consumed: a frame that cannot join is prepared again for the normal path.
        preparedTableBlock = null;
        // The writer of a table new to the batch while its append is in flight.
        WalWriter newTableWriter = null;
        try {
            while (block != null) {
                final int blockRows = block.getRowCount();
                final CommitBatchEntry entry = findCommitBatchEntry(block.getTableNameUtf8());
                if (entry != null) {
                    if (blockRows > 0) {
                        if (!isCommitBatchEntryJoinable(entry, blockRows)) {
                            return leaveCommitBatch(seq);
                        }
                        if (entry.frameSequence != seq) {
                            // The frame's first block of this table.
                            entry.writer.markSavepoint();
                            entry.frameSequence = seq;
                            entry.frameStartRows = entry.rows;
                        }
                        // A block may not create a column while its table holds batch rows.
                        final boolean isAppended;
                        try {
                            isAppended = walAppender.appendToWalStreaming(securityContext, block, entry.tud, false);
                        } catch (Throwable th) {
                            captureErrorSchemaFeedback(entry.tud);
                            throw th;
                        }
                        if (!isAppended) {
                            return leaveCommitBatch(seq);
                        }
                        captureSchemaFeedback(entry.tud);
                        messageAppendedRows = true;
                        entry.rows += blockRows;
                        assert entry.writer.getUncommittedRowCount() == entry.rows : "a joining block committed or lost batch rows";
                    }
                } else {
                    final WalTableUpdateDetails tud;
                    try {
                        tud = tudCache.getTableUpdateDetails(
                                securityContext,
                                block.getTableNameUtf8(),
                                block.getSchema(),
                                block,
                                configuration.getQwpMaxTablesPerConnection()
                        );
                    } catch (CairoException e) {
                        captureFailedTableSchemaFeedback(block, e);
                        throw e;
                    }
                    if (tud == null) {
                        rejectMsg.clear();
                        rejectMsg.put("failed to create table update details for: ").put(block.getTableName());
                        reject(Status.INTERNAL_ERROR, rejectMsg, fd);
                        return leaveCommitBatch(seq);
                    }
                    if (blockRows > 0) {
                        // The cap check keeps the appender from committing this block on its own.
                        if (blockRows >= tud.getMetaMaxUncommittedRows()) {
                            return leaveCommitBatch(seq);
                        }
                        // The lookup refuses non-WAL tables, and every uncommitted row of the
                        // connection belongs to the batch, so a table outside it holds none.
                        final WalWriter walWriter = (WalWriter) tud.getWriter();
                        // A refusal that lands while the table waits in the batch fails its
                        // commit instead, see commitBatch().
                        try {
                            throwIfJoinRefused(tud);
                        } catch (Throwable th) {
                            // The NACK reports the table's schema, as on the normal path, where
                            // the append captures it before the commit refuses the table.
                            captureErrorSchemaFeedback(tud);
                            rejectCommitError(th);
                            return leaveCommitBatch(seq);
                        }
                        assert walWriter.getUncommittedRowCount() == 0 : "a table outside the commit batch holds uncommitted rows";
                        walWriter.markSavepoint();
                        newTableWriter = walWriter;
                        try {
                            walAppender.appendToWalStreaming(securityContext, block, tud, true);
                        } catch (Throwable th) {
                            captureErrorSchemaFeedback(tud);
                            throw th;
                        }
                        captureSchemaFeedback(tud);
                        newTableWriter = null;
                        messageAppendedRows = true;
                        assert walWriter.getUncommittedRowCount() == blockRows : "a block joining a new table committed or lost rows";
                        addCommitBatchEntry(tud, walWriter, seq, blockRows);
                    } else {
                        // Rowless: appends nothing, as on the normal path.
                        try {
                            walAppender.appendToWalStreaming(securityContext, block, tud, true);
                        } catch (Throwable th) {
                            captureErrorSchemaFeedback(tud);
                            throw th;
                        }
                        captureSchemaFeedback(tud);
                    }
                }
                block = preparedMessageCursor.hasNextTable() ? preparedMessageCursor.nextTable() : null;
            }
        } catch (Throwable e) {
            rejectMessageError(e);
            // A table new to the batch gets its entry only after its append returns, so a
            // failed append leaves nothing for rewindFrame: the appender cancelled the block,
            // and the writer holds none of the batch's rows. If the cancel failed too, the
            // writer stays mid columnar write. The batch commits without it, and this frame's
            // clear() hits the writer's refused rollback, marks the table cache distressed
            // and frees every writer.
            assert newTableWriter == null || newTableWriter.getUncommittedRowCount() == 0 : "a failed append left rows in its writer";
            rewindFrame(seq);
            return false;
        }
        if (firstCommitBatchSequence == -1) {
            firstCommitBatchSequence = seq;
        }
        lastCommitBatchSequence = seq;
        return true;
    }

    /**
     * Forgets the commit batch: its rows were committed, or are being rolled back.
     * The caller owns the watermark consequences.
     */
    public void resetCommitBatch() {
        for (int i = 0, n = commitBatchEntryCount; i < n; i++) {
            commitBatchEntries.getQuick(i).clear();
        }
        commitBatchEntryCount = 0;
        failedCommitBatchSequence = -1;
        firstCommitBatchSequence = -1;
        lastCommitBatchSequence = -1;
    }

    public CharSequence buildUnreplicableDurableErrorMessage() {
        rejectMsg.clear();
        rejectMsg.put("cannot acknowledge a write as replicated to a table that ")
                .put(unreplicableReason.length() > 0 ? unreplicableReason : "replicates nowhere")
                .put(" [table=")
                .put(unreplicableTableName)
                .put(']');
        return rejectMsg;
    }

    public void commit() {
        try {
            tudCache.commitAll(committedTxnConsumer);
            // commitAll covers every table this connection buffered rows for,
            // including rows accumulated by FLAG_DEFER_COMMIT frames -- the
            // deferred group (if any) is now durable in the WAL and the
            // cumulative-ack watermark may advance over it.
            uncommittedDeferredRows = false;
            // commitAll covered every frame of the group, rowless ones included.
            firstRowlessDeferredSequence = -1;
            deferredTableFirstSequences.clear();
        } catch (Throwable th) {
            tudCache.setDistressed();
            LOG.error().$('[').$(fd).$("] commit error: ").$(th).$();
            rejectCommitError(th);
        }
    }

    public void commitIfMaxUncommittedRowsReached() {
        try {
            uncommittedDeferredRows = tudCache.commitIfMaxUncommittedRowsReached(committedTxnConsumer);
        } catch (Throwable th) {
            tudCache.setDistressed();
            LOG.error().$('[').$(fd).$("] deferred commit error: ").$(th).$();
            rejectCommitError(th);
        }
    }

    public int computeAckPayloadSize() {
        int size = 9 + 2;
        ObjList<CharSequence> keys = pendingAckSeqTxns.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            size += 2 + Utf8s.utf8Bytes(keys.getQuick(i)) + 8;
        }
        return size;
    }

    public int computeDurableAckPayloadSize() {
        int size = 1 + 2;
        ObjList<CharSequence> keys = durableProgressSnapshot.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            size += 2 + Utf8s.utf8Bytes(keys.getQuick(i)) + 8;
        }
        return size;
    }

    public void finishMessageSchemaFeedback(boolean success, boolean committed) {
        if (!isSchemaEnabled) {
            return;
        }
        if (success) {
            if (committed) {
                moveFeedback(deferredSchemaFeedback, pendingAckSchemaFeedback);
                moveFeedback(messageSchemaFeedback, pendingAckSchemaFeedback);
            } else {
                moveFeedback(messageSchemaFeedback, deferredSchemaFeedback);
            }
        } else {
            moveFeedback(deferredSchemaFeedback, pendingErrorSchemaFeedback);
            moveFeedback(messageSchemaFeedback, pendingErrorSchemaFeedback);
        }
    }

    public int computeLocalDurableAckPayloadSize() {
        int size = 1 + 2;
        ObjList<CharSequence> keys = localDurableProgressSnapshot.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            size += 2 + Utf8s.utf8Bytes(keys.getQuick(i)) + 8;
        }
        return size;
    }

    /**
     * Number of tables this connection's update-details cache currently holds,
     * each with its WAL writer.
     */
    @TestOnly
    public int getCachedTableCount() {
        return tudCache.size();
    }

    public int getDeferredCloseCode() {
        return deferredCloseCode;
    }

    public CharSequence getDeferredCloseReason() {
        return deferredCloseReason;
    }

    public CharSequence getDeferredErrorMessage() {
        return deferredErrorMessage;
    }

    public long getDeferredErrorSequence() {
        return deferredErrorSequence;
    }

    public byte getDeferredErrorStatus() {
        return deferredErrorStatus;
    }

    public CharSequenceLongHashMap getDurableProgressSnapshot() {
        return durableProgressSnapshot;
    }

    public CharSequenceLongHashMap getLocalDurableProgressSnapshot() {
        return localDurableProgressSnapshot;
    }

    public String getErrorText() {
        return error.toString();
    }

    public long getHighestProcessedSequence() {
        return highestProcessedSequence;
    }

    public long getLastAckedSequence() {
        return lastAckedSequence;
    }

    public long getLastDataPassEndMicros() {
        return lastDataPassEndMicros;
    }

    public CharSequenceLongHashMap getPendingAckSeqTxns() {
        return pendingAckSeqTxns;
    }

    public int getPendingHandshakeBytes() {
        return pendingHandshakeBytes;
    }

    public int getRecvBufferLen() {
        return recvBufferLen;
    }

    public int getSendState() {
        return sendState;
    }

    /**
     * Address of the first staged frame byte not yet copied to the send buffer.
     */
    public long getStagedFrameCopyAddress() {
        return stagedFrameAddress + stagedFrameCopied;
    }

    /**
     * Number of staged frame bytes not yet copied to the send buffer.
     */
    public int getStagedFrameRemaining() {
        return stagedFrameSize - stagedFrameCopied;
    }

    public Status getStatus() {
        return currentStatus;
    }

    @TestOnly
    public QwpStreamingDecoder getStreamingDecoder() {
        return streamingDecoder;
    }

    /**
     * True when frame sync was lost during the close-echo wait and the recv
     * path is in read-and-discard mode -- see {@link #onCloseEchoSyncLost}.
     */
    public boolean hasLostCloseEchoSync() {
        return hasLostCloseEchoSync;
    }

    /**
     * Returns true if there are successfully processed messages that haven't been
     * ACKed yet and the send buffer is clear (READY state).
     */
    public boolean hasPendingAck() {
        return sendState == SEND_STATE_READY && highestProcessedSequence > lastAckedSequence;
    }

    /**
     * True while some of the staged frame has not reached the send buffer, see {@link #stageFrame}.
     */
    public boolean hasStagedFrame() {
        return stagedFrameSize > 0;
    }

    /**
     * True while the close-echo wait still owes the peer its write-side
     * half-close -- see {@link #onCloseEchoHalfCloseDeferred}.
     */
    public boolean hasPendingCloseEchoHalfClose() {
        return hasPendingCloseEchoHalfClose;
    }

    /**
     * True when this connection has committed seqTxns whose durable-upload
     * coverage has not yet been fully acked. Unlike
     * {@link #isDurableWorkFullyCovered} this reads only local state, so it is
     * immune to the registry advancing concurrently under a demote drain.
     */
    public boolean hasPendingDurableWork() {
        return pendingDurableSeqTxns.size() > 0;
    }

    public boolean hasProcessedDataInRecvPass() {
        return hasProcessedDataInRecvPass;
    }

    /**
     * Whether the message just processed appended at least one row.
     * <p>
     * A deferred frame may only be ack-covered when THIS frame's own rows are
     * durable. "Nothing is uncommitted on the connection" is not the same claim:
     * it is vacuously true for a frame that appended nothing.
     *
     * @see #markRowlessDeferredSequence(long) for why a rowless deferred frame
     * needs more than withholding its own ack
     */
    @TestOnly
    public boolean hasAppendedRowsInMessage() {
        return messageAppendedRows;
    }

    /**
     * True while WAL rows appended by FLAG_DEFER_COMMIT frames remain
     * uncommitted. While true, no cumulative OK ack may cover the deferred
     * frames' sequences -- see {@link #setHighestProcessedSequence}.
     * <p>
     * {@code QwpIngressUpgradeProcessor.handleBinaryMessage} also reads it to
     * decide whether an outgoing ack closes a run of withheld deferred frames
     * and so must flush eagerly rather than wait for the batch threshold.
     */
    public boolean hasUncommittedDeferredRows() {
        return uncommittedDeferredRows;
    }

    /**
     * True while a rowless FLAG_DEFER_COMMIT frame is withheld and blocks ack
     * coverage until {@link #commit()} closes its group -- see
     * {@link #markRowlessDeferredSequence(long)}.
     */
    public boolean hasWithheldRowlessDeferredFrame() {
        return firstRowlessDeferredSequence != -1;
    }

    public boolean isDeferCommit() {
        return QwpMessageHeader.isDeferCommit(bufferAddress, bufferPosition);
    }

    public boolean isDurableAckEnabled() {
        return durableAckEnabled;
    }

    public boolean isHandshakeFlushPending() {
        return handshakeFlushPending;
    }

    public boolean isOk() {
        return currentStatus == Status.OK;
    }

    public boolean isSchemaEnabled() {
        return isSchemaEnabled;
    }

    /**
     * True while the server has sent its role-change CLOSE frame and is holding
     * the connection open awaiting the client's CLOSE echo (RFC 6455 close
     * handshake) to confirm delivery of the final durable ack.
     */
    public boolean isAwaitingCloseEcho() {
        return closeEchoDeadline != -1;
    }

    /**
     * True when the close-echo wait has exhausted its grace budget and the
     * connection must be torn down without echo confirmation (availability over
     * the duplicate guard). Always false when no echo wait is in progress.
     */
    public boolean isCloseEchoWaitExpired() {
        return closeEchoDeadline != -1
                && configuration.getMicrosecondClock().getTicks() >= closeEchoDeadline;
    }

    public boolean isRoleChangeClosePending() {
        return roleChangeClosePending;
    }

    /**
     * Starts the bounded wait for the client's CLOSE echo after the role-change
     * CLOSE frame (preceded by the final durable ack) has been fully sent.
     * No-op when already waiting, so a follow-on poll cannot extend the deadline.
     */
    public void beginCloseEchoWait() {
        if (closeEchoDeadline == -1) {
            closeEchoDeadline = configuration.getMicrosecondClock().getTicks()
                    + CLOSE_ECHO_WAIT_GRACE_MICROS;
        }
    }

    /**
     * Starts (or keeps, if already started) the bounded deferral of a role-change
     * close, stashing {@code reason} for the eventual CLOSE frame. No-op when a
     * deferral is already in progress so the deadline is never extended by
     * follow-on gate-rejected frames.
     */
    public void deferRoleChangeClose(CharSequence reason) {
        if (roleChangeCloseDeferredDeadline == -1) {
            roleChangeCloseDeferredDeadline = configuration.getMicrosecondClock().getTicks()
                    + ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS;
            roleChangeCloseReason.clear();
            if (reason != null) {
                roleChangeCloseReason.put(reason);
            }
        }
    }

    public CharSequence getRoleChangeCloseReason() {
        return roleChangeCloseReason;
    }

    /**
     * True while a role-change close is deferred awaiting durable-upload coverage
     * of this connection's committed work.
     */
    public boolean isRoleChangeCloseDeferred() {
        return roleChangeCloseDeferredDeadline != -1;
    }

    /**
     * True once this connection has emitted (or is emitting) its role-change
     * CLOSE, whether that close deferred awaiting upload coverage or completed
     * on the first attempt. This -- not {@link #isRoleChangeCloseDeferred()} --
     * is the close-echo eligibility predicate: the CLOSE frame carries the final
     * durable ack in both cases. False for the whole deferral window.
     */
    public boolean isRoleChangeCloseInitiated() {
        return roleChangeCloseInitiated;
    }

    /**
     * Marks this connection as closing due to a role change (in-place
     * PRIMARY-&gt;REPLICA demote). Called immediately before the role-change
     * CLOSE is handed to {@code sendFatalClose} -- never while the close is only
     * deferred. Idempotent; reset only on {@code onDisconnected()}.
     */
    public void initiateRoleChangeClose() {
        roleChangeCloseInitiated = true;
    }

    /**
     * True when a deferred role-change close has exhausted its grace budget and
     * must proceed even with un-acked durable work (availability over the
     * duplicate guard). Always false when no deferral is in progress.
     */
    public boolean isRoleChangeCloseGraceExpired() {
        return roleChangeCloseDeferredDeadline != -1
                && configuration.getMicrosecondClock().getTicks() >= roleChangeCloseDeferredDeadline;
    }

    /**
     * Arms the post-CLOSE read-drain: the fatal CLOSE frame and FIN are on the
     * wire, and from here until the peer closes (or the
     * {@link #CLOSE_DRAIN_TIMEOUT_MICROS} budget runs out) the connection only
     * consumes and discards inbound bytes. Idempotent so a late re-entry cannot
     * extend the deadline.
     */
    public void beginCloseDrain() {
        if (closeDrainDeadline == -1) {
            closeDrainDeadline = configuration.getMicrosecondClock().getTicks()
                    + CLOSE_DRAIN_TIMEOUT_MICROS;
        }
    }

    /**
     * True while the connection lingers in the post-CLOSE read-drain awaiting
     * the peer's close (or the drain deadline).
     */
    public boolean isCloseDraining() {
        return closeDrainDeadline != -1;
    }

    /**
     * True when the post-CLOSE read-drain has exhausted its budget and the
     * connection must disconnect even though the peer has not closed. Always
     * false when no drain is in progress.
     */
    public boolean isCloseDrainExpired() {
        return closeDrainDeadline != -1
                && configuration.getMicrosecondClock().getTicks() >= closeDrainDeadline;
    }

    /**
     * True once the server's CLOSE frame is on the wire: the connection either
     * awaits the client's close echo or drains inbound bytes. RFC 6455 permits
     * no frame after that CLOSE.
     */
    public boolean hasSentClose() {
        return closeEchoDeadline != -1 || closeDrainDeadline != -1;
    }

    /**
     * Returns the full-coverage result produced by the most recent
     * {@link #collectDurableProgress(DurableAckRegistry)} traversal.
     */
    public boolean isDurableProgressSnapshotFullyUploaded() {
        return isDurableProgressSnapshotFullyUploaded;
    }

    /**
     * True when every seqTxn this connection has committed but not yet durably
     * acked is covered by the durability frontier of this connection's
     * strongest granted tier ({@link #durableAckTiers}), so a durable ack flushed at this point
     * would advance the client's replay watermark past all of this connection's
     * committed work, leaving no replay window.
     * Trivially true when nothing is pending (or durable ack is disabled:
     * {@code pendingDurableSeqTxns} is only populated when enabled).
     * <p>
     * This coverage-only traversal exists for the send-blocked path, where
     * {@code durableProgressSnapshot} may belong to an in-flight durable ACK
     * and must remain unchanged until {@link #onDurableAckSent()} consumes it.
     * <p>
     * Uses the same frontier selection as {@link #collectDurableProgress}, which builds the final durable ack
     * from the negotiated tier's frontier: the predicate asks whether that ack covers everything. The
     * replicated frontier of a {@link DurabilityTier#LOCAL} connection in OSS is always {@code -1}, so testing
     * it here would keep the predicate false and make every role-change close wait out the full
     * {@link #ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS} grace.
     */
    public boolean isDurableWorkFullyCovered(DurableAckRegistry registry) {
        final boolean isReplicatedTier = DurabilityTier.hasReplicated(durableAckTiers);
        ObjList<CharSequence> tableNames = pendingDurableSeqTxns.keys();
        for (int i = 0, n = tableNames.size(); i < n; i++) {
            CharSequence tableName = tableNames.getQuick(i);
            TableIncarnation incarnation = tableIncarnations.get(tableName);
            if (incarnation == null) {
                return false;
            }
            final long pendingSeqTxn = pendingDurableSeqTxns.get(tableName);
            resolveCoveredSeqTxn(registry, isReplicatedTier, tableName, incarnation, pendingSeqTxn, false);
            if (!isLastResolvedAllReplicableUploaded) {
                return false;
            }
        }
        return true;
    }

    public long getUnreplicableSequence() {
        return unreplicableSequence;
    }

    public boolean hasUnreplicablePendingWork() {
        return unreplicableSequence >= 0;
    }

    public boolean isPipelineBrokenByUnreplicableWork() {
        return isPipelineBrokenByUnreplicableWork;
    }

    public boolean isUnreplicableErrorSent() {
        return isUnreplicableErrorSent;
    }

    public void markPipelineBrokenByUnreplicableWork() {
        isPipelineBrokenByUnreplicableWork = true;
    }

    public void markUnreplicableErrorSent() {
        isUnreplicableErrorSent = true;
    }

    public boolean isSendReady() {
        return sendState == SEND_STATE_READY;
    }

    public boolean isSending() {
        return sendState != SEND_STATE_READY;
    }

    public boolean isWsHandshakeSent() {
        return wsHandshakeSent;
    }

    /**
     * Records a sequence number that was consumed from the wire but will get
     * neither a commit nor an error response -- the role-change close paths.
     * Keeps the minimum across calls; {@link #setHighestProcessedSequence}
     * refuses to advance the cumulative-ack watermark to or past it.
     */
    public void markSequenceUnresolved(long seq) {
        if (firstUnresolvedSequence == -1 || seq < firstUnresolvedSequence) {
            firstUnresolvedSequence = seq;
        }
    }

    // Survives per-message clear(); reset only on onDisconnected().
    public boolean hasUnresolvedSequence() {
        return firstUnresolvedSequence != -1;
    }

    /**
     * Records that a FLAG_DEFER_COMMIT frame which appended NO rows was withheld
     * at {@code seq}, so no later ack may cover it until the group commits.
     * Keeps the minimum across calls.
     * <p>
     * Withholding such a frame's own ack is not enough, because an OK ack is
     * CUMULATIVE and {@link #setHighestProcessedSequence} assigns rather than
     * increments: a later row-bearing deferred frame whose own rows have become
     * durable would otherwise jump the watermark straight over it.
     * <p>
     * The row-bearing case needs no such marker, but not because those frames
     * are self-contained -- in delta-dictionary mode they carry a delta section
     * that later frames reference by id. It is safe because the client can
     * re-derive that: it keeps a lifetime mirror of every delta it has sent and
     * replays the whole dictionary as a catch-up before any post-reconnect
     * traffic, so trimming such a frame orphans nothing.
     * <p>
     * A rowless deferred frame is the case with no such re-derivation. The
     * full-dictionary chunks of the client's dictionary-chunk publisher carry symbol
     * state that the data frames after them reference, and that mode
     * deliberately sends no catch-up. Its own contract says so -- the chunks
     * "cannot be trimmed away ahead of the data frames that depend on them".
     */
    public void markRowlessDeferredSequence(long seq) {
        if (firstRowlessDeferredSequence == -1 || seq < firstRowlessDeferredSequence) {
            firstRowlessDeferredSequence = seq;
        }
    }

    /**
     * Records a FLAG_DEFER_COMMIT frame at {@code seq} whose ack is being
     * withheld. A frame that appended rows needs nothing beyond the withholding
     * itself -- once its rows commit, a later cumulative ack may cover it. A
     * rowless one must additionally block coverage; see
     * {@link #markRowlessDeferredSequence(long)}.
     */
    public void withholdDeferredFrame(long seq) {
        if (!messageAppendedRows) {
            markRowlessDeferredSequence(seq);
        }
    }

    /**
     * Arms the deferred-rows clamp outright, without asking the TUD cache.
     * <p>
     * No production caller remains: the deferred-frame path derives the clamp
     * through {@link #commitIfMaxUncommittedRowsReached()}. Kept so tests can put
     * the clamp into a known state without standing up a cache that holds
     * uncommitted rows. Cleared by {@link #commit()} (successful commitAll) or
     * {@link #clear()} (rollback).
     */
    @TestOnly
    public void markUncommittedDeferredRows() {
        uncommittedDeferredRows = true;
    }

    /**
     * Recomputes the deferred-rows clamp from what this connection actually
     * holds uncommitted, and returns the result.
     * <p>
     * The per-table force-commit at the max-uncommitted-rows cap fires for
     * whichever tables crossed the cap, so after a deferred frame the
     * connection may hold everything, something, or nothing uncommitted. The
     * clamp exists to keep the cumulative-ack watermark off sequences whose
     * rows the server can still roll back (#7144); once a force-commit has left
     * nothing uncommitted, the deferred frames are as durable as a committed
     * one and the watermark may cover them. Acking there is what keeps a
     * mid-group reconnect from replaying -- and so duplicating -- rows the
     * server has already written.
     * <p>
     * The clamp releases only when NO live table holds uncommitted rows; any
     * table still holding rows keeps it set, so the "ack implies committed"
     * guarantee is unchanged.
     *
     * @return {@code true} if rows remain uncommitted (the watermark stays clamped)
     */
    public boolean refreshUncommittedDeferredRows() {
        uncommittedDeferredRows = tudCache.hasUncommittedRows();
        return uncommittedDeferredRows;
    }

    /**
     * Answers whether a cumulative OK ack may cover the FLAG_DEFER_COMMIT frame
     * just processed. The preceding force-commit traversal updates the clamp,
     * so this decision does not rescan the table cache. This is the whole ack
     * decision for the deferred path; {@code QwpIngressUpgradeProcessor.handleBinaryMessage}
     * only wires it up.
     * <p>
     * Both terms are load-bearing, and each guards a different failure:
     * <ul>
     * <li>Nothing uncommitted -- otherwise an ack would let a store-and-forward
     * client trim rows the server can still roll back (#7144).</li>
     * <li>This frame appended rows -- "nothing uncommitted" is vacuously true
     * for a frame that appended none, and the client emits exactly such frames:
     * its dictionary chunks carry {@code tableCount=0} with FLAG_DEFER_COMMIT,
     * and the data frames after them reference the ids those chunks register.
     * Acking a chunk would let the client trim it away from the frames that
     * depend on it, and a reconnect would then replay symbol ids nothing
     * registered.</li>
     * </ul>
     * The force-commit traversal runs even for a frame that appended nothing,
     * so the clamp cannot stay stale from an earlier frame.
     *
     * @return {@code true} if the ack may cover this frame
     */
    public boolean refreshDeferredAckCoverage() {
        return !uncommittedDeferredRows && messageAppendedRows;
    }

    public long nextMessageSequence() {
        return messageSequence++;
    }

    public void of(long fd, SecurityContext securityContext) {
        this.fd = fd;
        this.securityContext = securityContext;
    }

    /**
     * Records that an ACK send was blocked by a full OS buffer.
     * Transitions from READY to RESUME_ACK state. Snapshots the
     * pending per-table seqTxns (already written to the OS buffer)
     * and clears the map so new commits accumulate fresh.
     */
    public void onAckBlocked(long sequence) {
        sendState = SEND_STATE_RESUME_ACK;
        resumeAckSequence = sequence;
        resumeAckSeqTxns.clear();
        resumeAckSeqTxns.putAll(pendingAckSeqTxns);
        pendingAckSeqTxns.clear();
        clearFeedback(pendingAckSchemaFeedback);
    }

    /**
     * Records a successful ACK send. Stays in READY state.
     */
    public void onAckSent(long sequence) {
        lastAckedSequence = sequence;
        pendingAckSeqTxns.clear();
        clearFeedback(pendingAckSchemaFeedback);
    }

    /**
     * Records that the next {@code count} bytes of the staged frame were copied to the send
     * buffer. The frame stops being staged once all its bytes were.
     */
    public void onStagedFrameCopied(int count) {
        assert count > 0 && count <= getStagedFrameRemaining();
        stagedFrameCopied += count;
        if (stagedFrameCopied == stagedFrameSize) {
            stagedFrameCopied = 0;
            stagedFrameSize = 0;
        }
    }

    /**
     * Records that the arming half-close of the close-echo wait was deferred
     * because the socket still held pending TLS write data. Every recv-driven
     * re-entry retries the half-close until the ciphertext drains, so the peer
     * still gets FIN behind an intact CLOSE record.
     */
    public void onCloseEchoHalfCloseDeferred() {
        hasPendingCloseEchoHalfClose = true;
    }

    /**
     * Records that the close-echo wait's write-side half-close went out, so no
     * re-entry retries it.
     */
    public void onCloseEchoHalfClosed() {
        hasPendingCloseEchoHalfClose = false;
    }

    /**
     * Records that WebSocket frame sync died during the close-echo wait: a
     * too-big inbound frame jammed the recv machinery, so the CLOSE echo can
     * never be parsed. The recv path switches to read-and-discard until the
     * echo grace expires or the peer's FIN arrives.
     */
    public void onCloseEchoSyncLost() {
        hasLostCloseEchoSync = true;
    }

    /**
     * Records that the close response to a client-initiated CLOSE was
     * partially flushed to the OS buffer. The framework's send buffer holds
     * the rest; the resume path finishes the flush and disconnects
     * unconditionally -- the client's CLOSE is already consumed, so the close
     * handshake is complete once the tail lands and no echo wait applies.
     */
    public void onCloseResponseSendBlocked() {
        sendState = SEND_STATE_RESUME_CLOSE_RESPONSE;
    }

    /**
     * Records that a client-initiated CLOSE arrived while its pre-response ack
     * flush left a send parked. Stores the normalized close code for the resume
     * path and chains the send state so the ack frame -- the client's LAST
     * cumulative/durable ack -- is not lost to the teardown. The caller must
     * propagate the write backpressure.
     */
    public void onClientCloseBlockedBehindAck(int responseCode) {
        assert sendState == SEND_STATE_RESUME_ACK || sendState == SEND_STATE_RESUME_DURABLE_ACK
                : "onClientCloseBlockedBehindAck called in wrong state: " + sendState;
        pendingCloseResponseCode = responseCode;
        if (sendState == SEND_STATE_RESUME_ACK) {
            sendState = SEND_STATE_RESUME_ACK_THEN_CLOSE_RESPONSE;
        } else if (sendState == SEND_STATE_RESUME_DURABLE_ACK) {
            sendState = SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE_RESPONSE;
        }
    }

    public int getPendingCloseResponseCode() {
        return pendingCloseResponseCode;
    }

    /**
     * Records that a durable-ack send was blocked by a full OS buffer.
     * Transitions from READY to RESUME_DURABLE_ACK. The durableProgressSnapshot
     * is retained so onDurableAckSent() can update lastDurableSeqTxns on resume.
     */
    public void onDurableAckBlocked() {
        sendState = SEND_STATE_RESUME_DURABLE_ACK;
    }

    /**
     * Marks which stream the next durable-ack frame belongs to. Set before
     * each send; a blocked send keeps the value so the resume path
     * advances the right stream's watermark in {@link #onDurableAckSent()}.
     */
    public void setSendingLocalDurableAck(boolean isLocalStream) {
        this.isSendingLocalDurableAck = isLocalStream;
    }

    /**
     * Records a successful durable-ack send. Updates lastDurableSeqTxns
     * from the current durableProgressSnapshot so that the next
     * collectDurableProgress() only reports further advances. Removes
     * tables from the pending set when the durable watermark has caught
     * up to or exceeded the committed seqTxn.
     */
    public void onDurableAckSent() {
        if (isSendingLocalDurableAck) {
            // Additive LOCAL stream: advance its watermark only. Pruning of the
            // pending set belongs to the replicated (laggard) stream -- the
            // local frontier always runs ahead of replicated coverage.
            ObjList<CharSequence> localKeys = localDurableProgressSnapshot.keys();
            for (int i = 0, n = localKeys.size(); i < n; i++) {
                CharSequence tableName = localKeys.getQuick(i);
                lastLocalDurableSeqTxns.put(tableName, localDurableProgressSnapshot.get(tableName));
            }
            isSendingLocalDurableAck = false;
            return;
        }
        ObjList<CharSequence> keys = durableProgressSnapshot.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            CharSequence tableName = keys.getQuick(i);
            long durableSeqTxn = durableProgressSnapshot.get(tableName);
            if (retiredIncarnations.size() > 0) {
                releaseReportedIncarnations(tableName, durableSeqTxn);
            }
            final TableIncarnation incarnation = tableIncarnations.get(tableName);
            assert incarnation != null;
            if (durableSeqTxn >= pendingDurableSeqTxns.get(tableName)) {
                incarnation.clearCommittedSeqTxns();
                // Watermark caught up: prune the per-table pending
                // tracking so these maps don't grow one entry per unique
                // table name for the connection's lifetime. A later commit
                // to the same table re-populates via recordCommittedTable.
                // tableIncarnations keeps its entry: it anchors the name's
                // wire seqTxns for as long as the client keeps its watermark.
                int seqIdx = pendingDurableSeqTxns.keyIndex(tableName);
                if (seqIdx < 0) {
                    pendingDurableSeqTxns.removeAt(seqIdx);
                }
                int ldsIdx = lastDurableSeqTxns.keyIndex(tableName);
                if (ldsIdx < 0) {
                    lastDurableSeqTxns.removeAt(ldsIdx);
                }
                int llsIdx = lastLocalDurableSeqTxns.keyIndex(tableName);
                if (llsIdx < 0) {
                    lastLocalDurableSeqTxns.removeAt(llsIdx);
                }
            } else {
                incarnation.pruneCommittedUpTo(durableSeqTxn);
                // Pending still ahead of durable watermark — remember
                // what we reported so the next collectDurableProgress
                // only reports further advances.
                lastDurableSeqTxns.put(tableName, durableSeqTxn);
            }
        }
    }

    @Override
    public void onDisconnected() {
        clear();
        streamingDecoder.reset();
        tudCache.reset();
        connectionSymbolDict.clear();  // Reset delta symbol dictionary on disconnect

        // Reset WebSocket connection state
        highestProcessedSequence = -1;
        lastAckedSequence = -1;
        hasProcessedDataInRecvPass = false;
        lastDataPassEndMicros = 0;
        messageSequence = 0;
        recvBufferLen = 0;
        resumeAckSequence = -1;
        sendState = SEND_STATE_READY;
        clearDeferredError();
        clearDeferredClose();
        closeDrainDeadline = -1;
        closeEchoDeadline = -1;
        hasLostCloseEchoSync = false;
        hasPendingCloseEchoHalfClose = false;
        pendingCloseResponseCode = -1;
        roleChangeCloseDeferredDeadline = -1;
        roleChangeCloseInitiated = false;
        roleChangeCloseReason.clear();
        firstUnresolvedSequence = -1;
        firstRowlessDeferredSequence = -1;
        wsHandshakeSent = false;
        isSchemaEnabled = false;
        if (tudCache != null) {
            tudCache.setFailedSchemaFeedback(null);
        }

        // Drop any durable-ack state; the connection is going away, so even if
        // uploads complete later, there is nobody left to notify.
        durableAckEnabled = false;
        durableAckTiers = DurabilityTier.NONE;
        pendingAckSeqTxns.clear();
        pendingAckSchemaFeedback.clear();
        pendingErrorSchemaFeedback.clear();
        messageSchemaFeedback.clear();
        deferredSchemaFeedback.clear();
        pendingDurableSeqTxns.clear();
        resumeAckSeqTxns.clear();
        lastDurableSeqTxns.clear();
        lastLocalDurableSeqTxns.clear();
        durableProgressSnapshot.clear();
        localDurableProgressSnapshot.clear();
        isDurableProgressSnapshotFullyUploaded = false;
        isSendingLocalDurableAck = false;
        unreplicableTableName.clear();
        unreplicableReason.clear();
        unreplicableSequence = -1;
        isUnreplicableErrorSent = false;
        isPipelineBrokenByUnreplicableWork = false;
        isLastResolvedAllReplicableUploaded = false;
        releaseIncarnations();
        // A pooled context must not keep the staging memory.
        freeStagedFrame();

        // Log cache stats before clearing (only if there were any lookups)
        long hits = symbolCache.getCacheHits();
        long misses = symbolCache.getCacheMisses();
        if (hits + misses > 0) {
            LOG.info()
                    .$("symbol cache stats [fd=").$(fd)
                    .$(", hits=").$(hits)
                    .$(", misses=").$(misses)
                    .$(", hitRate=").$(symbolCache.getHitRatePercent())
                    .$("%]").$();
        }
        symbolCache.clear();
    }

    public void onErrorBlocked(byte status, long sequence, CharSequence errorMessage) {
        deferredErrorStatus = status;
        deferredErrorSequence = sequence;
        deferredErrorMessage.clear();
        if (errorMessage != null) {
            deferredErrorMessage.put(errorMessage);
        }

        if (sendState == SEND_STATE_RESUME_ACK || sendState == SEND_STATE_RESUME_ACK_THEN_ERROR) {
            sendState = SEND_STATE_RESUME_ACK_THEN_ERROR;
        } else if (sendState == SEND_STATE_RESUME_DURABLE_ACK || sendState == SEND_STATE_RESUME_DURABLE_ACK_THEN_ERROR) {
            // A durable-ack send was partially written before the error arose.
            // Preserve the in-flight frame; the resume handler will finish it and
            // then send the deferred error.
            sendState = SEND_STATE_RESUME_DURABLE_ACK_THEN_ERROR;
        } else {
            sendState = SEND_STATE_RESUME_ERROR;
        }
    }

    public void onErrorSent() {
        clearDeferredError();
        clearFeedback(pendingErrorSchemaFeedback);
        sendState = SEND_STATE_READY;
    }

    /**
     * Records that the CLOSE frame itself was partially flushed to the OS buffer.
     * The framework's send buffer holds the rest; the resume path will finish
     * flushing and then disconnect. Deferred close-code/reason are no longer
     * needed because the bytes are already written.
     */
    public void onFatalCloseSendBlocked() {
        clearDeferredClose();
        sendState = SEND_STATE_RESUME_CLOSE;
    }

    /**
     * Records that a fatal CLOSE could not be written immediately because an
     * ACK/durable-ACK/error response is in flight. Stores the close code and
     * reason so the resume path can emit the CLOSE frame after the in-flight
     * response drains.
     */
    public void onFatalCloseBlocked(int closeCode, CharSequence reason) {
        deferredCloseCode = closeCode;
        deferredCloseReason.clear();
        if (reason != null) {
            deferredCloseReason.put(reason);
        }

        if (sendState == SEND_STATE_RESUME_ACK || sendState == SEND_STATE_RESUME_ACK_THEN_ERROR
                || sendState == SEND_STATE_RESUME_ACK_THEN_CLOSE) {
            sendState = SEND_STATE_RESUME_ACK_THEN_CLOSE;
        } else if (sendState == SEND_STATE_RESUME_DURABLE_ACK
                || sendState == SEND_STATE_RESUME_DURABLE_ACK_THEN_ERROR
                || sendState == SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE) {
            sendState = SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE;
        } else if (sendState == SEND_STATE_RESUME_CLOSE || sendState == SEND_STATE_RESUME_CLOSE_RESPONSE) {
            // The parked bytes ARE a CLOSE frame -- a previous fatal close or
            // the close response to a client-initiated CLOSE was partially
            // flushed. Either way a CLOSE is already on the wire and nothing
            // may follow it (RFC 6455); the resume path finishes that flush
            // and disconnects, so the just-stored code/reason are redundant.
            clearDeferredClose();
        } else if (sendState == SEND_STATE_RESUME_ACK_THEN_CLOSE_RESPONSE
                || sendState == SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE_RESPONSE) {
            // A close response to a client-initiated CLOSE is already queued
            // behind the parked ack. That response IS a CLOSE frame and the
            // continuation disconnects right after it, so the fatal close is
            // redundant: keep the continuation (it still delivers the final
            // ack first) and drop the just-stored code/reason.
            clearDeferredClose();
        } else {
            // RESUME_PONG / RESUME_ERROR (or a re-entered DRAIN_THEN_CLOSE):
            // some non-ack response is parked. Drain it on resume, then flush
            // final ack/durable-ack progress and emit the stored CLOSE frame.
            // The previous collapse to RESUME_CLOSE was wrong on two counts:
            // RESUME_CLOSE assumes the parked bytes are the CLOSE frame
            // itself, so the deferred CLOSE was never written (the client saw
            // a bare FIN with no close code), and the final durable ack was
            // dropped with it, leaving a durable-ack client's replay
            // watermark stale (reconnect-replay duplicates).
            clearDeferredError();
            sendState = SEND_STATE_RESUME_DRAIN_THEN_CLOSE;
        }
    }

    /**
     * Records that a PONG send was blocked by a full OS buffer.
     * Transitions from READY to RESUME_PONG; the framework parks the
     * connection for write so resumeSend can drain the parked bytes.
     */
    public void onPongBlocked() {
        sendState = SEND_STATE_RESUME_PONG;
    }

    public void onRecvPassComplete(boolean isIdleWriterReleaseEnabled) {
        if (hasProcessedDataInRecvPass) {
            if (isIdleWriterReleaseEnabled) {
                // Start idle time after processing and sends, including slow or blocked passes.
                lastDataPassEndMicros = configuration.getMicrosecondClock().getTicks();
            }
            hasProcessedDataInRecvPass = false;
        }
    }

    /**
     * Completes a resumed ACK send that was previously blocked.
     */
    public void onResumeAckComplete() {
        lastAckedSequence = resumeAckSequence;
        resumeAckSequence = -1;
        resumeAckSeqTxns.clear();
        sendState = SEND_STATE_READY;
    }

    /**
     * Completes a resumed fatal CLOSE send that was previously blocked. Returns
     * to READY so the recv-side drains keep working while the connection is held
     * open awaiting the client's CLOSE echo.
     */
    public void onResumeCloseComplete() {
        sendState = SEND_STATE_READY;
    }

    /**
     * Completes the drain of a parked non-ack response (pong or error
     * response) that a deferred fatal CLOSE was queued behind. Returns to
     * READY so the caller can flush final ack/durable-ack progress and emit
     * the deferred CLOSE frame.
     */
    public void onResumeDrainComplete() {
        sendState = SEND_STATE_READY;
    }

    /**
     * Completes a resumed durable-ack send that was previously blocked.
     */
    public void onResumeDurableAckComplete() {
        onDurableAckSent();
        sendState = SEND_STATE_READY;
    }

    public void onResumeErrorComplete() {
        clearDeferredError();
        clearFeedback(pendingErrorSchemaFeedback);
        sendState = SEND_STATE_READY;
    }

    /**
     * Completes a resumed PONG send that was previously blocked. No further
     * follow-up work is required -- the pong frame is the entire response,
     * so the connection just returns to READY for the next recv cycle.
     */
    public void onResumePongComplete() {
        sendState = SEND_STATE_READY;
    }

    public void onResumeSchemaComplete() {
        sendState = SEND_STATE_READY;
    }

    public void onSchemaBlocked() {
        sendState = SEND_STATE_RESUME_SCHEMA;
    }

    public void prepareMessage() {
        clearPreparedMessage();
        messageAppendedRows = false;
        if (bufferPosition == 0 || !isOk()) {
            return;
        }
        try {
            if (!isLiveWriteAllowed()) {
                return;
            }
            // Verify the message version matches what was negotiated during the upgrade
            if (bufferPosition >= QwpConstants.HEADER_SIZE) {
                byte messageVersion = Unsafe.getByte(bufferAddress + QwpConstants.HEADER_OFFSET_VERSION);
                if (messageVersion != negotiatedVersion) {
                    rejectMsg.clear();
                    rejectMsg.put("message version ").put(messageVersion)
                            .put(" does not match negotiated version ").put(negotiatedVersion);
                    reject(Status.PARSE_ERROR, rejectMsg, fd);
                    return;
                }
            }

            // Decode using streaming decoder with delta symbol dictionary support
            preparedMessageCursor = streamingDecoder.decode(
                    bufferAddress, bufferPosition, connectionSymbolDict);

            // A redefined client symbol dictionary (orphan-adoption replays a
            // different sender's dict-from-0 into this connection, remapping
            // existing client symbol IDs to new strings) leaves the
            // clientSymbolId -> tableSymbolId cache pointing at the prior
            // sender's keys. Drop it so symbols re-resolve against the
            // refreshed dictionary; the watermark check alone cannot catch a
            // remap that adds no new table symbols.
            if (preparedMessageCursor.isSymbolDictRedefined()) {
                symbolCache.clear();
            }

            preparedTableBlock = preparedMessageCursor.hasNextTable() ? preparedMessageCursor.nextTable() : null;
        } catch (Throwable e) {
            rejectMessageError(e);
        }
    }

    @TestOnly
    public void processMessage() {
        prepareMessage();
        processPreparedMessage();
    }

    public void processPreparedMessage() {
        if (!isOk() || preparedMessageCursor == null) {
            return;
        }
        final boolean isDeferred = isDeferCommit();
        final long seq = Math.max(0L, messageSequence - 1L);
        try {
            // A boundary commit may separate preparation from engine access.
            if (!isLiveWriteAllowed()) {
                return;
            }
            QwpTableBlockCursor tableBlock = preparedTableBlock;
            preparedTableBlock = null;
            while (tableBlock != null) {
                WalTableUpdateDetails tud;
                try {
                    tud = tudCache.getTableUpdateDetails(
                            securityContext,
                            tableBlock.getTableNameUtf8(),
                            tableBlock.getSchema(),
                            tableBlock,
                            configuration.getQwpMaxTablesPerConnection()
                    );
                } catch (CairoException e) {
                    captureFailedTableSchemaFeedback(tableBlock, e);
                    throw e;
                }
                if (tud == null) {
                    rejectMsg.clear();
                    rejectMsg.put("failed to create table update details for: ").put(tableBlock.getTableName());
                    reject(Status.INTERNAL_ERROR, rejectMsg, fd);
                    return;
                }

                // Read BEFORE the append: the cursor is consumed by it, and a
                // metadata-change retry resets row iteration.
                final boolean blockHasRows = tableBlock.getRowCount() > 0;
                try {
                    if (blockHasRows) {
                        throwIfReplicatedAckRefused(tud.getTableToken());
                    }
                    walAppender.appendToWalStreaming(securityContext, tableBlock, tud);
                } catch (Throwable th) {
                    captureErrorSchemaFeedback(tud);
                    throw th;
                }
                captureSchemaFeedback(tud);
                if (blockHasRows) {
                    messageAppendedRows = true;
                    if (isDeferred && durableAckEnabled) {
                        final String tableName = tud.getTableToken().getTableName();
                        final int deferredIdx = deferredTableFirstSequences.keyIndex(tableName);
                        if (deferredIdx > -1) {
                            deferredTableFirstSequences.putAt(deferredIdx, tableName, seq);
                        }
                    }
                }
                tableBlock = preparedMessageCursor.hasNextTable() ? preparedMessageCursor.nextTable() : null;
            }
        } catch (Throwable e) {
            rejectMessageError(e);
        }
    }

    /**
     * Re-parks a deferred fatal CLOSE behind an ack/durable-ack send that
     * blocked during the resume path's pre-close flush
     * ({@code QwpIngressUpgradeProcessor#finishDeferredFatalClose}). The
     * deferred close code/reason are already stored from the original
     * {@link #onFatalCloseBlocked} call, so this performs only the state
     * transition. Routing the stored reason back through onFatalCloseBlocked
     * would clear the reason sink and then append it to itself, losing the
     * reason.
     */
    public void reArmDeferredFatalClose() {
        assert sendState == SEND_STATE_RESUME_ACK || sendState == SEND_STATE_RESUME_DURABLE_ACK
                : "reArmDeferredFatalClose called in wrong state: " + sendState;
        if (sendState == SEND_STATE_RESUME_ACK) {
            sendState = SEND_STATE_RESUME_ACK_THEN_CLOSE;
        } else if (sendState == SEND_STATE_RESUME_DURABLE_ACK) {
            sendState = SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE;
        }
    }

    /**
     * Re-parks the client-close response continuation behind an ack send that
     * blocked during the resume path's pre-response flush. The response code is
     * already stored by {@link #onClientCloseBlockedBehindAck(int)}, so this is
     * the state transition only -- the mirror of
     * {@link #reArmDeferredFatalClose()}.
     */
    public void reArmClientCloseResponse() {
        assert sendState == SEND_STATE_RESUME_ACK || sendState == SEND_STATE_RESUME_DURABLE_ACK
                : "reArmClientCloseResponse called in wrong state: " + sendState;
        if (sendState == SEND_STATE_RESUME_ACK) {
            sendState = SEND_STATE_RESUME_ACK_THEN_CLOSE_RESPONSE;
        } else if (sendState == SEND_STATE_RESUME_DURABLE_ACK) {
            sendState = SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE_RESPONSE;
        }
    }

    public void reject(Status status, CharSequence errorText, long fd) {
        currentStatus = status;
        error.clear();
        if (errorText != null) {
            error.put(errorText, 0, Math.min(errorText.length(), maxResponseErrorMessageLength));
        } else {
            error.put("(no error message)");
        }
        this.fd = fd;
        LOG.error().$('[').$(fd).$("] rejected [status=").$(status).$(", error=").$safe(errorText).$(']').$();
    }

    public void releaseIdleWriters() {
        tudCache.releaseIdleWriters();
    }

    /**
     * Sets a hook that a batch commit runs after it prepared its tables and before it takes the role-switch
     * lock. A throw from it leaves the commit as an unexpected error out of {@link #commitBatch()} would.
     */
    @TestOnly
    public void setAfterPreparePhaseHook(Runnable afterPreparePhaseHook) {
        this.afterPreparePhaseHook = afterPreparePhaseHook;
    }

    public void setDurableAckEnabled(boolean durableAckEnabled) {
        this.durableAckEnabled = durableAckEnabled;
    }

    public void setDurableAckTiers(int tiers) {
        this.durableAckTiers = tiers;
    }

    public int getDurableAckTiers() {
        return durableAckTiers;
    }

    public void setHandshakeFlushPending(boolean pending) {
        this.handshakeFlushPending = pending;
    }

    public void setHighestProcessedSequence(long highestProcessedSequence) {
        // LAST-RESORT CONTAINMENT for the cumulative-ack leapfrog: a sequence
        // flagged by markSequenceUnresolved was refused without an error
        // response, so no cumulative OK ack may ever cover it -- the client
        // would trim its store-and-forward slot for rows the server never
        // wrote. The deferral gate in the upgrade processor's
        // handleBinaryMessage must prevent any commit after such a refusal;
        // if the watermark still tries to advance past the unresolved
        // sequence, that gate has regressed. Clamp and scream: the client
        // stalls on acks and replays after the close -- an availability hit,
        // never data loss.
        if (firstUnresolvedSequence != -1 && highestProcessedSequence >= firstUnresolvedSequence) {
            LOG.critical().$('[').$(fd)
                    .$("] cumulative-ack watermark tried to leapfrog an unresolved sequence; clamping [requested=")
                    .$(highestProcessedSequence)
                    .$(", firstUnresolved=").$(firstUnresolvedSequence)
                    .$(']').$();
            this.highestProcessedSequence = Math.max(this.highestProcessedSequence, firstUnresolvedSequence - 1);
            return;
        }
        // LAST-RESORT CONTAINMENT for the deferred-commit ack hole (#7144): while
        // FLAG_DEFER_COMMIT rows sit uncommitted in WAL writers, a cumulative OK
        // ack covering their frames would let the client trim slots the server
        // can still roll back. The upgrade processor's ack path advances over a
        // deferred frame only once the force-commit traversal reports that
        // nothing is uncommitted; if the watermark still tries to move while
        // deferred rows ARE uncommitted, that path has regressed.
        // Clamp and scream: the client stalls on acks and replays after the
        // close -- an availability hit, never data loss.
        if (uncommittedDeferredRows && highestProcessedSequence > this.highestProcessedSequence) {
            LOG.critical().$('[').$(fd)
                    .$("] cumulative-ack watermark tried to advance over uncommitted deferred rows; clamping [requested=")
                    .$(highestProcessedSequence)
                    .$(", current=").$(this.highestProcessedSequence)
                    .$(']').$();
            return;
        }
        // A rowless deferred frame carries symbol-dictionary state that later
        // frames reference, and a cumulative ack past it lets the client trim it
        // away from them. Withholding its own ack cannot express that, because
        // the watermark is assigned, not incremented.
        //
        // Stop just short of it rather than refusing outright. Everything BEFORE
        // a rowless frame precedes it on the wire, so nothing there can depend on
        // it, and reaching this line means the uncommitted-rows clamp above
        // already found nothing uncommitted -- so those frames' rows are durable
        // and covering them is exactly what the ack promises. Refusing the whole
        // advance would leave them in the client's replay queue to be re-sent and
        // duplicated, which is the very thing this change exists to stop.
        if (firstRowlessDeferredSequence != -1 && highestProcessedSequence >= firstRowlessDeferredSequence) {
            this.highestProcessedSequence =
                    Math.max(this.highestProcessedSequence, firstRowlessDeferredSequence - 1);
            return;
        }
        this.highestProcessedSequence = highestProcessedSequence;
        tudCache.clearCommittedMatViewRows();
    }

    public void setNegotiatedVersion(byte negotiatedVersion) {
        this.negotiatedVersion = negotiatedVersion;
    }

    public void setPendingHandshakeBytes(int bytes) {
        this.pendingHandshakeBytes = bytes;
    }

    public void setRecvBufferLen(int recvBufferLen) {
        this.recvBufferLen = recvBufferLen;
    }

    public void setSchemaEnabled(boolean isSchemaEnabled) {
        this.isSchemaEnabled = isSchemaEnabled;
        if (tudCache != null) {
            tudCache.setFailedSchemaFeedback(isSchemaEnabled ? messageSchemaFeedback : null);
        }
    }

    public void setWsHandshakeSent(boolean wsHandshakeSent) {
        this.wsHandshakeSent = wsHandshakeSent;
    }

    /**
     * Stages a server frame of {@code size} bytes, larger than the send buffer, and returns the
     * address to write it to. The upgrade processor copies it to the send buffer one buffer at a
     * time, and no other frame may go out until its last byte is there. The memory grows to the
     * largest frame and stays allocated until the connection ends.
     */
    public long stageFrame(int size) {
        assert size > 0;
        assert !hasStagedFrame() : "a staged frame is still in flight";
        if (size > stagedFrameCapacity) {
            freeStagedFrame();
            stagedFrameAddress = Unsafe.malloc(size, MemoryTag.NATIVE_HTTP_CONN);
            stagedFrameCapacity = size;
        }
        stagedFrameSize = size;
        return stagedFrameAddress;
    }

    /**
     * Returns true if the ACK batch threshold has been reached and the send
     * buffer is clear, meaning a cumulative ACK should be sent now.
     */
    public boolean shouldSendAck(int batchSize) {
        return sendState == SEND_STATE_READY
                && highestProcessedSequence - lastAckedSequence >= batchSize;
    }

    /**
     * Maps a parse failure to the wire status a client classifies on. Extracted so the
     * routing is unit-testable without driving a whole connection.
     */
    public static Status statusForParseError(QwpParseException.ErrorCode errorCode) {
        return switch (errorCode) {
            case SCHEMA_MISMATCH -> Status.SCHEMA_MISMATCH;
            case DELTA_DICT_GAP -> Status.DICTIONARY_GAP;
            default -> Status.PARSE_ERROR;
        };
    }

    /**
     * Writes per-table seqTxn entries from the given map to native memory.
     * Format: tableCount(2) + [nameLen(2) + nameUtf8(N) + seqTxn(8)] * count
     *
     * @return number of bytes written
     */
    public static int writeTableSeqTxnEntries(long addr, CharSequenceLongHashMap entries) {
        int offset = 0;
        ObjList<CharSequence> keys = entries.keys();
        int count = keys.size();
        Unsafe.putShort(addr + offset, (short) count);
        offset += 2;
        for (int i = 0; i < count; i++) {
            CharSequence tableName = keys.getQuick(i);
            int utf8Len = Utf8s.utf8Bytes(tableName);
            Unsafe.putShort(addr + offset, (short) utf8Len);
            offset += 2;
            Utf8s.strCpyUtf8(tableName, addr + offset, utf8Len);
            offset += utf8Len;
            Unsafe.putLong(addr + offset, entries.get(tableName));
            offset += 8;
        }
        return offset;
    }

    LowerCaseCharSequenceObjHashMap<String> getPendingAckSchemaFeedback() {
        return pendingAckSchemaFeedback;
    }

    LowerCaseCharSequenceObjHashMap<String> getPendingErrorSchemaFeedback() {
        return pendingErrorSchemaFeedback;
    }

    StringSink getSchemaControlTableName() {
        return schemaControlTableName;
    }

    SecurityContext getSecurityContext() {
        return securityContext;
    }

    private static Status cairoExceptionStatus(CairoException e) {
        if (e.isAuthorizationError()) {
            return Status.SECURITY_ERROR;
        }
        if (e.isSchemaMismatch()) {
            return Status.SCHEMA_MISMATCH;
        }
        if (e.isMalformedUtf8()) {
            return Status.PARSE_ERROR;
        }
        return e.isCritical() ? Status.INTERNAL_ERROR : Status.NOT_ACCEPTING_WRITES;
    }

    // clear() and putAll() walk every slot, and a map keeps the slots of the most tables
    // it ever held, up to qwp.max.tables.per.connection. Most frames and acks carry no
    // feedback, and these maps never remove entries: an empty one has nothing to move
    // or clear.
    private static void clearFeedback(LowerCaseCharSequenceObjHashMap<String> feedback) {
        if (feedback.size() > 0) {
            feedback.clear();
        }
    }

    private static void moveFeedback(
            LowerCaseCharSequenceObjHashMap<String> from,
            LowerCaseCharSequenceObjHashMap<String> to
    ) {
        if (from.size() > 0) {
            to.putAll(from);
            from.clear();
        }
    }

    private void failUncommittedSchemaFeedback() {
        moveFeedback(deferredSchemaFeedback, pendingErrorSchemaFeedback);
    }

    private void promoteUncommittedSchemaFeedback() {
        moveFeedback(deferredSchemaFeedback, pendingAckSchemaFeedback);
    }

    // Failure paths bypass reportedSchemaVersion: REVOKE, pure RENAME, and
    // mid-batch DROP fail without advancing the cached writer's metadataVersion.
    private void captureErrorSchemaFeedback(WalTableUpdateDetails tud) {
        captureErrorSchemaFeedback(tud, messageSchemaFeedback);
    }

    private void captureErrorSchemaFeedback(
            WalTableUpdateDetails tud,
            LowerCaseCharSequenceObjHashMap<String> target
    ) {
        if (!isSchemaEnabled) {
            return;
        }
        String tableName = tud.getTableToken().getTableName();
        target.put(tableName, tableName);
    }

    private void captureSchemaFeedback(WalTableUpdateDetails tud) {
        if (!isSchemaEnabled) {
            return;
        }
        String tableName = tud.getTableToken().getTableName();
        try {
            long version = tud.getWriter().getMetadataVersion();
            if (tud.getReportedSchemaVersion() == version) {
                // Feedback only spares the client a DESCRIBE, so a table needs it
                // once per schema version on this connection.
                return;
            }
            tud.setReportedSchemaVersion(version);
        } catch (CairoException e) {
            LOG.info().$("could not read QWP schema version; scheduling schema feedback [table=")
                    .$safe(tableName).$(", error=").$safe(e.getFlyweightMessage()).I$();
        }
        if (tableName != null) {
            messageSchemaFeedback.put(tableName, tableName);
        }
    }

    private void captureFailedTableSchemaFeedback(QwpTableBlockCursor tableBlock, CairoException failure) {
        if (!isSchemaEnabled || failure.isAuthorizationError()) {
            return;
        }
        schemaControlTableName.clear();
        if (!Utf8s.utf8ToUtf16(tableBlock.getTableNameUtf8(), schemaControlTableName)
                || !TableUtils.isValidTableName(schemaControlTableName, QwpSchemaControl.MAX_NAME_CHARS)) {
            return;
        }
        final TableToken token;
        try {
            token = engine.getTableTokenIfExists(schemaControlTableName);
        } catch (CairoException e) {
            // Preserve the original ingestion failure. The response-time
            // snapshot will either authorize and resolve this name or turn
            // the whole feedback set into INVALIDATE_ALL.
            String requestedName = schemaControlTableName.toString();
            messageSchemaFeedback.put(requestedName, requestedName);
            return;
        }
        final String feedbackName;
        if (token == null) {
            feedbackName = schemaControlTableName.toString();
        } else {
            try {
                securityContext.authorizeInsert(token);
            } catch (CairoException e) {
                return;
            }
            feedbackName = token.getTableName();
        }
        messageSchemaFeedback.put(feedbackName, feedbackName);
    }

    private static long readFrontier(DurableAckRegistry registry, boolean isReplicatedTier, CharSequence tableDirName) {
        return isReplicatedTier
                ? registry.getReplicatedDurableSeqTxn(tableDirName)
                : registry.getLocalDurableSeqTxn(tableDirName);
    }

    /**
     * The wire seqTxn of one incarnation that a registry frontier covers: its pending value when the
     * frontier reaches it or the directory is gone, the frontier shifted into wire space while it is
     * behind, -1 while nothing is covered. The comparison runs in the directory's own seqTxn space, so
     * a sentinel frontier such as {@code Long.MAX_VALUE} never overflows the shift.
     */
    private static long toCoveredSeqTxn(long frontier, long seqTxnOffset, long pendingWireSeqTxn) {
        if (frontier == DurableAckRegistry.TABLE_GONE || frontier >= pendingWireSeqTxn - seqTxnOffset) {
            return pendingWireSeqTxn;
        }
        return frontier < 0 ? -1 : frontier + seqTxnOffset;
    }

    private TableIncarnation acquireIncarnation() {
        final int n = incarnationPool.size();
        return n > 0 ? incarnationPool.popLast() : new TableIncarnation();
    }

    private void addCommitBatchEntry(WalTableUpdateDetails tud, WalWriter writer, long seq, long rows) {
        final CommitBatchEntry entry;
        if (commitBatchEntryCount < commitBatchEntries.size()) {
            entry = commitBatchEntries.getQuick(commitBatchEntryCount);
        } else {
            entry = new CommitBatchEntry();
            commitBatchEntries.add(entry);
        }
        entry.of(tud, writer, seq, rows);
        tud.setQwpCommitBatchSlot(commitBatchEntryCount++);
    }

    // commitBatch() for a batch that holds tables: commits them one at a time under the
    // role-switch read lock, held across every table's sequencing, and reads the node's role
    // once under it. A role switch therefore lands before the batch or after it, never
    // between two tables: the batch's frames can carry rows of several tables, so a demote
    // there would leave committed rows in frames above the ack, which the client replays.
    // Under SYNC and ADAPTIVE it first prepares every table outside the lock, so that no
    // writer-private file sync runs under it.
    private boolean commitBatchEntries(int n) {
        // The configured mode, the one WalWriter commits by; not the resolved mode, which maps ADAPTIVE to
        // NOSYNC on a replica. NOSYNC and ASYNC have no pre-sequencing sync worth moving out of the lock.
        // The WAL writers decide their commit grade, and every one answers the same.
        final boolean isPreparePhaseEnabled = commitBatchEntries.getQuick(0).writer.isCommitSyncing();
        if (isPreparePhaseEnabled) {
            preparePhaseCount++;
            for (int i = 0; i < n; i++) {
                final CommitBatchEntry entry = commitBatchEntries.getQuick(i);
                if (!isCommitBatchEntryIntact(entry, i)) {
                    // The commit loop reports it, after it commits the tables before this one.
                    break;
                }
                try {
                    entry.writer.prepareCommit();
                } catch (Throwable th) {
                    // Nothing is sequenced yet: refuse the whole batch, so the client's replay stores every row
                    // once. The distressed cache frees every writer at the clear() the caller owes, which
                    // discards the prepared ones.
                    tudCache.setDistressed();
                    captureErrorSchemaFeedback(entry.tud, pendingErrorSchemaFeedback);
                    LOG.error().$('[').$(fd).$("] commit batch prepare error [table=").$(entry.tud.getTableToken())
                            .$(", firstSeq=").$(firstCommitBatchSequence)
                            .$("]: ").$(th).$();
                    rejectPrepareError(entry.tud.getTableToken(), th);
                    return onCommitBatchFailed(commitBatchEntries.getQuick(0));
                }
            }
            final Runnable hook = afterPreparePhaseHook;
            if (hook != null) {
                hook.run();
            }
        }
        boolean isCommitted = false;
        final Lock roleSwitchLock = engine.getRoleSwitchReadLock();
        roleSwitchLock.lock();
        try {
            isCommitted = commitBatchEntriesUnderFence(n);
        } finally {
            roleSwitchLock.unlock();
        }
        if (isPreparePhaseEnabled) {
            // The group flushes that fell due while the tables sequenced. Every entry: a table that sequenced
            // and then failed later in its commit may hold one too. The rows are sequenced, so a failed flush
            // does not fail the batch; a fatal one has poisoned the engine, and the frontier stays behind them.
            for (int i = 0; i < n; i++) {
                final WalWriter writer = commitBatchEntries.getQuick(i).writer;
                try {
                    writer.flushDueGroupCommit();
                } catch (Throwable th) {
                    LOG.critical().$('[').$(fd).$("] group flush failed after a commit batch [table=").$(writer.getTableToken())
                            .$(", walId=").$(writer.getWalId())
                            .$(", error=").$(th).I$();
                }
            }
        }
        return isCommitted;
    }

    // The part of commitBatchEntries() under the role-switch read lock: the role check, then each table's
    // sequencing, in the order the tables joined.
    private boolean commitBatchEntriesUnderFence(int n) {
        try {
            throwIfReadOnlyUnderFence();
        } catch (Throwable th) {
            LOG.error().$('[').$(fd).$("] commit batch refused [firstSeq=").$(firstCommitBatchSequence)
                    .$(", lastSeq=").$(lastCommitBatchSequence)
                    .$("]: ").$(th).$();
            rejectCommitError(th);
            return onCommitBatchFailed(commitBatchEntries.getQuick(0));
        }
        for (int i = 0; i < n; i++) {
            final CommitBatchEntry entry = commitBatchEntries.getQuick(i);
            if (!isCommitBatchEntryIntact(entry, i)) {
                LOG.error().$('[').$(fd).$("] commit batch rows are not intact [table=").$(entry.tud.getTableToken())
                        .$(", cacheDistressed=").$(tudCache.isDistressed())
                        .$(", firstSeq=").$(entry.firstSequence)
                        .$(", lastSeq=").$(lastCommitBatchSequence).I$();
                reject(Status.INTERNAL_ERROR, "commit batch rows are not intact, cannot acknowledge", fd);
                return onCommitBatchFailed(entry);
            }
            pendingCommitSequence = entry.firstSequence;
            try {
                throwIfReplicatedAckRefused(entry.tud.getTableToken());
                tudCache.commitBatch(entry.tud, committedTxnConsumer);
            } catch (Throwable th) {
                tudCache.setDistressed();
                captureErrorSchemaFeedback(entry.tud, pendingErrorSchemaFeedback);
                LOG.error().$('[').$(fd).$("] commit batch error [table=").$(entry.tud.getTableToken())
                        .$(", firstSeq=").$(entry.firstSequence)
                        .$("]: ").$(th).$();
                if (!hasCommittedMatViewAtOrAfter(i, entry.firstSequence)) {
                    // Every mat view committed earlier in this batch belongs to frames strictly below
                    // entry.firstSequence, which onCommitBatchFailed() covers with the cumulative ack
                    // before sending this error. Only a view that also received rows in frame
                    // entry.firstSequence or later would be replayed and duplicated on retry.
                    tudCache.clearCommittedMatViewRows();
                }
                rejectCommitError(th);
                return onCommitBatchFailed(entry);
            } finally {
                pendingCommitSequence = -1;
            }
        }
        return true;
    }

    // The batch entry of the named table, or null when the table is not in the batch.
    // Looks the table up in the cache without side effects (see getCachedTableUpdateDetails);
    // the block's schema lookup has just found it.
    private CommitBatchEntry findCommitBatchEntry(DirectUtf8Sequence tableName) {
        if (commitBatchEntryCount == 0) {
            return null;
        }
        final WalTableUpdateDetails tud = tudCache.getCachedTableUpdateDetails(tableName);
        if (tud == null) {
            return null;
        }
        final int slot = tud.getQwpCommitBatchSlot();
        if (slot < 0 || slot >= commitBatchEntryCount) {
            return null;
        }
        final CommitBatchEntry entry = commitBatchEntries.getQuick(slot);
        return entry.tud == tud ? entry : null;
    }

    // Whether a block of a table already in the batch can join it: appending it can
    // touch nothing but the table's batch rows. The structure-version check cuts the
    // batch at another connection's ALTER, RENAME or DROP, and the row cap keeps the
    // appender from committing the batch rows on its own. Checks identity only: it
    // acquires, refreshes and evicts nothing.
    private boolean isCommitBatchEntryJoinable(CommitBatchEntry entry, int blockRows) {
        // Between joins nothing touches a batch table's writer, and a frame that
        // distresses the cache ends the batch before the next frame joins.
        assert !tudCache.isDistressed() && entry.writer.getUncommittedRowCount() == entry.rows;
        final SeqTxnTracker tracker = entry.tud.getSeqTxnTracker(engine);
        return tracker.getStructureVersion() == entry.writer.getMetadataVersion()
                && !tracker.isDropped()
                && entry.rows + blockRows < entry.tud.getMetaMaxUncommittedRows();
    }

    // Whether the batch may commit the table: the table cache is not distressed, and the
    // writer holds exactly the entry's rows, so nothing else committed or discarded them
    // and every rewind restored the rows the entry had before its frame. The ack covers
    // what this check admits. A table's entry and writer stay the same while it is in the
    // batch: nothing evicts a batch table's entry, and a writer changes only when its
    // entry is freed. The assert checks the entry by its slot, which closing it clears,
    // because every entry that leaves the cache is closed: a hash lookup here would run
    // for every table of every batch.
    private boolean isCommitBatchEntryIntact(CommitBatchEntry entry, int slot) {
        assert entry.tud.getWriter() == entry.writer && entry.tud.getQwpCommitBatchSlot() == slot;
        return !tudCache.isDistressed() && entry.writer.getUncommittedRowCount() == entry.rows;
    }

    // Rewinds the frame at seq. A frame that did not fail restarts at its first block, so
    // the normal path can take it. Runs inside joinCommitBatch's try: a parse failure of
    // the restart fails the frame there, and the second rewind finds nothing to undo.
    // Always returns false.
    private boolean leaveCommitBatch(long seq) throws QwpParseException {
        rewindFrame(seq);
        if (isOk()) {
            preparedMessageCursor.resetTableIteration();
            assert preparedMessageCursor.hasNextTable() : "a frame that cannot join has no table block";
            preparedTableBlock = preparedMessageCursor.nextTable();
        }
        return false;
    }

    private boolean onCommitBatchFailed(CommitBatchEntry failed) {
        failedCommitBatchSequence = failed.firstSequence;
        // The frames before the failed table's first frame carry rows of the tables
        // that committed, and nothing else: the tables joined in the order of their
        // first frames.
        if (failed.firstSequence > firstCommitBatchSequence) {
            setHighestProcessedSequence(failed.firstSequence - 1);
        }
        return false;
    }

    // Removes the rows of the frame at seq from the batch. Each writer the frame appended
    // to rolls back to the savepoint marked before the frame's first block of its table,
    // and the tables the frame added to the batch, always the last entries, leave it.
    // If a rollback throws, the table cache is marked distressed, so the batch cannot
    // commit, and a frame that had not failed fails, so the normal path never runs on
    // the distressed writer. The entries stay until clear() resets the batch.
    private void rewindFrame(long seq) {
        try {
            for (int i = commitBatchEntryCount - 1; i > -1; i--) {
                final CommitBatchEntry entry = commitBatchEntries.getQuick(i);
                if (entry.frameSequence == seq) {
                    entry.writer.rollbackToSavepoint();
                    entry.rows = entry.frameStartRows;
                    assert entry.writer.getUncommittedRowCount() == entry.rows : "a rewound writer kept rows of the frame";
                    if (entry.firstSequence == seq) {
                        assert i == commitBatchEntryCount - 1 : "a table the frame brought into the batch is not last";
                        entry.clear();
                        commitBatchEntryCount--;
                    }
                }
            }
        } catch (Throwable th) {
            LOG.critical().$('[').$(fd).$("] could not rewind frame rows in the commit batch [seq=").$(seq)
                    .$(", firstSeq=").$(firstCommitBatchSequence)
                    .$(", error=").$(th).I$();
            tudCache.setDistressed();
            if (isOk()) {
                rejectMsg.clear();
                rejectMsg.put("could not rewind the frame's rows: ")
                        .put(th instanceof CairoException e ? e.getFlyweightMessage() : th.getMessage());
                reject(Status.INTERNAL_ERROR, rejectMsg, fd);
            }
        }
    }

    // Throws what the table's commit would refuse it with, as the table joins the batch.
    // A refusal that holds then holds again at every replay: a refused table that joined
    // would let the batch commit the tables before it and the replay duplicate their rows,
    // retry after retry. Reads the cache's last lookup and the table's tracker instead of
    // the sequencer; TableSequencerImpl's nextTxn() refuses the same states, with the same
    // exceptions. A refusal that lands while the table waits in the batch fails its commit.
    private void throwIfJoinRefused(WalTableUpdateDetails tud) {
        final TableToken tableToken = tud.getTableToken();
        if (tud.isRenamedAtLookup()) {
            throw TableReferenceOutOfDateException.of(tableToken);
        }
        final SeqTxnTracker tracker = tud.getSeqTxnTracker(engine);
        if (tracker.isDropped()) {
            throw CairoException.tableDropped(tableToken);
        }
        if (engine.getConfiguration().isWalApplySuspendedWriteDenied() && engine.isWalApplySuspended(tableToken, tracker)) {
            throw CairoException.tableSuspended(tableToken);
        }
        tud.authorizeCommit();
        throwIfReplicatedAckRefused(tableToken);
    }

    // The role-switch fence of a batch commit. The caller holds the role-switch read lock, so
    // a role switch cannot publish REPLICA, under the write lock, until the caller lets go.
    private void throwIfReadOnlyUnderFence() {
        if (engine.isReadOnlyMode()) {
            throw CairoException.readOnlyAccess();
        }
    }

    private boolean hasCommittedMatViewAtOrAfter(int committedCount, long failedFirstSequence) {
        for (int j = 0; j < committedCount; j++) {
            final CommitBatchEntry committed = commitBatchEntries.getQuick(j);
            if (committed.tud.getTableToken().isMatView() && committed.frameSequence >= failedFirstSequence) {
                return true;
            }
        }
        return false;
    }

    private boolean isLiveWriteAllowed() {
        // Re-check the LIVE write-refusal state on every message. A QWP ingress connection
        // caches its SecurityContext (and a per-table WAL writer) at handshake time, so a
        // connection opened while this node was PRIMARY would otherwise keep writing after an
        // in-place PRIMARY-to-REPLICA switch flips the node read-only -- the cached state
        // bypasses per-write authorization entirely. Consulting engine.isReadOnlyMode() here
        // closes that boundary race: the instant the node starts demoting (the dynamic
        // read-only-replica flag flips FIRST in the switch cascade), the message is
        // refused. HOW it is refused depends on WHY the node is read-only -- see
        // isStaticReadOnlyInstance() for the contract.
        if (engine.isReadOnlyMode()) {
            if (isStaticReadOnlyInstance()) {
                // Statically read-only (readonly=true in the server config): a permanent
                // property of this process, not a role transition. The role-change close
                // is WRONG here because its 421 backstop does not exist -- the upgrade
                // gate rejects only ROLE_REPLICA / ROLE_PRIMARY_CATCHUP, and a statically
                // read-only node keeps reporting its upgrade-eligible role (STANDALONE on
                // OSS) forever. A store-and-forward client treats the resulting
                // NORMAL_CLOSURE close as orderly (no NACK, no poison strike, no typed
                // terminal) and would reconnect-replay in a silent infinite loop, its
                // producer never learning of the misconfiguration. Answer with the typed
                // SECURITY_ERROR NACK instead: the client latches it as terminal and
                // surfaces it loudly.
                reject(Status.SECURITY_ERROR, CairoException.READ_ONLY_ACCESS_MESSAGE, fd);
                return false;
            }
            // INVARIANT B: role-derived read-only means an in-place PRIMARY-to-REPLICA
            // demote is underway -- a TRANSIENT failover (the node can be promoted
            // back / a sibling primary may exist), NOT a permanent auth failure. Do
            // not reject the message as an authorization error (which maps to
            // SECURITY_ERROR and a store-and-forward client treats as a terminal
            // HALT). Flag the connection for a reconnect-eligible close instead: the
            // client reconnects, hits the 421 role reject on the now-replica
            // endpoint, and retries from SF until a primary is reachable.
            roleChangeClosePending = true;
            reject(Status.NOT_ACCEPTING_WRITES, CairoException.READ_ONLY_ACCESS_MESSAGE, fd);
            return false;
        }
        return true;
    }

    private void clearPreparedMessage() {
        preparedMessageCursor = null;
        preparedTableBlock = null;
    }

    private void rejectMessageError(Throwable th) {
        if (th instanceof QwpParseException e) {
            if (e.getErrorCode() != QwpParseException.ErrorCode.DELTA_DICT_GAP) {
                streamingDecoder.releaseCachedResources();
            }
            LOG.error().$('[').$(fd).$("] QWP v1 parse error: ").$safe(e.getFlyweightMessage()).$();
            reject(statusForParseError(e.getErrorCode()), e.getFlyweightMessage(), fd);
        } else if (th instanceof CommitFailedException e) {
            LOG.error().$('[').$(fd).$("] commit failed: ").$safe(e.getMessage()).$();
            tudCache.setDistressed();
            rejectCommitError(e.getReason());
        } else if (th instanceof CairoException e) {
            LOG.error().$('[').$(fd).$("] cairo error: ").$safe(e.getFlyweightMessage()).$();
            rejectCairoError(e);
        } else {
            LOG.critical().$('[').$(fd).$("] unexpected error: ").$(th).$();
            tudCache.setDistressed();
            rejectMsg.clear();
            rejectMsg.put("unexpected error: ").put(Misc.getMessageOrClassName(th));
            reject(Status.INTERNAL_ERROR, rejectMsg, fd);
        }
    }

    private void clearDeferredClose() {
        deferredCloseCode = -1;
        deferredCloseReason.clear();
    }

    private void clearDeferredError() {
        deferredErrorMessage.clear();
        deferredErrorSequence = -1;
        deferredErrorStatus = 0;
    }

    private void ensureCapacity(int required) {
        if (required > bufferSize) {
            int cappedDoubling = (int) Math.min(bufferSize * 2L, Integer.MAX_VALUE);
            int newSize = Math.max(required, cappedDoubling);
            bufferAddress = Unsafe.realloc(bufferAddress, bufferSize, newSize, MemoryTag.NATIVE_HTTP_CONN);
            bufferSize = newSize;
        }
    }

    private void freeStagedFrame() {
        if (stagedFrameAddress != 0) {
            Unsafe.free(stagedFrameAddress, stagedFrameCapacity, MemoryTag.NATIVE_HTTP_CONN);
            stagedFrameAddress = 0;
        }
        stagedFrameCapacity = 0;
        stagedFrameCopied = 0;
        stagedFrameSize = 0;
    }

    /**
     * Records a committed seqTxn for the OK ack and, when durable ack is enabled, for the durable ack.
     * <p>
     * Both frames name a table only by its name, and the client keeps one durable watermark per name for the
     * connection's lifetime. A seqTxn belongs to one table directory, and a new directory under the same name
     * (drop and auto-create, rename and create, REBASE WAL) restarts at a low seqTxn. Sent raw, it would sit at
     * or below the client's watermark for the name: the client would trim the new table's frame on its OK,
     * before it is durable, and a report of the new frontier would cover the old table's pending entries.
     * <p>
     * Durable-ack connections therefore see wire seqTxns: the table's own seqTxn plus an offset, chosen when
     * the connection first commits to a new directory under the name, that puts the new values above every
     * value reported for the name before. The first directory gets offset 0. An older directory still owed a
     * durable ack moves to {@link #retiredIncarnations}, and {@link #resolveCoveredSeqTxn} reports it before
     * the new one. The offsets live as long as the connection, like the client's watermarks.
     */
    private void recordCommittedTable(String tableName, String tableDirName, long seqTxn) {
        if (seqTxn < 0) {
            return;
        }
        if (!durableAckEnabled) {
            pendingAckSeqTxns.put(tableName, seqTxn);
            return;
        }
        long committedSeq = pendingCommitSequence >= 0 ? pendingCommitSequence : Math.max(0L, messageSequence - 1L);
        if (deferredTableFirstSequences.size() > 0) {
            final int deferredIdx = deferredTableFirstSequences.keyIndex(tableName);
            if (deferredIdx < 0) {
                committedSeq = deferredTableFirstSequences.valueAt(deferredIdx);
                deferredTableFirstSequences.removeAt(deferredIdx);
            }
        }
        final long wireSeqTxn = toWireSeqTxn(tableName, tableDirName, seqTxn, committedSeq);
        pendingAckSeqTxns.put(tableName, wireSeqTxn);
        pendingDurableSeqTxns.put(tableName, wireSeqTxn);
        isDurableProgressSnapshotFullyUploaded = false;
    }

    /**
     * Whether this node is read-only STATICALLY -- {@code readonly=true}
     * ({@code READ_ONLY_INSTANCE}) in the server configuration -- as opposed to
     * DYNAMICALLY through the role an enterprise engine reports. The distinction
     * decides the refusal shape for writes on a read-only node:
     * <ul>
     * <li>Role-derived read-only ({@code engine.isReadOnlyMode()} true while this
     * flag is false; only reachable where an enterprise engine widens
     * {@code isReadOnlyMode()} with the replica leg) is TRANSIENT. Refusals take
     * the reconnect-eligible role-change close, and the reconnecting client is
     * handed over to the 421 role reject of the now-replica endpoint.</li>
     * <li>Static read-only is PERMANENT. The node's role never changes on account
     * of it, so the 421 backstop never materialises, and a role-change close
     * would send a store-and-forward client into a silent infinite
     * reconnect-replay loop. Refusals must stay the typed, terminal
     * {@link Status#SECURITY_ERROR} NACK.</li>
     * </ul>
     * When BOTH legs hold (an enterprise replica that is also statically
     * read-only) the static answer wins: the node refuses writes regardless of
     * any future promote, so the terminal NACK is the truthful signal. (The
     * combination is unreachable mid-connection anyway -- a statically read-only
     * node refuses the very first message, before any role flip can land.)
     * <p>
     * The flag is immutable for the process lifetime (a {@code final} field of
     * the server configuration; the dynamic replica leg is a SEPARATE
     * configuration method), so consulting it after a live
     * {@code engine.isReadOnlyMode()} read opens no TOCTOU window: the shape
     * decision cannot flip between the two reads.
     */
    private boolean isStaticReadOnlyInstance() {
        return engine.getConfiguration().isReadOnlyInstance();
    }

    /**
     * Rejects a message or commit that failed with a {@link CairoException}, with
     * Invariant B containment for the in-place demote race.
     * <p>
     * The {@code engine.isReadOnlyMode()} gate in {@link #isLiveWriteAllowed()}
     * re-checks the live role per message, but the flag can flip BETWEEN that
     * check and the WAL writer acquisition or the commit. The deeper engine gates
     * then refuse with {@code CairoException.readOnlyAccess()}, which
     * {@link #cairoExceptionStatus} would map to {@link Status#SECURITY_ERROR}
     * -- a status a store-and-forward client latches as a terminal HALT and
     * surfaces to its producer.
     * <p>
     * Classification keys on {@link CairoException#isReadOnlyAccessRefusal()}
     * -- the marker every read-only gate stamps at the THROW site -- never on
     * live engine state at catch time. A live {@code engine.isReadOnlyMode()}
     * re-read here races with a demote REVERT: when the demote fails between
     * the throw and the catch (real path:
     * {@code EntCairoEngine.drainWriterPool(restorePrimaryOnTimeout=true)}
     * restores PRIMARY on drain-budget expiry, and nothing fences the
     * throw-to-catch propagation -- the commit path releases the role-switch
     * READ lock as the exception unwinds), the re-read would see writable and
     * leak the transient refusal as a terminal SECURITY_ERROR for a
     * milliseconds-long condition on a node that ended up writable PRIMARY.
     * The marker records the refusal's CAUSE, which no later state flip can
     * rewrite.
     * <p>
     * Shape decision for a marked refusal: role-derived read-only takes the
     * reconnect-eligible close (the client reconnects, hits the 421 role reject
     * on the now-replica endpoint, and retries from SF until a primary is
     * reachable); a STATICALLY read-only node
     * ({@link #isStaticReadOnlyInstance()}, an immutable config flag -- no
     * TOCTOU) keeps the terminal SECURITY_ERROR, because the role-change close
     * has no 421 backstop there and would loop the client forever. A genuine
     * ACL denial (unmarked authorization error) maps to SECURITY_ERROR
     * regardless of the node's role at catch time: ACL state is
     * role-independent, so the terminal NACK is truthful even when the denial
     * lands mid-demote.
     */
    private void rejectCairoError(CairoException e) {
        rejectCairoError(e, e.getFlyweightMessage());
    }

    // rejectCairoError(CairoException) with errorText for the exception's own message.
    private void rejectCairoError(CairoException e, CharSequence errorText) {
        if (e.isReadOnlyAccessRefusal() && !isStaticReadOnlyInstance()) {
            roleChangeClosePending = true;
            reject(Status.NOT_ACCEPTING_WRITES, errorText, fd);
            return;
        }
        if (e.isManagedZoneRefusal() && tudCache.hasCommittedMatViewRows()) {
            // Materialized view rows have already committed in this unacked frame or deferred
            // group. Answering with a retriable WRITE_ERROR would make the client replay from
            // ackedFsn+1 and store those frozen-zone view rows again on every retry; answer
            // with a terminal SCHEMA_MISMATCH instead so the sender halts on the first strike.
            reject(Status.SCHEMA_MISMATCH, errorText, fd);
            return;
        }
        reject(cairoExceptionStatus(e), errorText, fd);
    }

    // Rejects a batch whose prepare failed on the table: the text names the table and the failure.
    private void rejectPrepareError(TableToken tableToken, Throwable th) {
        // Unlike rejectCairoError(), this reads the live role. A demote that published REPLICA during the prepare
        // phase can make a sync failure non-fatal there (a replica resolves ADAPTIVE to NOSYNC), and the batch
        // was going to be refused under the fence anyway: the role-change refusal is the right answer. A demote
        // that reverts between the failure and this read only turns the error NACK into a reconnect-eligible
        // close, never into a terminal error, so reading the live role is safe here.
        if (engine.isReadOnlyMode()) {
            rejectCairoError(CairoException.readOnlyAccess());
            return;
        }
        rejectMsg.clear();
        rejectMsg.put("commit batch prepare failed [table=").put(tableToken.getTableName()).put("]: ");
        if (th instanceof CairoException e) {
            rejectMsg.put(e.getFlyweightMessage());
            rejectCairoError(e, rejectMsg);
            return;
        }
        rejectMsg.put(th.getMessage());
        reject(Status.INTERNAL_ERROR, rejectMsg, fd);
    }

    private void rejectCommitError(Throwable th) {
        if (th instanceof CairoException e) {
            rejectCairoError(e);
            return;
        }

        rejectMsg.clear();
        rejectMsg.put("commit error: ");
        if (th != null && th.getMessage() != null) {
            rejectMsg.put(th.getMessage(), 0, Math.min(th.getMessage().length(), maxResponseErrorMessageLength));
        }
        reject(Status.INTERNAL_ERROR, rejectMsg, fd);
    }

    private void releaseIncarnations() {
        ObjList<CharSequence> tableNames = tableIncarnations.keys();
        for (int i = 0, n = tableNames.size(); i < n; i++) {
            incarnationPool.add(tableIncarnations.get(tableNames.getQuick(i)).clear());
        }
        tableIncarnations.clear();
        for (int i = 0, n = retiredIncarnations.size(); i < n; i++) {
            incarnationPool.add(retiredIncarnations.getQuick(i).clear());
        }
        retiredIncarnations.clear();
    }

    // Drops the retired incarnations of tableName that a sent durable ack of reportedSeqTxn covered.
    private void releaseReportedIncarnations(CharSequence tableName, long reportedSeqTxn) {
        for (int i = retiredIncarnations.size() - 1; i > -1; i--) {
            final TableIncarnation retired = retiredIncarnations.getQuick(i);
            if (Chars.equals(retired.tableName, tableName)) {
                if (retired.highestWireSeqTxn <= reportedSeqTxn) {
                    retiredIncarnations.remove(i);
                    incarnationPool.add(retired.clear());
                } else {
                    retired.pruneCommittedUpTo(reportedSeqTxn);
                }
            }
        }
    }

    /**
     * Returns the highest wire seqTxn of {@code tableName} that the tier's frontier lets this
     * connection report, never more than {@code pendingSeqTxn}. The name's retired incarnations come
     * first, oldest first: a report covers every lower value the client holds for the name, so nothing
     * of a newer incarnation may be reported while an older one is still uncovered. The result reaches
     * {@code pendingSeqTxn} exactly when all of the name's work is covered.
     */
    private long resolveCoveredSeqTxn(
            DurableAckRegistry registry,
            boolean isReplicatedTier,
            CharSequence tableName,
            TableIncarnation current,
            long pendingSeqTxn,
            boolean recordUnreplicable
    ) {
        long coveredSeqTxn = -1;
        boolean blockedByRetired = false;
        isLastResolvedAllReplicableUploaded = true;
        for (int i = 0, n = retiredIncarnations.size(); i < n; i++) {
            final TableIncarnation retired = retiredIncarnations.getQuick(i);
            if (Chars.equals(retired.tableName, tableName)) {
                final long frontier = readFrontier(registry, isReplicatedTier, retired.dirName);
                final long retiredCoveredSeqTxn = toCoveredSeqTxn(
                        frontier,
                        retired.seqTxnOffset,
                        retired.highestWireSeqTxn
                );
                if (!blockedByRetired) {
                    coveredSeqTxn = Math.max(coveredSeqTxn, retiredCoveredSeqTxn);
                }
                if (retiredCoveredSeqTxn < retired.highestWireSeqTxn) {
                    if (!isReplicatedTier) {
                        isLastResolvedAllReplicableUploaded = false;
                        return coveredSeqTxn;
                    }
                    final long pendingRaw = retired.highestWireSeqTxn - retired.seqTxnOffset;
                    final long ceiling = registry.getReplicatedDurableCeiling(retired.dirName);
                    if (pendingRaw <= ceiling || (ceiling >= 0 && frontier < ceiling)) {
                        isLastResolvedAllReplicableUploaded = false;
                        return coveredSeqTxn;
                    }
                    if (recordUnreplicable) {
                        recordUnreplicableWork(
                                tableName,
                                retired.firstUnreplicableSequence(ceiling),
                                registry.getUnreplicableReason(retired.dirName)
                        );
                    }
                    blockedByRetired = true;
                }
            }
        }
        final long frontier = readFrontier(registry, isReplicatedTier, current.dirName);
        final long currentCoveredSeqTxn = toCoveredSeqTxn(frontier, current.seqTxnOffset, pendingSeqTxn);
        if (!blockedByRetired) {
            coveredSeqTxn = Math.max(coveredSeqTxn, currentCoveredSeqTxn);
        }
        if (currentCoveredSeqTxn < pendingSeqTxn) {
            if (!isReplicatedTier) {
                isLastResolvedAllReplicableUploaded = false;
            } else {
                final long pendingRaw = pendingSeqTxn - current.seqTxnOffset;
                final long ceiling = registry.getReplicatedDurableCeiling(current.dirName);
                if (pendingRaw <= ceiling || (ceiling >= 0 && frontier < ceiling)) {
                    isLastResolvedAllReplicableUploaded = false;
                } else if (recordUnreplicable) {
                    recordUnreplicableWork(
                            tableName,
                            current.firstUnreplicableSequence(ceiling),
                            registry.getUnreplicableReason(current.dirName)
                    );
                }
            }
        }
        return coveredSeqTxn;
    }

    // A connection granted the replicated tier waits for each commit to replicate. A table that
    // cannot reach that tier never does, so the rows are refused before they are appended, as a
    // write to a non-WAL table is: the replay of the same frame meets the same refusal, which
    // SCHEMA_MISMATCH tells the client to halt on.
    private void throwIfReplicatedAckRefused(TableToken tableToken) {
        if (DurabilityTier.hasReplicated(durableAckTiers)) {
            final DurableAckRegistry registry = engine.getDurableAckRegistry();
            if (registry.isReplicatedNowhere(tableToken.getDirName())) {
                final String reason = registry.getUnreplicableReason(tableToken.getDirName());
                throw CairoException.schemaMismatch()
                        .put("cannot acknowledge a write as replicated to a table that ")
                        .put(reason != null && !reason.isEmpty() ? reason : "replicates nowhere")
                        .put(" [table=")
                        .put(tableToken.getTableName())
                        .put(']');
            }
        }
    }

    // Maps a committed seqTxn of tableDirName to its wire seqTxn under tableName; see recordCommittedTable.
    private long toWireSeqTxn(String tableName, String tableDirName, long seqTxn, long committedSequence) {
        final int index = tableIncarnations.keyIndex(tableName);
        TableIncarnation incarnation;
        if (index > -1) {
            incarnation = acquireIncarnation().of(null, tableDirName, 0);
            tableIncarnations.putAt(index, tableName, incarnation);
        } else {
            incarnation = tableIncarnations.valueAtQuick(index);
            if (!Chars.equals(incarnation.dirName, tableDirName)) {
                // The name moved to another directory. If the old one is still owed a durable ack, keep
                // tracking it until a sent ack covers it.
                final long newOffset = Math.max(0, incarnation.highestWireSeqTxn + 1 - seqTxn);
                final int pendingIndex = pendingDurableSeqTxns.keyIndex(tableName);
                if (pendingIndex < 0) {
                    incarnation.tableName = tableName;
                    incarnation.highestWireSeqTxn = pendingDurableSeqTxns.valueAt(pendingIndex);
                    retiredIncarnations.add(incarnation);
                    incarnation = acquireIncarnation().of(null, tableDirName, newOffset);
                    tableIncarnations.putAt(index, tableName, incarnation);
                } else {
                    // Place the new directory's values above every value reported for the name so far.
                    incarnation.of(null, tableDirName, newOffset);
                }
            }
        }
        final long wireSeqTxn = seqTxn + incarnation.seqTxnOffset;
        incarnation.highestWireSeqTxn = Math.max(incarnation.highestWireSeqTxn, wireSeqTxn);
        if (DurabilityTier.hasReplicated(durableAckTiers)) {
            incarnation.recordCommit(wireSeqTxn, committedSequence);
        }
        return wireSeqTxn;
    }

    private void recordUnreplicableWork(CharSequence tableName, long committedSequence, CharSequence reason) {
        if (!isUnreplicableErrorSent) {
            final long seq = committedSequence >= 0 ? committedSequence : Math.max(0L, highestProcessedSequence);
            if (unreplicableSequence < 0 || seq < unreplicableSequence) {
                unreplicableTableName.clear();
                unreplicableTableName.put(tableName);
                unreplicableReason.clear();
                unreplicableReason.put(reason != null && reason.length() > 0 ? reason : "replicates nowhere");
                unreplicableSequence = seq;
            }
        }
    }

    @TestOnly
    public int getCommittedSeqTxnLongCount(CharSequence tableName) {
        final TableIncarnation incarnation = tableIncarnations.get(tableName);
        return incarnation != null ? incarnation.committedSeqTxns.size() : 0;
    }

    public enum Status {
        OK,
        PARSE_ERROR,
        SCHEMA_MISMATCH,
        SECURITY_ERROR,
        INTERNAL_ERROR,
        NOT_ACCEPTING_WRITES,
        DICTIONARY_GAP
    }

    /**
     * One table of the commit batch: the rows its writer holds for the batch, the batch's
     * first frame with rows of it, and the frame that last marked a savepoint on its
     * writer, with the rows the entry had then.
     */
    private static final class CommitBatchEntry {
        long firstSequence;
        long frameSequence;
        long frameStartRows;
        long rows;
        WalTableUpdateDetails tud;
        WalWriter writer;

        void clear() {
            tud = null;
            writer = null;
        }

        // A table that joins the batch with the frame at firstSequence, which marked the
        // savepoint of no rows before its first block.
        void of(WalTableUpdateDetails tud, WalWriter writer, long firstSequence, long rows) {
            this.firstSequence = firstSequence;
            this.frameSequence = firstSequence;
            this.frameStartRows = 0;
            this.rows = rows;
            this.tud = tud;
            this.writer = writer;
        }
    }

    /**
     * One table directory written under a table name on this connection, and where its seqTxns sit on
     * the wire. {@code highestWireSeqTxn} is the highest wire value recorded for it -- for a retired
     * incarnation, the pending value it is still owed an ack for.
     */
    private static final class TableIncarnation {
        // Cap per-incarnation un-acked (wireSeqTxn, committedFrameSeq) history at 1,024 pairs (16 KiB)
        // so stalled uploads cannot grow connection heap without bound. When full after compaction,
        // adjacent pairs coalesce to (maxWireSeqTxn, maxFrameSeq), preserving monotonic wireSeqTxn
        // ordering (and the highest committed wireSeqTxn) while guaranteeing that any sequence returned
        // by firstUnreplicableSequence(ceiling) corresponds to a genuinely post-ceiling, un-acked frame.
        static final int MAX_COMMITTED_SEQ_TXN_LONGS = 2048;
        // Interleaved (wireSeqTxn, committedFrameSeq) pairs for un-acked replicated commits,
        // ordered by wireSeqTxn. Pruned as durable ACKs cover earlier txns so lookups find
        // the exact first frame sequence past a detach ceiling.
        private final LongList committedSeqTxns = new LongList();
        int committedSeqTxnsHead;
        String dirName;
        long highestWireSeqTxn;
        long seqTxnOffset;
        // Set only on retired incarnations, which live outside the per-name map.
        CharSequence tableName;

        TableIncarnation clear() {
            return of(null, null, 0);
        }

        void clearCommittedSeqTxns() {
            if (committedSeqTxns.capacity() > 64) {
                committedSeqTxns.restoreInitialCapacity();
            } else {
                committedSeqTxns.clear();
            }
            committedSeqTxnsHead = 0;
        }

        long firstUnreplicableSequence(long ceiling) {
            final long wireCeiling = ceiling < 0 ? seqTxnOffset - 1 : ceiling + seqTxnOffset;
            for (int i = committedSeqTxnsHead, n = committedSeqTxns.size(); i < n; i += 2) {
                if (committedSeqTxns.getQuick(i) > wireCeiling) {
                    return committedSeqTxns.getQuick(i + 1);
                }
            }
            assert false : "missing committed sequence past ceiling [ceiling=" + ceiling + ", offset=" + seqTxnOffset + ']';
            return -1;
        }

        TableIncarnation of(CharSequence tableName, String dirName, long seqTxnOffset) {
            this.tableName = tableName;
            this.dirName = dirName;
            this.seqTxnOffset = seqTxnOffset;
            this.highestWireSeqTxn = -1;
            clearCommittedSeqTxns();
            return this;
        }

        void pruneCommittedUpTo(long coveredWireSeqTxn) {
            final int size = committedSeqTxns.size();
            int head = committedSeqTxnsHead;
            while (head < size && committedSeqTxns.getQuick(head) <= coveredWireSeqTxn) {
                head += 2;
            }
            if (head >= size) {
                clearCommittedSeqTxns();
            } else if (head >= 128 && head * 2 >= size) {
                final int remaining = size - head;
                committedSeqTxns.arrayCopy(head, 0, remaining);
                committedSeqTxns.setPos(remaining);
                committedSeqTxnsHead = 0;
            } else {
                committedSeqTxnsHead = head;
            }
        }

        void recordCommit(long wireSeqTxn, long committedSequence) {
            int size = committedSeqTxns.size();
            assert size == committedSeqTxnsHead || wireSeqTxn > committedSeqTxns.getQuick(size - 2);
            if (size >= MAX_COMMITTED_SEQ_TXN_LONGS) {
                if (committedSeqTxnsHead > 0) {
                    final int remaining = size - committedSeqTxnsHead;
                    committedSeqTxns.arrayCopy(committedSeqTxnsHead, 0, remaining);
                    committedSeqTxns.setPos(remaining);
                    committedSeqTxnsHead = 0;
                    size = remaining;
                }
                if (size > MAX_COMMITTED_SEQ_TXN_LONGS / 2) {
                    int out = 0;
                    int i = 0;
                    for (; i + 3 < size; i += 4) {
                        // Keep (tMax, sMax): tMax > wireCeiling guarantees sMax itself is strictly
                        // post-ceiling and was never durably acknowledged by STATUS_DURABLE_ACK(wireCeiling).
                        committedSeqTxns.setQuick(out, committedSeqTxns.getQuick(i + 2));
                        committedSeqTxns.setQuick(out + 1, committedSeqTxns.getQuick(i + 3));
                        out += 2;
                    }
                    if (i + 1 < size) {
                        committedSeqTxns.setQuick(out, committedSeqTxns.getQuick(i));
                        committedSeqTxns.setQuick(out + 1, committedSeqTxns.getQuick(i + 1));
                        out += 2;
                    }
                    committedSeqTxns.setPos(out);
                }
            }
            committedSeqTxns.add(wireSeqTxn, committedSequence);
        }
    }
}
