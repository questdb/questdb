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

package io.questdb.griffin.engine.functions.json;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionResource;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.json.SimdJsonParser;
import io.questdb.std.json.SimdJsonResult;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Buffer state for JSON extraction functions.
 * This is used by the `JsonExtractFunction` to:
 * * Create a UTF-8 input buffer with sufficient padding where needed.
 * * Cache a UTF-8 result - sometimes as intermediate for TIMESTAMP, DATE or IPV4 parsing.
 * * Cache a UTF-16 result.
 * <p>
 * Registers with the active {@link io.questdb.griffin.SqlExecutionResources} on {@link #init(SqlExecutionContext)}
 * so execution end deflates buffers and detaches the per-query {@link MemoryTracker} even when the enclosing
 * operator does not invoke {@link Function#cursorClosed()}.
 */
public class JsonExtractSupportingState extends SqlExecutionResource implements QuietCloseable {
    public static final String EXTRACT_FUNCTION_NAME = "json_extract";
    // Only set for VARCHAR extraction to provide string backwards compatibility.
    public @Nullable StringSink destUtf16Sink;
    // Only set for types that require UTF-8 storage: VARCHAR, TIMESTAMP, DATE or IPV4 parsing.
    public @Nullable DirectUtf8Sink destUtf8Sink;
    public DirectUtf8Sequence jsonSeq = null;
    public SimdJsonParser parser;
    public SimdJsonResult simdJsonResult;
    private DirectUtf8Sink jsonSink = null;
    private @Nullable MemoryTracker memoryTracker;

    JsonExtractSupportingState(@Nullable DirectUtf8Sink destUtf8Sink, boolean useUtf16Sink) {
        this.destUtf8Sink = destUtf8Sink;
        try {
            destUtf16Sink = useUtf16Sink ? new StringSink() : null;
            parser = new SimdJsonParser(true);
            simdJsonResult = new SimdJsonResult(true);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public static DirectUtf8Sink varcharConstantToJsonPointer(Utf8Sequence seq) {
        if (seq == null) {
            return null;
        }
        try (DirectUtf8Sink path = new DirectUtf8Sink(seq.size())) {
            path.put(seq);
            final DirectUtf8Sink pointer = new DirectUtf8Sink(seq.size());
            try {
                SimdJsonParser.convertJsonPathToPointer(path, pointer);
                return pointer;
            } catch (Throwable th) {
                Misc.free(pointer, th);
                throw th;
            }
        }
    }

    @Override
    public void clear() {
        deflate();
    }

    @Override
    public void close() {
        jsonSeq = null;
        final SimdJsonParser parserToFree = parser;
        parser = null;
        final DirectUtf8Sink jsonSinkToFree = jsonSink;
        jsonSink = null;
        final SimdJsonResult resultToFree = simdJsonResult;
        simdJsonResult = null;
        final DirectUtf8Sink destSinkToFree = destUtf8Sink;
        destUtf8Sink = null;
        Throwable failure = Misc.freeBestEffort(null, parserToFree);
        failure = Misc.freeBestEffort(failure, jsonSinkToFree);
        failure = Misc.freeBestEffort(failure, resultToFree);
        failure = Misc.freeBestEffort(failure, destSinkToFree);
        memoryTracker = null;
        CairoException.rethrowCleanupFailure(failure);
    }

    public void deflate() {
        jsonSeq = null;
        Throwable failure = Misc.freeBestEffort(null, destUtf8Sink);
        failure = Misc.freeBestEffort(failure, jsonSink);
        failure = Misc.freeBestEffort(failure, parser);
        failure = Misc.freeBestEffort(failure, simdJsonResult);
        setMemoryTracker(null);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Releases scratch buffers whose capacity exceeds {@code maxBytes}, keeping
     * {@code memoryTracker} attached and {@code simdJsonResult} intact so the caller can
     * continue parsing subsequent frames without re-initializing.
     */
    public void deflateIfOversized(long maxBytes) {
        jsonSeq = null;
        if (destUtf8Sink != null) {
            destUtf8Sink.closeIfOversized(maxBytes);
        }
        if (jsonSink != null) {
            jsonSink.closeIfOversized(maxBytes);
        }
        if (parser != null) {
            parser.closeIfOversized(maxBytes);
        }
    }

    public void init(SqlExecutionContext executionContext) {
        // Charge the query's tracker only when the execution owns cleanup and deflates this state
        // before closing the tracker. Keep warm buffers intact when re-initialized within the same
        // tracked execution (for example, inside a LATERAL loop over an operator without cursorClosed()).
        final MemoryTracker nextTracker = registerWith(executionContext)
                ? executionContext.getMemoryTracker()
                : null;
        if (nextTracker != memoryTracker) {
            deflate();
            setMemoryTracker(nextTracker);
        }
    }

    public DirectUtf8Sequence initPaddedJson(@NotNull Utf8Sequence json) {
        simdJsonResult.reopen();
        if (json instanceof DirectUtf8Sequence direct && direct.tailPadding() >= SimdJsonParser.SIMDJSON_PADDING) {
            jsonSeq = direct;
        } else {
            initPaddedJsonSlow(json);
        }
        return jsonSeq;
    }

    public DirectUtf8Sink prepareDestUtf8Sink(int requiredCapacity) {
        assert destUtf8Sink != null;
        destUtf8Sink.reopen(requiredCapacity);
        return destUtf8Sink;
    }

    public void reopen() {
        if (destUtf8Sink != null) {
            destUtf8Sink.reopen();
        }
    }

    private void initPaddedJsonSlow(@NotNull Utf8Sequence json) {
        final int size = json.size();
        if (size > Integer.MAX_VALUE - SimdJsonParser.SIMDJSON_PADDING) {
            throw CairoException.critical(0).put("buffer overflow, buffer capacity is requested to be over 2 GiB");
        }
        final int requiredCapacity = size + SimdJsonParser.SIMDJSON_PADDING;
        if (jsonSink == null) {
            jsonSink = new DirectUtf8Sink(SimdJsonParser.SIMDJSON_PADDING, false);
            jsonSink.setMemoryTracker(memoryTracker);
        }
        jsonSink.reopen(requiredCapacity);
        jsonSink.put(json);
        jsonSeq = jsonSink;
    }

    private void setMemoryTracker(@Nullable MemoryTracker tracker) {
        this.memoryTracker = tracker;
        if (parser != null) {
            parser.setMemoryTracker(tracker);
        }
        if (destUtf8Sink != null) {
            destUtf8Sink.setMemoryTracker(tracker);
        }
        if (jsonSink != null) {
            jsonSink.setMemoryTracker(tracker);
        }
    }
}
