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

import io.questdb.cairo.Reopenable;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.LowerCaseUtf8SequenceObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Utf8SequenceObjHashMap;
import io.questdb.std.Vect;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Comparator;

import static io.questdb.cutlass.http.HttpConstants.*;

public class HttpHeaderParser implements Mutable, QuietCloseable, HttpRequestHeader {
    private static final Comparator<HttpCookie> COOKIE_COMPARATOR = HttpHeaderParser::cookieComparator;
    private static final Log LOG = LogFactory.getLog(HttpHeaderParser.class);
    // Deliberately not a field initialiser: those run before the constructor body, so a throw from
    // the second one would strand the first with nothing able to close it. The constructor
    // allocates both inside its own try instead.
    private final BoundaryAugmenter boundaryAugmenter;
    private final ObjList<HttpCookie> cookieList = new ObjList<>();
    private final ObjectPool<HttpCookie> cookiePool;
    private final Utf8SequenceObjHashMap<HttpCookie> cookies = new Utf8SequenceObjHashMap<>();
    private final ObjectPool<DirectUtf8String> csPool;
    private final LowerCaseUtf8SequenceObjHashMap<DirectUtf8String> headers = new LowerCaseUtf8SequenceObjHashMap<>();
    private final HttpHeaderParameterValue parameterValue = new HttpHeaderParameterValue();
    private final DirectUtf8Sink sink; // see boundaryAugmenter
    private final DirectUtf8String temp = new DirectUtf8String();
    private final Utf8SequenceObjHashMap<DirectUtf8String> urlParams = new Utf8SequenceObjHashMap<>();
    protected boolean incomplete;
    protected DirectUtf8String url;
    private long _lo;
    private long _wptr;
    private DirectUtf8Sequence authorizationOverride;
    private DirectUtf8String boundary;
    private DirectUtf8String charset;
    private DirectUtf8String contentDisposition;
    private DirectUtf8String contentDispositionFilename;
    private DirectUtf8String contentDispositionName;
    private long contentLength;
    private DirectUtf8String contentType;
    private boolean getRequest = false;
    private boolean hasContentLength;
    private boolean hasDuplicateContentLength;
    private boolean hasDuplicateTransferEncoding;
    private boolean hasMalformedHeader;
    private boolean hasSeenCr;
    private DirectUtf8String headerName;
    private long headerPtr;
    private long hi;
    private int ignoredCookieCount;
    private boolean isInvalidHeaderLine;
    private boolean isMalformedContentLength;
    private boolean isMethod = true;
    private boolean isProtocol = true;
    private boolean isQueryParams = false;
    private boolean isStatusCode = true;
    private boolean isStatusText = true;
    private boolean isUrl = true;
    private DirectUtf8String method;
    private DirectUtf8String methodLine;
    private boolean needMethod;
    private boolean needProtocol = true;
    private boolean postRequest = false;
    private DirectUtf8String protocol;
    private DirectUtf8String protocolLine;
    private boolean putRequest = false;
    private DirectUtf8String query;
    private long statementTimeout = -1L;
    private DirectUtf8String statusCode;
    private DirectUtf8String statusText;
    private int transferEncoding;

    public HttpHeaderParser(int bufferSize, ObjectPool<DirectUtf8String> csPool) {
        // Locals mirror the two final fields: the catch cannot read a blank final that the failing
        // statement never assigned, so it frees these instead.
        BoundaryAugmenter augmenter = null;
        DirectUtf8Sink utf8Sink = null;
        try {
            // The sink goes first on purpose. Its native implCreate bypasses
            // Unsafe.checkAllocLimit, so no test can fail it, whereas the augmenter's and the
            // header buffer's mallocs both honour the RSS ceiling. Acquiring the untestable one
            // first leaves it with nothing to roll back, and every rollback that does have work to
            // do is reachable from a test - testConstructorFailureFreesTheSink fails the augmenter
            // with the sink live, and testConstructorFailureFreesNativeAllocations fails the header
            // buffer with both live.
            this.sink = utf8Sink = new DirectUtf8Sink(0);
            this.boundaryAugmenter = augmenter = new BoundaryAugmenter();
            this.csPool = csPool;
            this.cookiePool = new ObjectPool<>(HttpCookie::new, 16);
            this.headerPtr = this._wptr = Unsafe.malloc(bufferSize, MemoryTag.NATIVE_HTTP_CONN);
            this.hi = headerPtr + bufferSize;
            clear();
        } catch (Throwable th) {
            // Every native allocation sits inside this try, so the catch really can free every block
            // the constructor managed to take. Unsafe.malloc throws whenever a caller breaches the
            // global RSS limit, and DirectUtf8Sink allocates even at capacity 0, so the caller can
            // be left dropping a half-built parser that nothing will ever close. Free by hand
            // rather than through close(): HttpClient.ResponseHeaders overrides close() to keep
            // parser memory alive for the client to free later and to disconnect the outer client's
            // socket, so routing this path through it would dispatch into a subclass
            // mid-construction, tear down a live socket, and skip the frees entirely. Release in
            // reverse order of acquisition.
            if (headerPtr != 0) {
                headerPtr = _wptr = hi = Unsafe.free(headerPtr, hi - headerPtr, MemoryTag.NATIVE_HTTP_CONN);
            }
            if (augmenter != null) {
                augmenter.close();
            }
            if (utf8Sink != null) {
                utf8Sink.close();
            }
            throw th;
        }
    }

    @Override
    public void clear() {
        this.authorizationOverride = null;
        this.needMethod = true;
        this._wptr = this._lo = this.headerPtr;
        this.incomplete = true;
        this.headers.clear();
        this.method = null;
        this.methodLine = null;
        this.url = null;
        this.query = null;
        this.headerName = null;
        this.contentType = null;
        this.charset = null;
        this.boundary = null;
        this.contentDisposition = null;
        this.contentDispositionName = null;
        this.contentDispositionFilename = null;
        this.urlParams.clear();
        this.isMethod = true;
        this.isUrl = true;
        this.isQueryParams = false;
        this.statementTimeout = -1L;
        this.protocol = null;
        this.statusCode = null;
        this.statusText = null;
        this.isProtocol = true;
        this.isStatusCode = true;
        this.isStatusText = true;
        this.needProtocol = true;
        this.contentLength = -1;
        this.hasContentLength = false;
        this.hasDuplicateContentLength = false;
        this.hasDuplicateTransferEncoding = false;
        this.hasMalformedHeader = false;
        this.hasSeenCr = false;
        this.isInvalidHeaderLine = false;
        this.isMalformedContentLength = false;
        this.transferEncoding = HttpKeywords.TRANSFER_ENCODING_NONE;
        this.cookieList.clear();
        this.cookiePool.clear();
        this.cookies.clear();
        this.ignoredCookieCount = 0;
        this.sink.clear();
        // do not clear the pool
        // this.pool.clear();
    }

    @Override
    public void close() {
        clear();
        if (headerPtr != 0) {
            headerPtr = _wptr = hi = Unsafe.free(headerPtr, hi - headerPtr, MemoryTag.NATIVE_HTTP_CONN);
        }
        // The augmenter owns a block with its own lifecycle, so do not gate freeing it on the
        // header buffer's pointer: of() allocates on demand and no longer needs the header buffer
        // to have been present. Its close() is idempotent, so calling it unconditionally is safe.
        boundaryAugmenter.close();
        sink.close();
        csPool.clear();
    }

    @Override
    public DirectUtf8Sequence getBoundary() {
        return boundaryAugmenter.of(boundary);
    }

    @Override
    public DirectUtf8Sequence getCharset() {
        return charset;
    }

    @Override
    public DirectUtf8Sequence getContentDisposition() {
        return contentDisposition;
    }

    @Override
    public DirectUtf8Sequence getContentDispositionFilename() {
        return contentDispositionFilename;
    }

    @Override
    public DirectUtf8Sequence getContentDispositionName() {
        return contentDispositionName;
    }

    @Override
    public long getContentLength() {
        return contentLength;
    }

    @Override
    public DirectUtf8Sequence getContentType() {
        return contentType;
    }

    public HttpCookie getCookie(Utf8Sequence cookieName) {
        return cookies.get(cookieName);
    }

    public @NotNull ObjList<HttpCookie> getCookieList() {
        return cookieList;
    }

    @Override
    public DirectUtf8Sequence getHeader(Utf8Sequence name) {
        if (authorizationOverride != null && Utf8s.equalsIgnoreCaseAscii(name, HEADER_AUTHORIZATION)) {
            return authorizationOverride;
        }
        return headers.get(name);
    }

    @Override
    public ObjList<? extends Utf8Sequence> getHeaderNames() {
        return headers.keys();
    }

    public int getIgnoredCookieCount() {
        return ignoredCookieCount;
    }

    @Override
    public DirectUtf8Sequence getMethod() {
        return method;
    }

    @Override
    public DirectUtf8Sequence getMethodLine() {
        return methodLine;
    }

    public DirectUtf8Sequence getProtocolLine() {
        return protocolLine;
    }

    @Override
    public @Nullable DirectUtf8String getQuery() {
        return query;
    }

    @Override
    public long getStatementTimeout() {
        return statementTimeout;
    }

    public DirectUtf8Sequence getStatusCode() {
        return statusCode;
    }

    public DirectUtf8Sequence getStatusText() {
        return statusText;
    }

    @Override
    public int getTransferEncoding() {
        return transferEncoding;
    }

    @Override
    public DirectUtf8String getUrl() {
        return url;
    }

    @Override
    public DirectUtf8Sequence getUrlParam(Utf8Sequence name) {
        return urlParams.get(name);
    }

    public boolean hasBoundary() {
        return boundary != null;
    }

    @Override
    public boolean hasContentLength() {
        return hasContentLength;
    }

    @Override
    public boolean hasDuplicateContentLength() {
        return hasDuplicateContentLength;
    }

    @Override
    public boolean hasDuplicateTransferEncoding() {
        return hasDuplicateTransferEncoding;
    }

    @Override
    public boolean hasMalformedHeader() {
        return hasMalformedHeader;
    }

    @Override
    public boolean isGetRequest() {
        return getRequest;
    }

    public boolean isIncomplete() {
        return incomplete;
    }

    @Override
    public boolean isMalformedContentLength() {
        return isMalformedContentLength;
    }

    @Override
    public boolean isPostRequest() {
        return postRequest;
    }

    @Override
    public boolean isPutRequest() {
        return putRequest;
    }

    /**
     * Called when there is an error reading from socket.
     *
     * @param err return of the latest read operation
     * @return true if error is recoverable, false if not
     */
    @SuppressWarnings("unused")
    public boolean onRecvError(int err) {
        return false;
    }

    public long parse(long ptr, long hi, boolean _method, boolean _protocol) {
        return parse(ptr, hi, _method, _protocol, true);
    }

    public long parse(long ptr, long hi, boolean _method, boolean _protocol, boolean isCookieParsingEnabled) {
        long p;
        if (_method && needMethod) {
            int l = parseMethod(ptr, hi);
            p = ptr + l;
        } else if (_protocol && needProtocol) {
            int l = parseProtocol(ptr, hi);
            p = ptr + l;
        } else {
            p = ptr;
        }

        while (p < hi) {
            if (_wptr == this.hi) {
                throw HttpException.instance("header is too large");
            }

            char b = (char) Unsafe.getByte(p++);

            if (b == '\r') {
                if (hasSeenCr) {
                    hasMalformedHeader = true;
                } else {
                    hasSeenCr = true;
                }
                continue;
            }
            if (hasSeenCr) {
                hasSeenCr = false;
                if (b != '\n') {
                    hasMalformedHeader = true;
                    isInvalidHeaderLine = true;
                }
            }

            Unsafe.putByte(_wptr++, (byte) b);

            switch (b) {
                case ':':
                    if (headerName == null && !isInvalidHeaderLine) {
                        final long nameHi = _wptr - 1;
                        if (isValidHeaderName(_lo, nameHi)) {
                            headerName = csPool.next().of(_lo, nameHi);
                            _lo = _wptr;
                        } else {
                            hasMalformedHeader = true;
                            isInvalidHeaderLine = true;
                        }
                    }
                    break;
                case '\n':
                    if (isInvalidHeaderLine) {
                        isInvalidHeaderLine = false;
                        headerName = null;
                        _lo = _wptr;
                        break;
                    }
                    if (headerName == null) {
                        if (_wptr - 1 > _lo) {
                            // Non-empty header line without a colon (e.g., obs-fold or colonless line)
                            hasMalformedHeader = true;
                            _lo = _wptr;
                            break;
                        }
                        incomplete = false;
                        parseKnownHeaders();
                        return p;
                    }
                    long valLo = _lo;
                    long valHi = _wptr - 1;
                    while (valLo < valHi && isOws(Unsafe.getByte(valLo))) {
                        valLo++;
                    }
                    while (valHi > valLo && isOws(Unsafe.getByte(valHi - 1))) {
                        valHi--;
                    }
                    if (HttpKeywords.isHeaderSetCookie(headerName)) {
                        if (isCookieParsingEnabled) {
                            cookieParse(valLo, valHi);
                        }
                    } else {
                        final boolean isNew = headers.putImmutable(headerName, csPool.next().of(valLo, valHi));
                        if (!isNew) {
                            if (HttpKeywords.isHeaderContentLength(headerName)) {
                                hasDuplicateContentLength = true;
                            } else if (HttpKeywords.isHeaderTransferEncoding(headerName)) {
                                hasDuplicateTransferEncoding = true;
                            }
                        }
                    }
                    headerName = null;
                    _lo = _wptr;
                    break;
                default:
                    break;
            }
        }
        return p;
    }

    public void reopen(int bufferSize) {
        if (headerPtr == 0) {
            this.headerPtr = this._wptr = this._lo = Unsafe.malloc(bufferSize, MemoryTag.NATIVE_HTTP_CONN);
            this.hi = headerPtr + bufferSize;
        }
        boundaryAugmenter.reopen();
        sink.reopen();
    }

    public int size() {
        return headers.size();
    }

    void setAuthorizationOverride(DirectUtf8Sequence authorizationOverride) {
        this.authorizationOverride = authorizationOverride;
    }

    private static int cookieComparator(HttpCookie o1, HttpCookie o2) {
        int pathLen1 = o1.path == null ? 0 : o1.path.size();
        int pathLen2 = o2.path == null ? 0 : o2.path.size();
        int diff = pathLen2 - pathLen1;
        return diff != 0 ? diff : Long.compare(o2.expires, o1.expires);
    }

    private static long cookieSkipBytes(long p, long hi) {
        while (p < hi && Unsafe.getByte(p) != ';') {
            p++;
        }
        return p;
    }

    private static boolean isEquals(long p) {
        return Unsafe.getByte(p) == '=';
    }

    private static boolean isOws(byte b) {
        return b == ' ' || b == '\t';
    }

    private static boolean isValidHeaderName(long lo, long hi) {
        if (lo >= hi) {
            return false;
        }
        for (long p = lo; p < hi; p++) {
            if (!HttpSemantics.isToken((char) Unsafe.getByte(p))) {
                return false;
            }
        }
        return true;
    }

    private static int lowercaseByte(long p) {
        return Unsafe.getByte(p) | 0x20;
    }

    private static int swarLowercaseInt(long p) {
        return Unsafe.getInt(p) | 0x20202020;
    }

    private static long swarLowercaseLong(long p) {
        return Unsafe.getLong(p) | 0x2020202020202020L;
    }

    private static int swarLowercaseShort(long p) {
        return Unsafe.getShort(p) | 0x2020;
    }

    private static DirectUtf8String unquote(CharSequence key, DirectUtf8String that) {
        int len = that.size();
        if (len == 0) {
            throw HttpException.instance("missing value [key=").put(key).put(']');
        }

        if (that.byteAt(0) == '"') {
            if (that.byteAt(len - 1) == '"') {
                return that.of(that.lo() + 1, that.hi() - 1);
            } else {
                throw HttpException.instance("unclosed quote [key=").put(key).put(']');
            }
        } else {
            return that;
        }
    }

    private long cookieLogUnknownAttributeError(long p, long lo, long hi) {
        long pnext = cookieSkipBytes(p, hi);
        LOG.error()
                .$("unknown cookie attribute [attribute=").$(csPool.next().of(p, pnext))
                .$(", cookie=").$(csPool.next().of(lo, hi))
                .I$();
        return pnext;
    }

    private void cookieParse(long lo, long hi) {

        // let's be pessimistic in case the switch exists early

        ignoredCookieCount++;
        HttpCookie cookie = null;
        boolean attributeArea = false;
        long p0 = lo;
        int nonSpaceCount = 0; // non-space character count since p0
        for (long p = lo; p < hi; p++) {
            char c = (char) Unsafe.getByte(p);
            switch (c | 32) {
                case '=':
                    if (p0 == p) {
                        LOG.error().$("cookie name is missing").$();
                        return;
                    }
                    if (cookie != null) {
                        // this means that we have an attribute with name, which we did not
                        // recognize.
                        p = cookieLogUnknownAttributeError(p0, lo, hi);
                    } else {
                        cookie = cookiePool.next();
                        cookie.cookieName = csPool.next().of(p0, p);
                    }
                    p0 = p + 1;
                    nonSpaceCount = 0;
                    break;
                case ';':
                    if (cookie == null) {
                        LOG.error().$("cookie name is missing").$();
                        return;
                    }
                    cookie.value = csPool.next().of(p0, p);
                    attributeArea = true;

                    p0 = p + 1;
                    nonSpaceCount = 0;
                    break;
                case 'd':
                    if (attributeArea && nonSpaceCount == 0) {
                        // Domain=<domain-value>
                        // 0x69616d6f = "omai" from Domain
                        if (
                                p + 6 < hi
                                        && swarLowercaseInt(p + 1) == 0x69616d6f
                                        && lowercaseByte(p + 5) == 'n'
                                        && isEquals(p + 6)
                        ) {
                            p += 7;
                            p0 = p;
                            p = cookieSkipBytes(p, hi);
                            cookie.domain = csPool.next().of(p0, p);
                        } else {
                            p = cookieLogUnknownAttributeError(p, lo, hi);
                        }
                        p0 = p + 1;
                    } else {
                        nonSpaceCount++;
                    }
                    break;
                case 'p':
                    if (attributeArea && nonSpaceCount == 0) {
                        // Path=<path-value>
                        if (p + 4 < hi && swarLowercaseInt(p) == 0x68746170 && isEquals(p + 4)) {
                            p += 5;
                            p0 = p;
                            p = cookieSkipBytes(p, hi);
                            cookie.path = csPool.next().of(p0, p);
                        } else if (p + 10 < hi && swarLowercaseLong(p + 1) == 0x6e6f697469747261L && swarLowercaseShort(p + 9) == 0x6465) {
                            // Partitioned, len = 11
                            p += 11;
                            p = cookieSkipBytes(p, hi);
                            cookie.partitioned = true;
                        } else {
                            p = cookieLogUnknownAttributeError(p, lo, hi);
                        }
                        p0 = p + 1;
                    } else {
                        nonSpaceCount++;
                    }
                    break;
                case 's':
                    if (attributeArea && nonSpaceCount == 0) {
                        // Secure, len = 6, 'S' + 0x72756365 + 'e'
                        if (p + 5 < hi && swarLowercaseInt(p + 1) == 0x72756365 && lowercaseByte(p + 5) == 'e') {
                            // Secure
                            p += 6;
                            p = cookieSkipBytes(p, hi);
                            cookie.secure = true;
                        } else if (p + 8 < hi && swarLowercaseLong(p) == 0x65746973656d6173L && isEquals(p + 8)) {
                            // SameSite=<value>
                            p += 9;
                            p0 = p;
                            p = cookieSkipBytes(p, hi);
                            cookie.sameSite = csPool.next().of(p0, p);
                        } else {
                            p = cookieLogUnknownAttributeError(p, lo, hi);
                        }
                        p0 = p + 1;
                    } else {
                        nonSpaceCount++;
                    }
                    break;
                case 'h':
                    if (attributeArea && nonSpaceCount == 0) {
                        // HttpOnly, len = 8, as long 0x796c6e4f70747448L
                        if (p + 7 < hi && swarLowercaseLong(p) == 0x796c6e6f70747468L) {
                            // HttpOnly
                            p += 8;
                            p = cookieSkipBytes(p, hi);
                            cookie.httpOnly = true;
                        } else {
                            p = cookieLogUnknownAttributeError(p, lo, hi);
                        }
                        p0 = p + 1;
                    } else {
                        nonSpaceCount++;
                    }
                    break;
                case 'm':
                    if (attributeArea && nonSpaceCount == 0) {
                        // Max-Age=<number>, key len = 7
                        if (p + 7 < hi && swarLowercaseInt(p + 1) == 0x612d7861 && swarLowercaseShort(p + 5) == 0x6567 && isEquals(p + 7)) {
                            p += 8;
                            p0 = p;
                            p = cookieSkipBytes(p, hi);
                            Utf8Sequence v = csPool.next().of(p0, p);
                            try {
                                cookie.maxAge = Numbers.parseLong(v);
                            } catch (NumericException e) {
                                LOG.error().$("invalid cookie Max-Age value [value=").$(v).I$();
                            }
                        } else {
                            p = cookieLogUnknownAttributeError(p, lo, hi);
                        }
                        p0 = p + 1;
                    } else {
                        nonSpaceCount++;
                    }
                    break;
                case 'e':
                    if (attributeArea && nonSpaceCount == 0) {
                        // Expires=<date>
                        // 0x69727078 = "irpx" from Expires
                        if (
                                p + 7 < hi
                                        && swarLowercaseInt(p + 1) == 0x72697078
                                        && lowercaseByte(p + 6) == 's'
                                        && isEquals(p + 7)
                        ) {
                            p += 8;
                            p0 = p;
                            p = cookieSkipBytes(p, hi);
                            Utf8Sequence v = csPool.next().of(p0, p);
                            try {
                                cookie.expires = MicrosFormatUtils.parseHTTP(v.asAsciiCharSequence());
                            } catch (NumericException e) {
                                LOG.error().$("invalid cookie Expires value [value=").$(v).I$();
                            }
                        } else {
                            p = cookieLogUnknownAttributeError(p, lo, hi);
                        }
                        p0 = p + 1;
                    } else {
                        nonSpaceCount++;
                    }
                    break;
                case ' ':
                    if (nonSpaceCount == 0) {
                        break;
                    }
                    // fallthrough
                default:
                    nonSpaceCount++;
                    break;
            }
        }
        if (cookie == null) {
            LOG.error().$("malformed cookie [value=").$safe(csPool.next().of(lo, hi)).I$();
            return;
        }
        if (cookie.cookieName != null && cookie.value == null) {
            cookie.value = csPool.next().of(p0, hi);
        }
        ignoredCookieCount--;
        cookieList.add(cookie);
    }

    private void cookieSortAndMap() {
        cookieList.sort(COOKIE_COMPARATOR);
        for (int i = 0, n = cookieList.size(); i < n; i++) {
            HttpCookie cookie = cookieList.getQuick(i);
            int index = cookies.keyIndex(cookie.cookieName);
            if (index > -1) {
                cookies.putAt(index, cookie.cookieName, cookie);
            }
        }
    }

    private void parseContentDisposition() {
        DirectUtf8Sequence contentDisposition = getHeader(HEADER_CONTENT_DISPOSITION);
        if (contentDisposition == null) {
            return;
        }

        long p = contentDisposition.lo();
        long _lo = p;
        long hi = contentDisposition.hi();

        boolean expectFormData = true;
        boolean swallowSpace = true;
        boolean valueQuoted = false;
        boolean valueEscaped = false;
        boolean valueStart = false;

        DirectUtf8String name = null;

        while (p <= hi) {
            final boolean isEnd = p == hi;
            final char b = isEnd ? 0 : (char) Unsafe.getByte(p);
            p++;

            if (!isEnd && b == ' ' && swallowSpace) {
                _lo = p;
                continue;
            }

            if (!isEnd && name != null && valueStart) {
                valueStart = false;
                if (b == '"') {
                    valueQuoted = true;
                    valueEscaped = false;
                    continue;
                }
            }

            if (!isEnd && valueQuoted) {
                if (valueEscaped) {
                    valueEscaped = false;
                    continue;
                }
                if (b == '\\') {
                    valueEscaped = true;
                    continue;
                }
                if (b == '"') {
                    valueQuoted = false;
                    continue;
                }
            }

            if (p > hi || (b == ';' && !valueQuoted)) {
                if (expectFormData) {
                    this.contentDisposition = csPool.next().of(_lo, p - 1);
                    _lo = p;
                    expectFormData = false;
                    continue;
                }

                if (name == null) {
                    throw HttpException.instance("Malformed ").put(HEADER_CONTENT_DISPOSITION).put(" header");
                }

                if (Utf8s.equalsAscii("name", name)) {
                    this.contentDispositionName = unquote("name", csPool.next().of(_lo, p - 1));
                } else if (Utf8s.equalsAscii("filename", name)) {
                    this.contentDispositionFilename = unquote("filename", csPool.next().of(_lo, p - 1));
                }

                swallowSpace = true;
                valueQuoted = false;
                valueEscaped = false;
                valueStart = false;
                _lo = p;
                name = null;

                if (p > hi) {
                    break;
                }
            } else if (b == '=' && !valueQuoted) {
                name = name == null ? csPool.next().of(_lo, p - 1) : name.of(_lo, p - 1);
                _lo = p;
                swallowSpace = false;
                valueQuoted = false;
                valueEscaped = false;
                valueStart = true;
            }
        }
    }

    private void parseContentLength() {
        contentLength = -1;
        hasContentLength = false;
        isMalformedContentLength = false;
        DirectUtf8Sequence seq = getHeader(HEADER_CONTENT_LENGTH);
        if (seq == null) {
            return;
        }
        hasContentLength = true;
        if (hasDuplicateContentLength) {
            return;
        }
        final int len = seq.size();
        if (len == 0) {
            isMalformedContentLength = true;
            return;
        }
        long val = 0;
        for (int i = 0; i < len; i++) {
            final byte b = seq.byteAt(i);
            if (b < '0' || b > '9') {
                isMalformedContentLength = true;
                return;
            }
            final int digit = b - '0';
            if (val > (Long.MAX_VALUE - digit) / 10) {
                isMalformedContentLength = true;
                return;
            }
            val = val * 10 + digit;
        }
        contentLength = val;
    }

    private void parseContentType() {
        DirectUtf8Sequence seq = getHeader(HEADER_CONTENT_TYPE);
        if (seq == null) {
            return;
        }

        long p = seq.lo();
        final long hi = seq.hi();

        long lo = HttpSemantics.swallowOWS(p, hi);
        p = parseMediaType(lo, hi);
        this.contentType = csPool.next().of(lo, p);
        p = HttpSemantics.swallowOWS(p, hi);

        // Parsing parameters (charset, boundary).
        while (p < hi) {
            p = HttpSemantics.swallowNextDelimiter(p, hi);
            p = HttpSemantics.swallowOWS(p, hi);

            final long nameLo = p;
            final long nameHi = HttpSemantics.swallowTokens(p, hi);
            if (nameHi == nameLo) {
                throw HttpException.instance("Malformed ").put(HEADER_CONTENT_TYPE).put(" header");
            }

            p = HttpSemantics.swallowOWS(nameHi, hi);
            if (p >= hi) {
                throw HttpException.instance("Malformed ").put(HEADER_CONTENT_TYPE).put(" header");
            }
            if ((char) Unsafe.getByte(p) != '=') {
                throw HttpException.instance("Malformed ")
                        .put(HEADER_CONTENT_TYPE)
                        .put(" header, expected '=' but got '")
                        .put((char) Unsafe.getByte(p))
                        .put('\'');
            }
            p = HttpSemantics.swallowOWS(p + 1, hi);

            HttpHeaderParameterValue value = parseParameterValue(p, hi);
            if (Utf8s.equalsAscii("charset", nameLo, nameHi)) {
                this.charset = value.getStr();
            } else if (Utf8s.equalsAscii("boundary", nameLo, nameHi)) {
                this.boundary = value.getStr();
            }

            p = value.getHi();
        }
    }

    private void parseKnownHeaders() {
        parseContentType();
        parseContentDisposition();
        parseStatementTimeout();
        parseContentLength();
        parseTransferEncoding();
        cookieSortAndMap();
    }

    private long parseMediaType(long lo, long hi) {
        // media-type format is: type "/" subtype
        // type and subtype are tokens
        long p = HttpSemantics.swallowTokens(lo, hi);
        if (p >= hi || ((char) Unsafe.getByte(p) != '/')) {
            return p;
        }
        return HttpSemantics.swallowTokens(p + 1, hi);
    }

    private int parseMethod(long lo, long hi) {
        long p = lo;
        while (p < hi) {
            if (_wptr == this.hi) {
                throw HttpException.instance("url is too long");
            }

            char b = (char) Unsafe.getByte(p++);

            if (b == '\r') {
                if (hasSeenCr) {
                    hasMalformedHeader = true;
                } else {
                    hasSeenCr = true;
                }
                continue;
            }
            if (hasSeenCr) {
                hasSeenCr = false;
                if (b != '\n') {
                    hasMalformedHeader = true;
                }
            }

            switch (b) {
                case ' ':
                    if (isMethod) {
                        method = csPool.next().of(_lo, _wptr);
                        _lo = _wptr + 1;
                        isMethod = false;
                    } else if (isUrl) {
                        url = csPool.next().of(_lo, _wptr);
                        isUrl = false;
                        _lo = _wptr + 1;
                    } else if (isQueryParams) {
                        query = csPool.next().of(_lo, _wptr);
                        _lo = _wptr + 1;
                        isQueryParams = false;
                        break;
                    }
                    break;
                case '?':
                    url = csPool.next().of(_lo, _wptr);
                    isUrl = false;
                    isQueryParams = true;
                    _lo = _wptr + 1;
                    break;
                case '\n':
                    if (method == null) {
                        throw HttpException.instance("bad method");
                    }
                    methodLine = csPool.next().of(method.lo(), _wptr);
                    needMethod = false;

                    getRequest = HttpKeywords.isGET(method);
                    postRequest = HttpKeywords.isPOST(method);
                    putRequest = HttpKeywords.isPUT(method);

                    // parse and decode query string
                    if (query != null) {
                        final int querySize = query.size();
                        final long newBoundary = _wptr + querySize;
                        if (querySize > 0 && newBoundary < this.hi) {
                            Vect.memcpy(_wptr, query.ptr(), querySize);
                            int o = urlDecode(_wptr, newBoundary, urlParams);
                            _wptr = newBoundary - o;
                        } else {
                            throw HttpException.instance("URL query string is too long");
                        }
                    }
                    this._lo = _wptr;
                    return (int) (p - lo);
                default:
                    break;
            }
            Unsafe.putByte(_wptr++, (byte) b);
        }
        return (int) (p - lo);
    }

    private HttpHeaderParameterValue parseParameterValue(long lo, long hi) {
        if (lo >= hi) {
            parameterValue.of(lo, csPool.next().of(lo, lo));
            return parameterValue;
        }

        long p = lo;
        char b = (char) Unsafe.getByte(p++);
        // fast path for unquoted tokens
        if (b != '"') {
            // Instead of relying on swallowTokens we are being more lenient and allow any characters until the ';' delimiter.
            while (p < hi && ((char) Unsafe.getByte(p) != ';')) {
                p++;
            }
            parameterValue.of(p, csPool.next().of(lo, p));
            return parameterValue;
        }

        final long s_lo = sink.size();
        boolean escaped = false;
        while (p < hi) {
            b = (char) Unsafe.getByte(p++);

            if (escaped || (b != '\\' && b != '"')) {
                sink.put(b);
                escaped = false;
            } else if (b == '\\') {
                escaped = true;
            } else {
                p = HttpSemantics.swallowOWS(p, hi);
                break;
            }
        }

        parameterValue.of(p, csPool.next().of(sink.ptr() + s_lo, sink.hi()));
        return parameterValue;
    }

    private int parseProtocol(long lo, long hi) {
        long p = lo;
        while (p < hi) {
            if (_wptr == this.hi) {
                throw HttpException.instance("protocol line is too long");
            }

            char b = (char) Unsafe.getByte(p++);

            if (b == '\r') {
                if (hasSeenCr) {
                    hasMalformedHeader = true;
                } else {
                    hasSeenCr = true;
                }
                continue;
            }
            if (hasSeenCr) {
                hasSeenCr = false;
                if (b != '\n') {
                    hasMalformedHeader = true;
                }
            }

            switch (b) {
                case ' ':
                    if (isProtocol) {
                        protocol = csPool.next().of(_lo, _wptr);
                        _lo = _wptr + 1;
                        isProtocol = false;
                    } else if (isStatusCode) {
                        statusCode = csPool.next().of(_lo, _wptr);
                        isStatusCode = false;
                        _lo = _wptr + 1;
                    }
                    break;
                case '\n':
                    if (isStatusText) {
                        statusText = csPool.next().of(_lo, _wptr);
                        isStatusText = false;
                    }
                    if (protocol == null) {
                        throw HttpException.instance("bad protocol");
                    }
                    protocolLine = csPool.next().of(protocol.lo(), _wptr);
                    needProtocol = false;
                    this._lo = _wptr;
                    return (int) (p - lo);
                default:
                    break;
            }
            Unsafe.putByte(_wptr++, (byte) b);
        }
        return (int) (p - lo);
    }

    private void parseStatementTimeout() {
        statementTimeout = -1L;
        DirectUtf8Sequence timeout = getHeader(HEADER_STATEMENT_TIMEOUT);
        if (timeout == null) {
            return;
        }

        try {
            statementTimeout = Numbers.parseLong(timeout);
        } catch (NumericException ex) {
            // keep -1L as default
        }
    }

    private void parseTransferEncoding() {
        transferEncoding = HttpKeywords.TRANSFER_ENCODING_NONE;
        DirectUtf8Sequence seq = getHeader(HEADER_TRANSFER_ENCODING);
        if (seq == null) {
            return;
        }
        if (hasDuplicateTransferEncoding) {
            transferEncoding = HttpKeywords.TRANSFER_ENCODING_MALFORMED;
            return;
        }
        transferEncoding = HttpKeywords.parseTransferEncoding(seq);
    }

    private int urlDecode(long lo, long hi, Utf8SequenceObjHashMap<DirectUtf8String> map) {
        long _lo = lo;
        long rp = lo;
        long wp = lo;
        int offset = 0;

        DirectUtf8String name = null;
        while (rp < hi) {
            char b = (char) Unsafe.getByte(rp++);
            switch (b) {
                case '=':
                    if (_lo < wp) {
                        name = csPool.next().of(_lo, wp);
                    }
                    _lo = rp - offset;
                    break;
                case '&':
                    if (name != null) {
                        map.put(name, csPool.next().of(_lo, wp));
                        name = null;
                    }
                    _lo = rp - offset;
                    break;
                case '+':
                    Unsafe.putByte(wp++, (byte) ' ');
                    continue;
                case '%':
                    try {
                        if (rp + 1 < hi) {
                            byte bb = (byte) Numbers.parseHexInt(temp.of(rp, rp += 2).asAsciiCharSequence());
                            Unsafe.putByte(wp++, bb);
                            offset += 2;
                            continue;
                        }
                    } catch (NumericException ignore) {
                    }
                    throw HttpException.instance("invalid query encoding");
                default:
                    break;
            }
            Unsafe.putByte(wp++, (byte) b);
        }

        if (_lo < wp && name != null) {
            map.put(name, csPool.next().of(_lo, wp));
        }

        return offset;
    }

    public static class BoundaryAugmenter implements Reopenable, QuietCloseable {
        private static final Utf8String BOUNDARY_PREFIX = new Utf8String("\r\n--");
        // Must stay >= BOUNDARY_PREFIX.size(): the constructor writes the prefix into a block of
        // exactly this size before anything else can grow it.
        private static final int INITIAL_CAPACITY = 64;
        private final DirectUtf8String export = new DirectUtf8String();
        private long _wptr;
        private long lim;
        private long lo;
        // The size reopen() comes back at. lim tracks the live block and close() has to zero it, so
        // the capacity the augmenter grew to is remembered here instead: a boundary longer than 60
        // bytes repeats on every request of a connection, and reopening at INITIAL_CAPACITY made the
        // first of() after each pooled reuse realloc straight back up. Never zeroed, so it holds the
        // high-water capacity across any number of close/reopen rounds.
        private long reopenCapacity;

        public BoundaryAugmenter() {
            final long newLo = Unsafe.malloc(INITIAL_CAPACITY, MemoryTag.NATIVE_HTTP_CONN);
            this.lo = this._wptr = newLo;
            this.lim = this.reopenCapacity = INITIAL_CAPACITY;
            of0(BOUNDARY_PREFIX);
        }

        @Override
        public void close() {
            if (lo != 0) {
                lo = _wptr = Unsafe.free(lo, lim, MemoryTag.NATIVE_HTTP_CONN);
                // lim is a capacity, and the block backing it is gone. Leaving it at the grown
                // value made of() compare against a block the augmenter no longer held: a value
                // that fit skipped resize() and wrote through lo + 4 == 4, and a value that did
                // not booked only newLim - staleLim while allocating newLim. Zero it so every
                // of() after a close takes the resize path, and let reopen() restore it.
                // testBoundaryAugmenterCloseResetsLimit pins this line through the second symptom,
                // the mis-booking. The first has no test and can have none: reaching it means
                // of() writing through address 4 from inside the call, so a test would abort the
                // fork rather than fail an assertion. Both symptoms share this one assignment.
                lim = 0;
            }
        }

        public DirectUtf8String of(Utf8Sequence value) {
            int len = value.size() + BOUNDARY_PREFIX.size();
            if (len > lim) {
                resize(len);
            }
            _wptr = lo + BOUNDARY_PREFIX.size();
            of0(value);
            return export.of(lo, _wptr);
        }

        @Override
        public void reopen() {
            if (lo == 0) {
                // close() zeroed lim along with the block, so restore it from the remembered
                // capacity - but only after the malloc, per resize(). Committing lim first breaks the
                // lim == 0 <=> lo == 0 invariant that close() and of() both rely on.
                final long newLo = Unsafe.malloc(reopenCapacity, MemoryTag.NATIVE_HTTP_CONN);
                this.lo = this._wptr = newLo;
                this.lim = reopenCapacity;
                of0(BOUNDARY_PREFIX);
            }
        }

        private void of0(Utf8Sequence value) {
            int len = value.size();
            Utf8s.strCpy(value, len, _wptr);
            _wptr += len;
        }

        private void resize(int requiredLen) {
            final long prevLim = this.lim;
            final long newLim = Numbers.ceilPow2(requiredLen);
            // Commit the pointer and the size only once the realloc has returned. Unsafe.realloc
            // throws once the global RSS limit is breached, and committing this.lim first left the
            // augmenter holding a prevLim-sized block while claiming newLim: close() then
            // over-decremented the memory counters by the difference, and the next of() call whose
            // value fit the claimed size skipped the resize and wrote past the real block.
            final long newLo = Unsafe.realloc(this.lo, prevLim, newLim, MemoryTag.NATIVE_HTTP_CONN);
            this.lo = this._wptr = newLo;
            this.lim = this.reopenCapacity = newLim;
            of0(BOUNDARY_PREFIX);
        }
    }
}
