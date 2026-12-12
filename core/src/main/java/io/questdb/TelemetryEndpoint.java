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

package io.questdb;

import org.jetbrains.annotations.NotNull;

import java.util.Locale;

/**
 * The collector URL that the server sends telemetry to: an http:// or https:// scheme, a host name
 * or IPv4 address, an optional port and an optional base path. Userinfo, IPv6 literals, queries
 * and fragments are rejected, because the HTTP client cannot use them.
 */
public final class TelemetryEndpoint {
    private static final String ERROR_PREFIX = "invalid telemetry.send.endpoint: ";
    private final String basePath;
    private final String host;
    private final boolean isHttps;
    private final int port;

    private TelemetryEndpoint(boolean isHttps, String host, int port, String basePath) {
        this.isHttps = isHttps;
        this.host = host;
        this.port = port;
        this.basePath = basePath;
    }

    public static TelemetryEndpoint parse(@NotNull String url) throws ServerConfigurationException {
        final int len = url.length();
        if (len == 0) {
            throw invalidUrl("empty URL");
        }
        for (int i = 0; i < len; i++) {
            final char c = url.charAt(i);
            // rejects control characters, whitespace and non-ASCII, which also rules out header injection
            if (c <= 0x20 || c >= 0x7F) {
                throw invalidUrl("URL must contain only printable ASCII characters");
            }
            if (c == '?' || c == '#' || c == '\\') {
                throw invalidUrl("query, fragment and backslash are not supported");
            }
        }

        final boolean isHttps;
        final int authorityStart;
        final int defaultPort;
        if (startsWithIgnoreCaseAscii(url, "https://")) {
            isHttps = true;
            authorityStart = 8;
            defaultPort = 443;
        } else if (startsWithIgnoreCaseAscii(url, "http://")) {
            isHttps = false;
            authorityStart = 7;
            defaultPort = 80;
        } else {
            throw invalidUrl("unsupported or missing scheme, expected http:// or https://");
        }

        final int pathStart = url.indexOf('/', authorityStart);
        final int authorityEnd = pathStart == -1 ? len : pathStart;
        if (authorityEnd == authorityStart) {
            throw invalidUrl("missing host");
        }

        int colonIdx = -1;
        for (int i = authorityStart; i < authorityEnd; i++) {
            final char c = url.charAt(i);
            if (c == '@') {
                throw invalidUrl("userinfo is not supported");
            }
            if (c == '[' || c == ']') {
                throw invalidUrl("IPv6 addresses are not supported");
            }
            if (c == ':' && colonIdx == -1) {
                colonIdx = i;
            }
        }

        final int hostEnd = colonIdx == -1 ? authorityEnd : colonIdx;
        if (hostEnd == authorityStart) {
            throw invalidUrl("missing host");
        }

        int port = defaultPort;
        if (colonIdx != -1) {
            if (colonIdx + 1 >= authorityEnd) {
                throw invalidUrl("empty port");
            }
            if (url.charAt(colonIdx + 1) == '0') {
                throw invalidUrl("invalid port");
            }
            port = 0;
            for (int i = colonIdx + 1; i < authorityEnd; i++) {
                final char c = url.charAt(i);
                if (c < '0' || c > '9') {
                    throw invalidUrl("invalid port");
                }
                port = port * 10 + (c - '0');
                if (port > 65_535) {
                    throw invalidUrl("port out of range (1..65535)");
                }
            }
        }

        boolean hasAlphaNum = false;
        int labelStart = authorityStart;
        for (int i = authorityStart; i <= hostEnd; i++) {
            if (i == hostEnd || url.charAt(i) == '.') {
                // an empty label also rejects a trailing dot, which TLS SNI does not allow (RFC 6066, section 3)
                if (i == labelStart || url.charAt(labelStart) == '-' || url.charAt(i - 1) == '-') {
                    throw invalidUrl("invalid host");
                }
                labelStart = i + 1;
                continue;
            }
            final char c = url.charAt(i);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
                hasAlphaNum = true;
            } else if (c != '-' && c != '_') {
                throw invalidUrl("invalid host");
            }
        }
        if (!hasAlphaNum) {
            throw invalidUrl("invalid host");
        }

        String basePath = "";
        if (pathStart != -1) {
            int pathEnd = len;
            while (pathEnd > pathStart && url.charAt(pathEnd - 1) == '/') {
                pathEnd--;
            }
            for (int i = pathStart; i < pathEnd - 1; i++) {
                if (url.charAt(i) == '/' && url.charAt(i + 1) == '/') {
                    throw invalidUrl("empty path segment in base path");
                }
            }
            basePath = url.substring(pathStart, pathEnd);
        }

        return new TelemetryEndpoint(
                isHttps,
                url.substring(authorityStart, hostEnd).toLowerCase(Locale.ROOT),
                port,
                basePath
        );
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof TelemetryEndpoint that
                && isHttps == that.isHttps
                && port == that.port
                && host.equals(that.host)
                && basePath.equals(that.basePath);
    }

    /**
     * Returns "" or a path that starts with '/' and never ends with '/'.
     */
    public @NotNull String getBasePath() {
        return basePath;
    }

    public @NotNull String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    @Override
    public int hashCode() {
        int result = Boolean.hashCode(isHttps);
        result = 31 * result + host.hashCode();
        result = 31 * result + port;
        return 31 * result + basePath.hashCode();
    }

    public boolean isHttps() {
        return isHttps;
    }

    @Override
    public String toString() {
        return (isHttps ? "https://" : "http://") + host + ':' + port + basePath;
    }

    private static ServerConfigurationException invalidUrl(String reason) {
        return new ServerConfigurationException(ERROR_PREFIX + reason);
    }

    private static boolean startsWithIgnoreCaseAscii(String s, String lowerCasePrefix) {
        final int n = lowerCasePrefix.length();
        if (s.length() < n) {
            return false;
        }
        for (int i = 0; i < n; i++) {
            if (Character.toLowerCase(s.charAt(i)) != lowerCasePrefix.charAt(i)) {
                return false;
            }
        }
        return true;
    }
}
