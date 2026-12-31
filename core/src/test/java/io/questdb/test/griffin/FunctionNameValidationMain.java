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


package io.questdb.test.griffin;

import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;

/**
 * Validates the names and name characters a function may not take, one line each, see
 * {@link FunctionFactoryDescriptorTest#testControlSymbolsAndQuotesAreInvalidFunctionNames()}. Run as a main, it
 * validates them before any other QuestDB class initialized, as a function cache built before any SQL parser does.
 */
public final class FunctionNameValidationMain {
    static final char[] INVALID_CHARS = {' ', '"', '\''};
    static final String[] INVALID_NAMES = {";", ")", ",", "/*", "/*+", "*/", "--", "[", "]"};

    private FunctionNameValidationMain() {
    }

    public static void main(String[] args) {
        System.out.print(validateInvalidNames());
    }

    static String validateInvalidNames() {
        final StringBuilder sink = new StringBuilder();
        for (String name : INVALID_NAMES) {
            validate(name + "(I)", sink);
        }
        for (char c : INVALID_CHARS) {
            validate("a" + c + "b(I)", sink);
        }
        return sink.toString();
    }

    private static void validate(String signature, StringBuilder sink) {
        try {
            FunctionFactoryDescriptor.validateSignatureAndGetNameSeparator(signature);
            sink.append("accepted: ").append(signature);
        } catch (SqlException e) {
            sink.append(e.getPosition()).append(": ").append(e.getFlyweightMessage());
        }
        sink.append('\n');
    }
}
