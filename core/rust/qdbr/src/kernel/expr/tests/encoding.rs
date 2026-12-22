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

//! BASE64, FROM_BASE64 and the digests in the engine: rows of every length in
//! one batch, every type of operand, selections and failures. Java's
//! differential test compares them with its own kernels.

use super::layouts::{read, utf16, Bytes, Column};
use super::text::{state_on, tiers};
use super::*;

fn hex(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// The digests of `values`, by `name`.
fn digest(name: &str, ty: SqlType, values: &[Bytes], tier: Tier) -> Vec<Option<String>> {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let value = w.column(0, ty);
    let root = w.call(name, SqlType::VARCHAR, &[value]);
    w.root(root);
    let mut s = state_on(&w, tier, &tas);
    let column = match ty {
        SqlType::VARCHAR => Column::varchar(values),
        SqlType::STRING => Column::strings(values),
        _ => Column::binary(values),
    };
    // SAFETY: the column outlives the evaluation.
    unsafe { s.evaluate(&[column.desc()], values.len()) }.unwrap();
    assert!(s.errors().is_empty());
    read(&s.outputs()[0], values.len())
        .iter()
        .map(|text| text.as_deref().map(hex))
        .collect()
}

#[test]
fn digests_match_the_published_ones() {
    // RFC 1321 A.5 and FIPS 180-4, the two-block messages included
    let texts: [&[u8]; 4] = [
        b"",
        b"abc",
        b"message digest",
        b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
    ];
    let values: Vec<Bytes> = [None]
        .into_iter()
        .chain(texts.map(|text| Some(text.to_vec())))
        .collect();
    for (name, digests) in [
        (
            "MD5",
            [
                "d41d8cd98f00b204e9800998ecf8427e",
                "900150983cd24fb0d6963f7d28e17f72",
                "f96b697d7cb7938d525a2f31aaf161d0",
                "8215ef0796a20bcaaae116d3876c664a",
            ],
        ),
        (
            "SHA1",
            [
                "da39a3ee5e6b4b0d3255bfef95601890afd80709",
                "a9993e364706816aba3e25717850c26c9cd0d89d",
                "c12252ceda8be8994d5fa0290a47231c1d16aae3",
                "84983e441c3bd26ebaae4aa1f95129e5e54670f1",
            ],
        ),
        (
            "SHA256",
            [
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
                "f7846f55cf23e14eebeab5b4e1550cad5b509e3348fbc4efa3a1413d393cb650",
                "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
            ],
        ),
    ] {
        let expected: Vec<Option<String>> = [None]
            .into_iter()
            .chain(digests.map(|digest| Some(digest.to_string())))
            .collect();
        for tier in tiers() {
            for ty in [SqlType::VARCHAR, SqlType::BINARY] {
                assert_eq!(digest(name, ty, &values, tier), expected, "{name} {ty}");
            }
            let units: Vec<Bytes> = values
                .iter()
                .map(|value| value.as_ref().map(|value| utf16(&hex(value))))
                .collect();
            assert_eq!(digest(name, SqlType::STRING, &units, tier), expected);
        }
    }
}

/// FIPS 180-4 has the digests of a million times `a`, which no vector of short
/// values reaches.
#[test]
fn a_long_value_keeps_its_lane() {
    let mut values: Vec<Bytes> = (0..40).map(|len| Some(vec![b'a'; len * 7])).collect();
    values.insert(3, Some(vec![b'a'; 1_000_000]));
    for (name, expected) in [
        ("MD5", "7707d6ae4e027c70eea2a935c2296f21"),
        ("SHA1", "34aa973cd4c4daa4f61eeb2bdbad27316534016f"),
        (
            "SHA256",
            "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0",
        ),
    ] {
        let tier = Tier::detect();
        let digests = digest(name, SqlType::BINARY, &values, tier);
        assert_eq!(digests[3].as_deref(), Some(expected));
        // the others are those of a batch of their own
        for (row, value) in values.iter().enumerate().filter(|(row, _)| *row != 3) {
            let alone = digest(name, SqlType::BINARY, std::slice::from_ref(value), tier);
            assert_eq!(alone[0], digests[row], "{name} {row}");
        }
    }
}

/// `BASE64(column, limit)` on a server that encodes at most 1,000 bytes.
fn base64(limit: impl FnOnce(&mut Writer) -> u16) -> Writer {
    let mut w = Writer::default();
    let value = w.column(0, SqlType::BINARY);
    let limit = limit(&mut w);
    let declared = [SqlType::BINARY, SqlType::INT].map(|ty| ty.code() as i64);
    let imms = [declared[0], declared[1], 1_000, 17];
    let root = w.instr("BASE64", 0, SqlType::STRING, &[value, limit], &imms);
    w.root(root);
    w
}

#[test]
fn base64_encodes_up_to_its_limits() {
    let tas = TestAllocatorState::new();
    let value: Vec<u8> = (0..3_000).map(|at| (at * 7) as u8).collect();
    let column = Column::binary(&[
        None,
        Some(Vec::new()),
        Some(b"Many hands make light work.".to_vec()),
        Some(value),
    ]);
    let mut s = state(&base64(|w| w.bind(0, SqlType::INT)), &tas);
    for (limit, text, len) in [
        (1, "TQ==", 4),
        (2, "TWE=", 4),
        (5, "TWFueSA=", 8),
        (i32::MAX, "TWFueSBoYW5kcyBtYWtlIGxpZ2h0IHdvcmsu", 1_336),
    ] {
        s.set_bind(0, Some(&limit.to_le_bytes())).unwrap();
        s.open().unwrap();
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&[column.desc()], 4) }.unwrap();
        let out = read(&s.outputs()[0], 4);
        assert_eq!(out[..3], [None, Some(Vec::new()), Some(utf16(text))]);
        assert_eq!(out[3].as_ref().unwrap().len(), 2 * len);
    }
    for limit in [0, -1, INT_NULL] {
        s.set_bind(0, Some(&limit.to_le_bytes())).unwrap();
        s.open().unwrap();
        assert_eq!(s.errors().len(), 1);
        assert_eq!(s.errors()[0].kind, ErrorKind::Base64Limit as u16);
        assert_eq!(s.errors()[0].a, 17);
    }
}

#[test]
fn from_base64_fails_on_what_is_no_base64() {
    let tas = TestAllocatorState::new();
    let long = "QUJD".repeat(20);
    let texts = [
        "",
        "====",
        "QUJD",
        "QUI",
        "QUI=",
        "QQ",
        "Q",
        "QUJDQ=",
        "QU D",
        "QUJ\u{20ac}",
        "\u{1f600}",
        // a letter without another one is the last thing Java looks at
        "!UJDQ",
        "QUJD!",
        &long,
        &format!("{long}?"),
    ];
    let abc = Some(b"ABC".to_vec());
    let expected: [Result<Bytes, (ErrorKind, i64)>; 15] = [
        Ok(Some(Vec::new())),
        Ok(Some(Vec::new())),
        Ok(abc.clone()),
        Ok(Some(b"AB".to_vec())),
        Ok(Some(b"AB".to_vec())),
        Ok(Some(b"A".to_vec())),
        Err((ErrorKind::Base64Length, 1)),
        Err((ErrorKind::Base64Length, 6)),
        Err((ErrorKind::Base64Character, b' ' as i64)),
        Err((ErrorKind::Base64Character, 0x20AC)),
        Err((ErrorKind::Base64Character, 0xD83D)),
        Err((ErrorKind::Base64Character, b'!' as i64)),
        Err((ErrorKind::Base64Length, 5)),
        Ok(Some(b"ABC".repeat(20))),
        Err((ErrorKind::Base64Length, 81)),
    ];
    for ty in [SqlType::VARCHAR, SqlType::STRING] {
        let mut w = Writer::default();
        let value = w.column(0, ty);
        let root = w.call("FROM_BASE64", SqlType::BINARY, &[value]);
        w.root(root);
        let mut column: Vec<Bytes> = texts
            .iter()
            .map(|text| {
                Some(match ty {
                    SqlType::VARCHAR => text.as_bytes().to_vec(),
                    _ => utf16(text),
                })
            })
            .collect();
        column.push(None);
        if ty == SqlType::VARCHAR {
            // no UTF-8, which Java reads as NULL
            column.push(Some(b"QUJ\xff".to_vec()));
        }
        let rows = column.len();
        let column = if ty == SqlType::VARCHAR {
            Column::varchar(&column)
        } else {
            Column::strings(&column)
        };
        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            // SAFETY: the column outlives the evaluation.
            unsafe { s.evaluate(&[column.desc()], rows) }.unwrap();
            let out = read(&s.outputs()[0], rows);
            let mut errors = s.errors().iter();
            for (row, expected) in expected.iter().enumerate() {
                match expected {
                    Ok(bytes) => assert_eq!(&out[row], bytes, "{ty} {}", texts[row]),
                    Err((kind, value)) => {
                        let error = errors.next().unwrap();
                        assert_eq!((error.row, error.kind), (row as u32, *kind as u16));
                        if *kind == ErrorKind::Base64Character {
                            assert_eq!(error.a, *value);
                            continue;
                        }
                        assert_eq!(error.b, *value);
                        // SAFETY: the error points at the text of the row.
                        let text = unsafe {
                            std::slice::from_raw_parts(error.a as *const u8, 2 * *value as usize)
                        };
                        assert_eq!(text, utf16(texts[row]));
                    }
                }
            }
            assert!(errors.next().is_none());
            assert!(out[expected.len()..].iter().all(Option::is_none));
        }
    }
}
