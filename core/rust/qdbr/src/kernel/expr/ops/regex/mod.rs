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

//! MATCH, NOT_MATCH and REGEXP_REPLACE,
//! with the regular expressions of `java.util.regex`.
//!
//! A pattern is text that users wrote for Java's engine, so [`syntax`] reads
//! it as `Pattern` does, into a tree. Two engines run the tree. The backtracking
//! [`machine`] runs every pattern as Java does. The automatons of the crate
//! `regex-automata` ([`automaton`]) run the patterns that need no backtracking,
//! in time linear in the text. [`matcher`] picks one for each text: a test
//! starts with the automaton, and a replacement, which needs the places of the
//! groups, with the machine, until a text takes it too many steps. The machine has a short
//! way through the patterns that need no stack ([`direct`]). Both read the runs of a pattern
//! a vector at a time ([`scan`]).
//!
//! The pattern compiles once, see [`crate::kernel::expr::prepared`]. What that
//! allocates comes from the standard library's allocator, and counts to the
//! memory of the query.

pub(super) mod predicate;
pub(super) mod replace;

pub(crate) mod syntax;

mod automaton;
mod blocks;
mod direct;
mod grapheme;
mod machine;
pub(crate) mod matcher;
mod program;
pub(in crate::kernel::expr) mod scan;
mod set;
#[cfg(test)]
mod tests;
pub(in crate::kernel::expr) mod text;
pub mod unicode;

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::regex::matcher::{Subject, MAX_STEPS};
use crate::kernel::expr::ops::regex::syntax::{Names, ParseError, SyntaxError, Tree};
use crate::kernel::expr::prepared::SetupCx;
use crate::kernel::expr::registry::Args;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};

type Unit16 = <Utf16 as Encoding>::Unit;

/// The type in which a value of `ty` is read: a VARCHAR as it is, and any other
/// text as a STRING.
fn own_encoding(ty: SqlType) -> SqlType {
    if ty.tag() == tag::VARCHAR {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    }
}

/// An encoding in which a value is read.
trait SubjectEncoding: Encoding {
    fn subject(text: &[Self::Unit], is_ascii: bool) -> Subject<'_>;
}

impl SubjectEncoding for Utf8 {
    #[inline(always)]
    fn subject(text: &[u8], is_ascii: bool) -> Subject<'_> {
        Subject::Utf8(text, is_ascii)
    }
}

impl SubjectEncoding for Utf16 {
    #[inline(always)]
    fn subject(text: &[Unit16], is_ascii: bool) -> Subject<'_> {
        Subject::Utf16(text, is_ascii)
    }
}

/// The STRING that is argument `index` of the setup, or `None` when it is NULL.
fn setup_text<'a>(args: &Args<'a>, index: usize) -> KernelResult<Option<&'a [Unit16]>> {
    let view = args.get(index)?.first::<View>()?;
    // SAFETY: the preparation evaluated the argument, which the program
    // converted to STRING.
    Ok((!view.is_null()).then(|| unsafe { view.units::<Utf16>() }))
}

/// Parses `pattern`, which is at `position` in the query.
fn compile(cx: &SetupCx, pattern: &[Unit16], position: i64) -> Result<Tree, Fault> {
    let none = Names::new();
    match matcher::compile(pattern, cx.services.names.unwrap_or(&none)) {
        Ok(tree) => Ok(tree),
        Err(ParseError::Name(name)) => {
            let mut units = AcVec::new_in(cx.allocator.clone());
            for ch in name {
                // a surrogate that stands alone is a unit of its own
                match char::from_u32(ch) {
                    Some(ch) => units.extend(
                        ch.encode_utf16(&mut [0; 2])
                            .iter()
                            .copied()
                            .map(u16::to_le_bytes),
                    )?,
                    None => units.push((ch as u16).to_le_bytes())?,
                }
            }
            let error = RowError::new(ErrorKind::RegexName, []);
            Err(cx.with_copy(error, units.as_flattened())?.into())
        }
        Err(ParseError::Syntax(SyntaxError { description, index })) => {
            let mut text = AcVec::new_in(cx.allocator.clone());
            text.extend(description.encode_utf16().map(u16::to_le_bytes))?;
            let args = [position, index, text.len() as i64];
            text.extend_from_slice(pattern)?;
            let error = RowError::new(ErrorKind::RegexSyntax, args);
            Err(cx.with_copy(error, text.as_flattened())?.into())
        }
    }
}

/// The error of a row that ran out of steps.
fn out_of_steps() -> RowError {
    RowError::new(ErrorKind::RegexSteps, [MAX_STEPS as i64])
}
