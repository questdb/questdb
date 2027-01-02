/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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
//! The order of rows across batches: a number that rises with the rows of the whole input,
//! whoever reads them.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};

/// The tokens of the rows of a batch, which order the rows of the whole input.
#[derive(Copy, Clone, Debug)]
pub enum Tokens<'a> {
    /// The row `i` has the token `base + i`.
    From(u64),
    /// The row `i` has the token `base - i`: the rows arrive in the reverse of their order.
    Down(u64),
    /// One token per row.
    Each(&'a [u64]),
}

impl<'a> Tokens<'a> {
    /// The tokens of `rows` rows as a list, which `memory` holds if the batch has none.
    pub fn list(self, rows: usize, memory: &'a mut AcVec<u64>) -> KernelResult<&'a [u64]> {
        match self {
            Tokens::Each(tokens) => tokens.get(..rows).ok_or_else(|| {
                KernelError::invalid(format!("{} order tokens for {rows} rows", tokens.len()))
            }),
            Tokens::From(base) => {
                if rows > 0 && base.checked_add(rows as u64 - 1).is_none() {
                    return Err(KernelError::invalid("order token range overflows"));
                }
                memory.clear();
                memory.extend((0..rows as u64).map(|row| base + row))?;
                Ok(memory)
            }
            Tokens::Down(base) => {
                if rows > 0 && base < (rows as u64 - 1) {
                    return Err(KernelError::invalid("order token range underflows"));
                }
                memory.clear();
                memory.extend((0..rows as u64).map(|row| base - row))?;
                Ok(memory)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn from_and_down_check_overflow_and_underflow() {
        let tas = TestAllocatorState::new();
        let mut mem = AcVec::new_in(tas.allocator());

        // From near u64::MAX.
        assert_eq!(
            Tokens::From(u64::MAX).list(0, &mut mem).unwrap(),
            &[] as &[u64]
        );
        assert_eq!(
            Tokens::From(u64::MAX).list(1, &mut mem).unwrap(),
            &[u64::MAX]
        );
        assert!(Tokens::From(u64::MAX).list(2, &mut mem).is_err());
        assert_eq!(
            Tokens::From(u64::MAX - 1).list(2, &mut mem).unwrap(),
            &[u64::MAX - 1, u64::MAX]
        );
        assert!(Tokens::From(u64::MAX - 1).list(3, &mut mem).is_err());

        // Down near 0.
        assert_eq!(Tokens::Down(0).list(0, &mut mem).unwrap(), &[] as &[u64]);
        assert_eq!(Tokens::Down(0).list(1, &mut mem).unwrap(), &[0]);
        assert!(Tokens::Down(0).list(2, &mut mem).is_err());
        assert_eq!(Tokens::Down(1).list(2, &mut mem).unwrap(), &[1, 0]);
        assert!(Tokens::Down(1).list(3, &mut mem).is_err());
    }
}
