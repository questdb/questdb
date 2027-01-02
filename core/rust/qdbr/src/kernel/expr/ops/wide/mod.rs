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

//! The wide types and what they stand for: UUID, LONG128 and LONG256, IPv4
//! and its networks, GEOHASH, and the places and prices of the geographic and
//! the financial functions.
//!
//! Every value has a fixed
//! width, and a formula computes 8 rows at once: see
//! [`blocks`](crate::kernel::expr::ops::blocks) for the types wider than a
//! lane.
//!
//! The types differ in what NULL is:
//! - UUID and LONG128: both words the LONG NULL; LONG256: all four;
//! - IPv4: the address 0.0.0.0;
//! - GEOHASH: -1, in the storage of the type.
//!
//! [`text`] holds the reading and writing of texts that the conversions share.
//! Every submodule with a `FAMILY` is a family of its own.

pub(super) mod cast;
pub(super) mod finance;
pub(super) mod geohash;
pub(super) mod network;
pub(super) mod place;
pub(super) mod words;

mod text;
