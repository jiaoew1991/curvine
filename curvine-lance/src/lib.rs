// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Lance reads from Curvine inside the reading process, without FUSE: a client that reads byte
//! ranges of Curvine files straight into buffers the caller owns.

// The unified file system's open and read futures nest deeper than the default limit allows.
#![recursion_limit = "256"]

mod client;
mod conf;
#[cfg(feature = "python-sdk")]
mod python;

pub use client::{Client, ReadRequest};
pub use conf::{cluster_conf, CURVINE_CONF_FILE_KEY, CURVINE_MASTER_ADDRS_KEY};
