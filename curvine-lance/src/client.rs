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

use std::sync::Arc;

use curvine_client::unified::UnifiedFileSystem;
use curvine_config::ClusterConf;
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{FileSystem, Path, Reader};
use curvine_runtime::runtime::Runtime;
use futures::future::BoxFuture;
use futures::{stream, StreamExt, TryStreamExt};

/// A Curvine client of the reading process. Reads go through the unified file system, as FUSE reads
/// do: a cached file is read from Curvine, an uncached file of a mount from its UFS.
pub struct Client {
    fs: UnifiedFileSystem,
}

/// One positional read: `buf.len()` bytes of `path` from `offset`.
pub struct ReadRequest<'a> {
    pub path: &'a str,
    pub offset: u64,
    pub buf: &'a mut [u8],
}

impl Client {
    pub fn new(conf: ClusterConf) -> FsResult<Self> {
        let rt = Arc::new(conf.client_rpc_conf().create_runtime());
        Ok(Self {
            fs: UnifiedFileSystem::with_rt(conf, rt)?,
        })
    }

    /// The runtime the client's I/O runs on, for callers outside an async context.
    pub fn runtime(&self) -> Arc<Runtime> {
        self.fs.cv().clone_runtime()
    }

    /// Fills `buf` with the bytes of `path` from `offset`. Unlike `pread`, a range past the end of
    /// the file is an error rather than a short count. Boxed: the unified reader's futures nest too
    /// deep for callers' own async blocks to lay out under the default recursion limit.
    pub fn read_into<'a>(
        &'a self,
        path: &'a str,
        offset: u64,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, FsResult<()>> {
        Box::pin(async move {
            let mut reader = self.fs.open(&Path::from_str(path)?).await?;
            let end = offset + buf.len() as u64;
            if end > reader.len() as u64 {
                return Err(FsError::common(format!(
                    "{path}: range {offset}..{end} is past the end of the file, {} bytes",
                    reader.len()
                )));
            }
            reader.seek(offset as i64).await?;
            let read = reader.read_full(buf).await?;
            reader.complete().await?;
            if read != buf.len() {
                return Err(FsError::common(format!(
                    "{path}: read {read} of the {} bytes from {offset}",
                    buf.len()
                )));
            }
            Ok(())
        })
    }

    /// Serves `requests` with at most `in_flight` reads at once; the first failure ends the batch.
    pub async fn read_all(&self, requests: Vec<ReadRequest<'_>>, in_flight: usize) -> FsResult<()> {
        stream::iter(requests)
            .map(|request| self.read_into(request.path, request.offset, request.buf))
            .buffer_unordered(in_flight.max(1))
            .try_collect()
            .await
    }
}
