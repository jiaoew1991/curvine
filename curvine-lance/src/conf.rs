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

use std::collections::HashMap;

use curvine_config::{ClusterConf, ConfigLoader};
use curvine_error::{FsError, FsResult};
use curvine_net::net::InetAddr;

/// Option naming a Curvine client configuration file; it wins over every other source.
pub const CURVINE_CONF_FILE_KEY: &str = "curvine.conf.path";
/// Option listing master `host:port` addresses, comma separated; the rest of the client
/// configuration keeps its defaults.
pub const CURVINE_MASTER_ADDRS_KEY: &str = "curvine.master_addrs";

/// The cluster configuration `options` select: the file of `curvine.conf.path`, else the masters of
/// `curvine.master_addrs`, else the file the `CURVINE_CONF_FILE` environment variable names.
pub fn cluster_conf(options: &HashMap<String, String>) -> FsResult<ClusterConf> {
    if let Some(path) = options.get(CURVINE_CONF_FILE_KEY) {
        return load(path);
    }
    if let Some(addrs) = options.get(CURVINE_MASTER_ADDRS_KEY) {
        return from_master_addrs(addrs);
    }
    match ConfigLoader::discover_configured(None) {
        Some(path) => load(&path.as_str()),
        None => Err(FsError::common(format!(
            "no Curvine configuration: set `{CURVINE_CONF_FILE_KEY}`, `{CURVINE_MASTER_ADDRS_KEY}` \
             or the environment variable `{}`",
            ClusterConf::ENV_CONF_FILE
        ))),
    }
}

fn load(path: &str) -> FsResult<ClusterConf> {
    ClusterConf::from(path)
        .map_err(|e| FsError::common(format!("Curvine configuration {path}: {e}")))
}

fn from_master_addrs(addrs: &str) -> FsResult<ClusterConf> {
    let addrs = addrs
        .split(',')
        .map(str::trim)
        .filter(|addr| !addr.is_empty())
        .map(|addr| {
            InetAddr::from_str(addr).map_err(|e| {
                FsError::common(format!(
                    "`{CURVINE_MASTER_ADDRS_KEY}` entry `{addr}` is not host:port: {e}"
                ))
            })
        })
        .collect::<FsResult<Vec<_>>>()?;
    if addrs.is_empty() {
        return Err(FsError::common(format!(
            "`{CURVINE_MASTER_ADDRS_KEY}` names no address"
        )));
    }
    let mut conf = ClusterConf::default();
    conf.client.master_addrs = addrs;
    conf.master
        .init()
        .map_err(|e| FsError::common(format!("Curvine master configuration: {e}")))?;
    conf.client
        .init()
        .map_err(|e| FsError::common(format!("Curvine client configuration: {e}")))?;
    Ok(conf)
}
