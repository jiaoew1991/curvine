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

//! Positional-read throughput of a list of byte ranges, with a fixed number in flight, through the
//! in-process Curvine client or by `pread` from a local directory.
//!
//!     range_bench curvine <root> <ranges.tsv> <in flight> <curvine.master_addrs | client conf .toml>
//!     range_bench local   <root> <ranges.tsv> <in flight>
//!
//! Each line of the ranges file is `<path below root>\t<offset>\t<length>`. Prints one JSON line.

use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use curvine_lance::{cluster_conf, Client, CURVINE_CONF_FILE_KEY, CURVINE_MASTER_ADDRS_KEY};
use curvine_runtime::runtime::RpcRuntime;
use futures::{stream, StreamExt};

struct Range {
    path: String,
    offset: u64,
    length: usize,
}

fn read_ranges(list: &str) -> Vec<Range> {
    std::fs::read_to_string(list)
        .unwrap()
        .lines()
        .map(|line| {
            let mut fields = line.split('\t');
            let mut next = || fields.next().unwrap();
            Range {
                path: next().to_owned(),
                offset: next().parse().unwrap(),
                length: next().parse().unwrap(),
            }
        })
        .collect()
}

fn peak_rss_mb() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|kb| kb.split_whitespace().next()?.parse::<u64>().ok())
        .map_or(0, |kb| kb / 1024)
}

/// Seconds each range took, in completion order.
async fn time_reads<'a, F, Fut>(ranges: &'a [Range], in_flight: usize, read: F) -> Vec<f64>
where
    F: Fn(&'a Range) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    stream::iter(ranges)
        .map(|range| {
            let asked = Instant::now();
            let done = read(range);
            async move {
                done.await;
                asked.elapsed().as_secs_f64()
            }
        })
        .buffer_unordered(in_flight)
        .collect()
        .await
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (backend, root, in_flight) = (
        args[1].as_str(),
        args[2].trim_end_matches('/'),
        args[4].parse::<usize>().unwrap(),
    );
    let ranges = read_ranges(&args[3]);
    let begin = Instant::now();
    let mut seconds = match backend {
        "curvine" => {
            let key = if args[5].ends_with(".toml") {
                CURVINE_CONF_FILE_KEY
            } else {
                CURVINE_MASTER_ADDRS_KEY
            };
            let options = HashMap::from([(key.to_owned(), args[5].clone())]);
            let client = Client::new(cluster_conf(&options).unwrap()).unwrap();
            let rt = client.runtime();
            rt.block_on(time_reads(&ranges, in_flight, |range| {
                let client = &client;
                async move {
                    let mut buf = vec![0u8; range.length];
                    let path = format!("{root}/{}", range.path);
                    client
                        .read_into(&path, range.offset, &mut buf)
                        .await
                        .unwrap();
                }
            }))
        }
        "local" => {
            let files: Mutex<HashMap<String, Arc<File>>> = Mutex::new(HashMap::new());
            let rt = tokio::runtime::Builder::new_multi_thread()
                .max_blocking_threads(in_flight)
                .build()
                .unwrap();
            rt.block_on(time_reads(&ranges, in_flight, |range| {
                let file = files
                    .lock()
                    .unwrap()
                    .entry(range.path.clone())
                    .or_insert_with(|| {
                        Arc::new(File::open(format!("{root}/{}", range.path)).unwrap())
                    })
                    .clone();
                let (offset, length) = (range.offset, range.length);
                async move {
                    tokio::task::spawn_blocking(move || {
                        let mut buf = vec![0u8; length];
                        file.read_exact_at(&mut buf, offset).unwrap();
                    })
                    .await
                    .unwrap()
                }
            }))
        }
        other => panic!("backend {other}: curvine or local"),
    };
    let wall = begin.elapsed().as_secs_f64();
    let bytes: usize = ranges.iter().map(|range| range.length).sum();
    seconds.sort_by(f64::total_cmp);
    let at = |q: f64| seconds[((seconds.len() - 1) as f64 * q) as usize];
    println!(
        "{{\"backend\":\"{backend}\",\"ranges\":{},\"bytes\":{bytes},\"in_flight\":{in_flight},\"wall_s\":{wall:.2},\
         \"gb_per_s\":{:.3},\"lat_p50_s\":{:.4},\"lat_p90_s\":{:.4},\"lat_p99_s\":{:.4},\"lat_max_s\":{:.4},\"peak_rss_mb\":{}}}",
        seconds.len(),
        bytes as f64 / wall / 1e9,
        at(0.5),
        at(0.9),
        at(0.99),
        at(1.0),
        peak_rss_mb()
    );
}
