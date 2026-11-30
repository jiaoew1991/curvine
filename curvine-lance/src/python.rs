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

use curvine_error::FsError;
use curvine_runtime::runtime::RpcRuntime;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyIOError, PyValueError};
use pyo3::prelude::*;

use crate::{cluster_conf, Client, ReadRequest};

fn io_error(e: FsError) -> PyErr {
    PyIOError::new_err(e.to_string())
}

/// The writable bytes of a Python buffer. The `PyBuffer` it came from stays alive on the caller's
/// stack for as long as the pointer is used, so the memory cannot move or be released meanwhile.
struct Target {
    ptr: *mut u8,
    len: usize,
}

// SAFETY: each target is written by exactly one read while its exporting buffer is held.
unsafe impl Send for Target {}

fn writable(buffer: &Bound<'_, PyAny>) -> PyResult<PyBuffer<u8>> {
    let buffer = PyBuffer::<u8>::get(buffer)?;
    if buffer.readonly() || !buffer.is_c_contiguous() {
        return Err(PyValueError::new_err(
            "the buffer must be writable and C-contiguous",
        ));
    }
    Ok(buffer)
}

fn target(buffer: &PyBuffer<u8>) -> Target {
    Target {
        ptr: buffer.buf_ptr() as *mut u8,
        len: buffer.len_bytes(),
    }
}

#[pyclass(name = "Client", module = "curvine_lance", frozen)]
struct PyClient {
    inner: Client,
}

#[pymethods]
impl PyClient {
    /// `options` are `curvine.conf.path` or `curvine.master_addrs`; without either the client
    /// reads the file the `CURVINE_CONF_FILE` environment variable names.
    #[new]
    #[pyo3(signature = (options = None))]
    fn new(options: Option<HashMap<String, String>>) -> PyResult<Self> {
        let conf = cluster_conf(&options.unwrap_or_default()).map_err(io_error)?;
        Ok(Self {
            inner: Client::new(conf).map_err(io_error)?,
        })
    }

    /// Fills `buffer` with the bytes of `path` from `offset`, without the GIL.
    fn read_into(
        &self,
        py: Python<'_>,
        path: &str,
        offset: u64,
        buffer: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.read_all(py, vec![(path.to_owned(), offset, buffer.clone())], 1)
    }

    /// Serves `(path, offset, buffer)` requests with at most `in_flight` reads at once, without the
    /// GIL. The buffers must not overlap.
    #[pyo3(signature = (requests, in_flight = 64))]
    fn read_all(
        &self,
        py: Python<'_>,
        requests: Vec<(String, u64, Bound<'_, PyAny>)>,
        in_flight: usize,
    ) -> PyResult<()> {
        let buffers = requests
            .iter()
            .map(|(_, _, buffer)| writable(buffer))
            .collect::<PyResult<Vec<_>>>()?;
        let targets: Vec<(&str, u64, Target)> = requests
            .iter()
            .zip(&buffers)
            .map(|((path, offset, _), buffer)| (path.as_str(), *offset, target(buffer)))
            .collect();
        let client = &self.inner;
        py.allow_threads(move || {
            let requests = targets
                .into_iter()
                .map(|(path, offset, target)| ReadRequest {
                    path,
                    offset,
                    // SAFETY: see `Target`; the buffers do not overlap.
                    buf: unsafe { std::slice::from_raw_parts_mut(target.ptr, target.len) },
                })
                .collect();
            client
                .runtime()
                .block_on(client.read_all(requests, in_flight))
        })
        .map_err(io_error)
    }
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyClient>()
}
