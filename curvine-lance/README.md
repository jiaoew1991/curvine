# curvine-lance

`curvine-lance` reads Lance tables stored in Curvine from inside the reading process, without
FUSE or the CSI driver. A training data loader that already knows which byte ranges it needs (for
example from the blob descriptors of a Lance table) reads them straight into buffers it owns, such
as shared-memory tensor storages.

Reads go through Curvine's unified file system, the same path FUSE reads take: a cached file is
read from Curvine workers, and an uncached file under a UFS mount is read from the UFS while an
asynchronous cache load is requested for mounts with `auto_cache`.

## Configuration

The client takes the same options as `curvine-lancedb`, in this order of precedence:

| Option | Meaning |
|---|---|
| `curvine.conf.path` | A Curvine client configuration file. |
| `curvine.master_addrs` | Master `host:port` addresses, comma separated; other client settings keep their defaults. |
| environment `CURVINE_CONF_FILE` | A Curvine client configuration file, when neither option is given. |

## Python

```python
import curvine_lance

client = curvine_lance.Client({"curvine.master_addrs": "master-0:8995,master-1:8995,master-2:8995"})

buffer = bytearray(8 << 20)
client.read_into("/data/s3/bucket/table.lance/data/blob.lance", 4096, buffer)

# Several ranges at once, at most 64 in flight; the GIL is released while they are read.
client.read_all([(path, offset, memoryview(buffer)) for path, offset, buffer in requests], in_flight=64)
```

A buffer is any writable, C-contiguous object that exports the buffer protocol (`bytearray`,
`memoryview`, a NumPy array, the storage of a CPU tensor). A range past the end of the file raises
`OSError`; unlike `pread`, a read never returns fewer bytes than asked for.

Build a wheel (Python 3.11 or newer; the buffer protocol joined the limited API in 3.11):

```bash
cd curvine-lance
maturin build --release
```

## Benchmark

`examples/range_bench.rs` reads a list of byte ranges with a fixed number in flight, through this
client or by `pread` from a local directory, and prints throughput and latency percentiles:

```bash
cargo run --release -p curvine-lance --example range_bench -- curvine /data/s3/bucket/table.lance ranges.tsv 128 master-0:8995
cargo run --release -p curvine-lance --example range_bench -- local /mnt/lustre/table.lance ranges.tsv 128
```
