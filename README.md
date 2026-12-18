# querious-functions

Vectorized SQL scalar function pack and streaming approximate sketches for Querious—the Crystal equivalent of Apache DataFusion's `datafusion-functions`, `datafusion-functions-nested`, and `datafusion-functions-aggregate` crates.

## Features

- **JSON & semi-structured functions:** Fast JSON extraction and traversal (`json_get`, `json_get_str`, `json_get_int`, `json_get_float`, `json_get_bool`, plus SQL `->` / `->>` operator backing).
- **String & regex functions:** Vectorized `lower`, `upper`, `length`, `trim`, `substr`, `concat`, `replace`, `split_part`, `starts_with`, `ends_with`, and pattern matching directly over `Utf8ViewArray`.
- **Date/time, math & crypto/hashing:** `date_trunc`, `date_bin`, `extract`, `now`, trigonometric/logarithmic/rounding math UDFs, `sha256`, `md5`, and `xxhash64`.
- **Nested & observability functions:** Array/struct/map helpers (`nested_functions.cr`) and observability/attribute extraction helpers (`observability.cr`).
- **One-call `Session` registration:** `Session#register_builtin_functions` registers the entire function pack (plus streaming `HyperLogLog` and `TDigest` sketch support) on any `Querious::Session`.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-functions:
    github: querious-cr/functions
    branch: main
```

**Native prerequisites:** `libssl-dev` (for cryptographic hash functions via OpenSSL).

## Quick Example

```crystal
require "querious-functions"

session = Querious::Session.new
session.register_builtin_functions

batches = session.collect(session.sql("SELECT UPPER('querious') AS name, SHA256('hello') AS digest"))
puts "Computed #{batches.sum(&.row_count)} row(s)"
batches.each(&.release)
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
