# colonnade-functions

Vectorized SQL scalar, nested, Variant, and observability function pack plus streaming approximate sketches for Colonnade—the Crystal equivalent of Apache DataFusion's `datafusion-functions`, `datafusion-functions-nested`, and `datafusion-functions-aggregate` crates.

## Features

- **Binary Variant SQL UDFs (`arrow-variant`):** 9 vectorized semi-structured Variant functions (`src/colonnade/functions/variant.cr`): `to_variant(json_str)`, `variant_get(v, path)`, `variant_get_str(v, path)`, `variant_get_int(v, path)`, `variant_get_float(v, path)`, `variant_get_bool(v, path)`, `variant_type(v [, path])`, `variant_to_json(v)`, and `is_variant_null(v [, path])`.
- **Zero-DOM JSON functions:** Fast streaming UTF-8 byte navigation for `json_get`, `json_get_str`, `json_get_int`, `json_get_float`, `json_get_bool`, `json_length`, and `json_keys` (plus SQL `->` / `->>` operator backing).
- **String & regex functions:** Vectorized `lower`, `upper`, `length`, `trim`, `ltrim`, `rtrim`, `substr`, `concat`, `replace`, `split_part`, `starts_with`, `ends_with`, `regexp_match`, and ReDoS-guarded `safe_regexp_match` directly over `Arrow::Utf8ViewArray`.
- **Date/time, math & crypto/hashing:** `date_trunc`, `date_bin`, `extract`, `to_timestamp`, `now`, trigonometric/logarithmic/rounding math UDFs, `sha256`, `md5`, and `xxhash64`.
- **Nested & observability time-series functions:** Array/list/struct/map helpers (`nested_functions.cr`) and Prometheus/OpenTelemetry time-series UDFs (`rate`, `irate`, `increase`, `delta`, `histogram_quantile`, `exp_histogram_quantile`, `time_bucket_gapfill` with `GapfillStrategy::Null | Zero | Locf`).
- **Streaming approximate sketches & one-call registration:** Standalone `HyperLogLog` (Ertl 2017 estimator) and merging-centroid `TDigest` (`TDigest::Centroid`) alongside `Session#register_builtin_functions` to register the entire SQL UDF pack in one call.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  colonnade-functions:
    github: colonnade-cr/functions
    branch: main
```

**Native prerequisites:** `libssl-dev` (for cryptographic hash functions via OpenSSL), plus `colonnade-engine` prerequisites (`libzstd-dev`, `pkg-config`, and Rust toolchain for `arrow-vortex`).

## Quick Example

```crystal
require "colonnade-functions"

session = Colonnade::Session.new
session.register_builtin_functions

sql = <<-SQL
  SELECT
    UPPER('colonnade') AS name,
    SHA256('hello') AS digest,
    variant_get_int(to_variant('{"user":{"score":42}}'), '$.user.score') AS score
SQL

batches = session.collect(session.sql(sql))
puts "Computed #{batches.sum(&.row_count)} row(s)"
batches.each(&.release)
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT — see [LICENSE](LICENSE).
