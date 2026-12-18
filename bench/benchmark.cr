require "json"
require "../src/querious-functions"

module BenchHarness
  record Result,
    name : String,
    iterations : Int32,
    min_ms : Float64,
    median_ms : Float64,
    p95_ms : Float64,
    ops_per_sec : Float64,
    items_per_sec : Float64,
    unit : String

  def self.run(
    name : String,
    items_per_iter : Int64,
    unit : String,
    warmup : Int32 = 2,
    iterations : Int32 = 10,
    reps : Int32 = 1,
    &block : -> Int64
  ) : Result
    sink = 0_i64
    warmup.times do
      reps.times { sink &+= yield }
    end

    samples = Array(Float64).new(iterations)
    iterations.times do
      t0 = Time.instant
      reps.times { sink &+= yield }
      elapsed_ms = (Time.instant - t0).total_milliseconds / reps.to_f64
      samples << elapsed_ms
    end

    raise "unreachable" if sink == Int64::MIN

    sorted = samples.sort
    n = sorted.size
    min_ms = sorted.first
    median_ms = n.odd? ? sorted[n // 2] : (sorted[n // 2 - 1] + sorted[n // 2]) / 2.0
    p95_idx = Math.min(n - 1, ((0.95 * n).ceil.to_i - 1).clamp(0, n - 1))
    p95_ms = sorted[p95_idx]
    ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
    items_per_sec = items_per_iter.to_f64 * ops_per_sec

    Result.new(name, iterations, min_ms, median_ms, p95_ms, ops_per_sec, items_per_sec, unit)
  end

  private def self.round_ms(v : Float64) : Float64
    v < 0.1 ? v.round(6) : v.round(4)
  end

  def self.emit(shard : String, results : Array(Result), json_mode : Bool) : Nil
    if json_mode
      JSON.build(STDOUT) do |json|
        json.object do
          json.field "shard", shard
          json.field "benchmarks" do
            json.array do
              results.each do |r|
                json.object do
                  json.field "name", r.name
                  json.field "iterations", r.iterations
                  json.field "min_ms", round_ms(r.min_ms)
                  json.field "median_ms", round_ms(r.median_ms)
                  json.field "p95_ms", round_ms(r.p95_ms)
                  json.field "ops_per_sec", r.ops_per_sec.round(2)
                  json.field "items_per_sec", r.items_per_sec.round(2)
                  json.field "unit", r.unit
                end
              end
            end
          end
        end
      end
      STDOUT.puts
    else
      puts "=== #{shard} ==="
      printf "%-30s %5s %10s %10s %10s %12s %16s\n",
        "Benchmark", "Iters", "Min (ms)", "Med (ms)", "P95 (ms)", "Ops/s", "Throughput"
      puts "-" * 99
      results.each do |r|
        printf "%-30s %5d %10.4f %10.4f %10.4f %12.1f %12.1f %s\n",
          r.name, r.iterations, r.min_ms, r.median_ms, r.p95_ms, r.ops_per_sec, r.items_per_sec, r.unit
      end
    end
  end
end

alias C = Querious::Columnar

json_mode = ARGV.includes?("--json")
results = [] of BenchHarness::Result
pool = C::MemoryPool.new

begin
  session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
  Querious::Functions.register_all(session)

  # ---------------------------------------------------------------------------
  # 1. rate_increase_50k: rate() + increase() over 50k counter points (500 series x 100 pts)
  # ---------------------------------------------------------------------------
  n_rate = 50_000
  num_series = 500
  pts_per_series = n_rate // num_series
  counter_schema = C::Schema.new([
    C::Field.new("series", C::DataType.utf8_view, nullable: false),
    C::Field.new("ts", C::DataType.timestamp, nullable: false),
    C::Field.new("val", C::DataType.float64, nullable: false),
  ])

  series_names = Array(String).new(n_rate)
  timestamps = Array(Int64).new(n_rate)
  values = Array(Float64).new(n_rate)

  base_ts = 1_700_000_000_000_000_000_i64
  step_ns = 15_000_000_000_i64 # 15s scrape interval
  num_series.times do |s|
    sname = "http_requests_total_svc_#{s}"
    acc = 100.0 + (s % 17).to_f64
    pts_per_series.times do |p|
      # Simulate occasional counter reset at step 50
      acc = (p == 50) ? 10.0 : acc + 25.0 + ((s + p) % 13).to_f64
      series_names << sname
      timestamps << (base_ts + p.to_i64 * step_ns)
      values << acc
    end
  end

  counter_batch = C::RecordBatch.new(counter_schema, [
    C::Utf8ViewArray.from_values(series_names, pool: pool).as(C::ColumnArray),
    C::Int64Array.from_values(timestamps, pool: pool, data_type: C::DataType.timestamp).as(C::ColumnArray),
    C::Float64Array.from_values(values, pool: pool).as(C::ColumnArray),
  ])
  counter_tbl = session.register_batches("counters", counter_schema, [counter_batch])

  # ---------------------------------------------------------------------------
  # 2. histogram_quantile_10k: histogram_quantile + safe_regexp_match over 10k rows
  # ---------------------------------------------------------------------------
  n_hist = 10_000
  hist_schema = C::Schema.new([
    C::Field.new("service", C::DataType.utf8_view, nullable: false),
    C::Field.new("bounds", C::DataType.list(C::DataType.float64), nullable: false),
    C::Field.new("counts", C::DataType.list(C::DataType.float64), nullable: false),
  ])

  bucket_bounds = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0]
  h_services = Array(String).new(n_hist) { |i| i.even? ? "svc-api-#{i % 200}" : "worker-batch-#{i % 200}" }
  h_bounds = Array(Array(Float64)).new(n_hist) { bucket_bounds }
  h_counts = Array(Array(Float64)).new(n_hist) do |i|
    base = (i % 10 + 1).to_f64
    [base * 5.0, base * 12.0, base * 25.0, base * 40.0, base * 35.0, base * 20.0, base * 10.0, base * 5.0, base * 2.0, base * 1.0, base * 0.5]
  end

  hist_batch = C::RecordBatch.new(hist_schema, [
    C::Utf8ViewArray.from_values(h_services, pool: pool).as(C::ColumnArray),
    C::ListArray.from_float64_lists(h_bounds, pool: pool).as(C::ColumnArray),
    C::ListArray.from_float64_lists(h_counts, pool: pool).as(C::ColumnArray),
  ])
  hist_tbl = session.register_batches("hist_events", hist_schema, [hist_batch])

  begin
    rate_sql = <<-SQL
      SELECT
        series,
        rate(ARRAY_AGG(val), ARRAY_AGG(ts)) AS req_rate,
        increase(ARRAY_AGG(val), ARRAY_AGG(ts)) AS req_inc
      FROM counters
      GROUP BY series
    SQL

    results << BenchHarness.run("rate_increase_50k", n_rate.to_i64, "rows/s", warmup: 2, iterations: 10) do
      out = session.collect(session.sql(rate_sql))
      begin
        out.sum(&.row_count).to_i64
      ensure
        out.each(&.release)
      end
    end

    hist_sql = <<-SQL
      SELECT
        histogram_quantile(0.95, bounds, counts) AS p95,
        safe_regexp_match(service, '^svc-[a-z]+-[0-9]+$') AS is_api
      FROM hist_events
    SQL

    results << BenchHarness.run("histogram_quantile_10k", n_hist.to_i64, "rows/s", warmup: 2, iterations: 10) do
      out = session.collect(session.sql(hist_sql))
      begin
        out.sum(&.row_count).to_i64
      ensure
        out.each(&.release)
      end
    end
  ensure
    hist_tbl.release
    counter_tbl.release
  end

  if pool.used_bytes != 0_i64 || pool.live_allocations != 0_i64
    raise "Memory leak detected in querious-functions benchmark: used_bytes=#{pool.used_bytes}, live_allocations=#{pool.live_allocations}"
  end
ensure
  pool.trim_cache
end

BenchHarness.emit("querious-functions", results, json_mode)
