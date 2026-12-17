require "./spec_helper"

describe "Querious::Functions Observability Time-Series & Safe Regex" do
  it "computes rate, irate, increase, and delta with PromQL counter-reset detection (Crystal API + SQL UDF)" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      Querious::Functions.register_all(session)

      # Counter series with a reset between t=20s (val=100) and t=30s (val=25):
      # Expected increase: (100 - 50) + 25 + (75 - 25) = 50 + 25 + 50 = 125
      # Duration: 30s -> rate = 125 / 30.0
      # irate (last two points: 25 -> 75 over 10s) = 50 / 10.0 = 5.0
      # delta (gauge: 75 - 50) = 25.0
      ts = [10_000_000_000_i64, 20_000_000_000_i64, 30_000_000_000_i64, 40_000_000_000_i64]
      vals = [50.0, 100.0, 25.0, 75.0]

      Querious::Functions.prom_increase(vals, ts).not_nil!.should be_close(125.0, 1e-9)
      Querious::Functions.prom_rate(vals, ts).not_nil!.should be_close(125.0 / 30.0, 1e-9)
      Querious::Functions.prom_irate(vals, ts).not_nil!.should be_close(5.0, 1e-9)
      Querious::Functions.prom_delta(vals, ts).not_nil!.should be_close(25.0, 1e-9)

      # irate on immediate counter reset: 100 -> 25 over 10s => 25 / 10 = 2.5
      Querious::Functions.prom_irate([100.0, 25.0], [10_000_000_000_i64, 20_000_000_000_i64]).not_nil!.should be_close(2.5, 1e-9)

      # End-to-end SQL via ARRAY_AGG + rate/irate/increase/delta
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("series", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp, nullable: false),
        Querious::Columnar::Field.new("val", Querious::Columnar::DataType.float64, nullable: false),
      ])
      batch = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["http_req", "http_req", "http_req", "http_req"], pool: pool),
        Querious::Columnar::Int64Array.from_values(ts, pool: pool, data_type: Querious::Columnar::DataType.timestamp),
        Querious::Columnar::Float64Array.from_values(vals, pool: pool),
      ] of Querious::Columnar::ColumnArray)
      tbl = session.register_batches("counters", schema, [batch])
      begin
        res = session.collect(session.sql(<<-SQL))
          SELECT
            series,
            rate(ARRAY_AGG(val), ARRAY_AGG(ts)) AS r,
            irate(ARRAY_AGG(val), ARRAY_AGG(ts)) AS ir,
            increase(ARRAY_AGG(val), ARRAY_AGG(ts)) AS inc,
            delta(ARRAY_AGG(val), ARRAY_AGG(ts)) AS d
          FROM counters
          GROUP BY series
        SQL
        begin
          b = res[0]
          b["r"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(125.0 / 30.0, 1e-9)
          b["ir"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(5.0, 1e-9)
          b["inc"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(125.0, 1e-9)
          b["d"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(25.0, 1e-9)
        ensure
          res.each(&.release)
        end
      ensure
        tbl.release
      end
    end
  end

  it "computes explicit histogram_quantile and OTel exp_histogram_quantile (Crystal API + SQL UDF)" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      Querious::Functions.register_all(session)

      # Prometheus cumulative buckets: [0.1, 0.5, 1.0, +Inf] with counts [10, 30, 80, 100]
      # q = 0.5 -> rank = 50 -> inside (0.5, 1.0] (prev=30, curr=80, width=50): 0.5 + 0.5 * (20 / 50) = 0.7
      q50 = Querious::Functions.histogram_quantile(0.5, [0.1, 0.5, 1.0, Float64::INFINITY], [10.0, 30.0, 80.0, 100.0])
      q50.not_nil!.should be_close(0.7, 1e-9)

      # OTel explicit non-cumulative buckets: bounds [0.1, 0.5, 1.0], counts [10, 20, 50, 20] (same distribution!)
      q50_otel = Querious::Functions.histogram_quantile(0.5, [0.1, 0.5, 1.0], [10.0, 20.0, 50.0, 20.0])
      q50_otel.not_nil!.should be_close(0.7, 1e-9)

      # OTel ExponentialHistogram:
      # scale = 0 -> base = 2^(2^0) = 2.0
      # pos_offset = 0, pos_counts = [10, 10, 10]:
      #   bucket 0: [1, 2] (10), bucket 1: [2, 4] (10), bucket 2: [4, 8] (10); total = 30
      # q = 0.5 -> rank = 15 -> midpoint of bucket 1 [2, 4] => 3.0!
      eq50 = Querious::Functions.exp_histogram_quantile(0.5, 0, 0_i64, 0.0, 0, [10.0, 10.0, 10.0])
      eq50.not_nil!.should be_close(3.0, 1e-9)

      # With negative and zero buckets:
      # neg_offset = 0, neg_counts = [10] -> [-2, -1] (10)
      # zero_count = 10, zero_threshold = 0.0 -> 0.0 (10)
      # pos_offset = 0, pos_counts = [10] -> [1, 2] (10)
      # total = 30: q = 0.5 (rank 15) -> 0.0; q = 1/6 (rank 5) -> -1.5; q = 5/6 (rank 25) -> 1.5
      Querious::Functions.exp_histogram_quantile(0.5, 0, 10_i64, 0.0, 0, [10.0], 0, [10.0]).not_nil!.should be_close(0.0, 1e-9)
      Querious::Functions.exp_histogram_quantile(1.0 / 6.0, 0, 10_i64, 0.0, 0, [10.0], 0, [10.0]).not_nil!.should be_close(-1.5, 1e-9)
      Querious::Functions.exp_histogram_quantile(5.0 / 6.0, 0, 10_i64, 0.0, 0, [10.0], 0, [10.0]).not_nil!.should be_close(1.5, 1e-9)

      # SQL UDF verification for both histogram_quantile and exp_histogram_quantile
      h_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("bounds", Querious::Columnar::DataType.list(Querious::Columnar::DataType.float64), nullable: false),
        Querious::Columnar::Field.new("counts", Querious::Columnar::DataType.list(Querious::Columnar::DataType.float64), nullable: false),
        Querious::Columnar::Field.new("pos_counts", Querious::Columnar::DataType.list(Querious::Columnar::DataType.float64), nullable: false),
        Querious::Columnar::Field.new("neg_counts", Querious::Columnar::DataType.list(Querious::Columnar::DataType.float64), nullable: false),
      ])
      hb = Querious::Columnar::RecordBatch.new(h_schema, [
        Querious::Columnar::ListArray.from_float64_lists([[0.1, 0.5, 1.0]], pool: pool),
        Querious::Columnar::ListArray.from_float64_lists([[10.0, 20.0, 50.0, 20.0]], pool: pool),
        Querious::Columnar::ListArray.from_float64_lists([[10.0, 10.0, 10.0]], pool: pool),
        Querious::Columnar::ListArray.from_float64_lists([[] of Float64], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      htbl = session.register_batches("hists", h_schema, [hb])
      begin
        res = session.collect(session.sql(<<-SQL))
          SELECT
            histogram_quantile(0.5, bounds, counts) AS hq,
            exp_histogram_quantile(0.5, 0, 0, 0.0, 0, pos_counts, 0, neg_counts) AS ehq
          FROM hists
        SQL
        begin
          res[0]["hq"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(0.7, 1e-9)
          res[0]["ehq"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(3.0, 1e-9)
        ensure
          res.each(&.release)
        end
      ensure
        htbl.release
      end
    end
  end

  it "gap-fills missing time buckets with null, zero, and locf strategies" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      Querious::Functions.register_all(session)

      ts = [100_i64, 300_i64, 500_i64]
      vals = [10.0_f64.as(Float64?), 30.0_f64.as(Float64?), 50.0_f64.as(Float64?)]

      g_null = Querious::Functions.time_bucket_gapfill(ts, vals, 100_i64, 500_i64, 100_i64, Querious::Functions::GapfillStrategy::Null)
      g_null.timestamps.should eq([100_i64, 200_i64, 300_i64, 400_i64, 500_i64])
      g_null.values.should eq([10.0, nil, 30.0, nil, 50.0])

      g_zero = Querious::Functions.time_bucket_gapfill(ts, vals, 100_i64, 500_i64, 100_i64, Querious::Functions::GapfillStrategy::Zero)
      g_zero.values.should eq([10.0, 0.0, 30.0, 0.0, 50.0])

      g_locf = Querious::Functions.time_bucket_gapfill(ts, vals, 0_i64, 500_i64, 100_i64, Querious::Functions::GapfillStrategy::Locf)
      g_locf.timestamps.should eq([0_i64, 100_i64, 200_i64, 300_i64, 400_i64, 500_i64])
      g_locf.values.should eq([nil, 10.0, 10.0, 30.0, 30.0, 50.0])

      # SQL UDF verification
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("ts_arr", Querious::Columnar::DataType.list(Querious::Columnar::DataType.int64), nullable: false),
        Querious::Columnar::Field.new("val_arr", Querious::Columnar::DataType.list(Querious::Columnar::DataType.float64), nullable: false),
      ])
      b = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::ListArray.from_int64_lists([ts], pool: pool),
        Querious::Columnar::ListArray.from_float64_lists([[10.0, 30.0, 50.0]], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      tbl = session.register_batches("ts_data", schema, [b])
      begin
        res = session.collect(session.sql("SELECT time_bucket_gapfill(ts_arr, val_arr, 100, 500, 100, 'locf') AS filled FROM ts_data"))
        begin
          la = res[0]["filled"].as(Querious::Columnar::ListArray)
          la.list_length(0).should eq(5)
          slice = la.list_slice(0).as(Querious::Columnar::Float64Array)
          begin
            slice.to_a.should eq([10.0, 10.0, 30.0, 30.0, 50.0])
          ensure
            slice.release
          end
        ensure
          res.each(&.release)
        end
      ensure
        tbl.release
      end
    end
  end

  it "guards against ReDoS patterns in safe_regexp_match" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      Querious::Functions.register_all(session)

      # Safe regex matches normally
      Querious::Functions.safe_regexp_match("api-gateway-prod", "^api-[a-z]+-(prod|staging)$").should be_true
      Querious::Functions.safe_regexp_match("db-primary", "^api-[a-z]+$").should be_false

      # Catastrophic backtracking patterns are rejected immediately
      expect_raises(ArgumentError, /nested quantifier/i) do
        Querious::Functions.safe_regexp_match("aaaaaaaaaaaaaaaaaaaa!", "(a+)+$")
      end
      expect_raises(ArgumentError, /quantified alternation/i) do
        Querious::Functions.safe_regexp_match("aaaaaaaaaa!", "(a|aa)+$")
      end
      expect_raises(ArgumentError, /backreferences/i) do
        Querious::Functions.safe_regexp_match("abab", "(ab)\\1")
      end
      expect_raises(ArgumentError, /repetition count/i) do
        Querious::Functions.safe_regexp_match("aaa", "a{1,500}")
      end
      expect_raises(ArgumentError, /exceeds limit/i) do
        Querious::Functions.safe_regexp_match("a", "a" * 2000)
      end

      # SQL UDF invocation
      res = session.collect(session.sql("SELECT safe_regexp_match('err-503', '^err-[0-9]+$') AS matched"))
      begin
        res[0]["matched"].as(Querious::Columnar::BooleanArray)[0].should eq(true)
      ensure
        res.each(&.release)
      end
    end
  end
end
