require "./spec_helper"

include Colonnade
include Arrow

describe "Standard SQL + JSON + Math/Hash Function Library" do
  it "executes JSON extraction functions via SQL with zero leaks" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      schema = Schema.new([
        Field.new("id", DataType.int64, nullable: false),
        Field.new("payload", DataType.utf8_view, nullable: true),
      ])

      ids = Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool)
      docs = Utf8ViewArray.from_nullable([
        %({"user":{"name":"Alice","age":31,"items":["pen","book"]},"score":98.5}),
        %({"user":{"name":"Bob","age":42,"items":["laptop"]},"score":87.25}),
        "not-valid-json",
        nil,
      ], pool: pool)
      batch = RecordBatch.new(schema, [ids.as(ColumnArray), docs.as(ColumnArray)])
      begin
        session.register_batches("events", schema, [batch])

        sql = <<-SQL
          SELECT
            json_get_str(payload, 'user.name') AS uname,
            json_get_int(payload, '$.user.age') AS uage,
            json_get_float(payload, '$.score') AS uscore,
            json_get_str(payload, '$.user.items[0]') AS first_item,
            json_get(payload, '$.user.items') AS items_json,
            json_keys(payload) AS root_keys
          FROM events
        SQL
        results = session.collect(session.sql(sql))
        begin
          results.size.should eq(1)
          r = results[0]
          r["uname"].as(Utf8ViewArray).to_a.should eq(["Alice", "Bob", nil, nil])
          r["uage"].as(Int64Array).to_a.should eq([31_i64, 42_i64, nil, nil])
          r["uscore"].as(Float64Array).to_a.should eq([98.5, 87.25, nil, nil])
          r["first_item"].as(Utf8ViewArray).to_a.should eq(["pen", "laptop", nil, nil])
          r["items_json"].as(Utf8ViewArray).to_a.should eq([%(["pen","book"]), %(["laptop"]), nil, nil])
          r["root_keys"].as(Utf8ViewArray).to_a.should eq([%(["user","score"]), %(["user","score"]), nil, nil])
        ensure
          results.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end

  it "executes vectorized string functions via SQL with zero leaks" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      schema = Schema.new([
        Field.new("raw", DataType.utf8_view, nullable: true),
        Field.new("email", DataType.utf8_view, nullable: true),
      ])

      raws = Utf8ViewArray.from_nullable(["  Hello World  ", "Crystal-Lang", nil], pool: pool)
      emails = Utf8ViewArray.from_nullable(["alice@example.com", "bob@corp.io", nil], pool: pool)
      batch = RecordBatch.new(schema, [raws.as(ColumnArray), emails.as(ColumnArray)])
      begin
        session.register_batches("users", schema, [batch])

        sql = <<-SQL
          SELECT
            lower(trim(raw)) AS lo,
            upper(trim(raw)) AS up,
            char_length(trim(raw)) AS clen,
            length(email) AS elen,
            substr(trim(raw), 1, 5) AS sub5,
            split_part(email, '@', 2) AS domain,
            concat(trim(raw), ' | ', email) AS joined,
            regexp_match(email, '@example\\.com$') AS is_example,
            regexp_replace(email, '@.*$', '@redacted') AS masked
          FROM users
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          r["lo"].as(Utf8ViewArray).to_a.should eq(["hello world", "crystal-lang", nil])
          r["up"].as(Utf8ViewArray).to_a.should eq(["HELLO WORLD", "CRYSTAL-LANG", nil])
          r["clen"].as(Int64Array).to_a.should eq([11_i64, 12_i64, nil])
          r["elen"].as(Int64Array).to_a.should eq([17_i64, 11_i64, nil])
          r["sub5"].as(Utf8ViewArray).to_a.should eq(["Hello", "Cryst", nil])
          r["domain"].as(Utf8ViewArray).to_a.should eq(["example.com", "corp.io", nil])
          r["joined"].as(Utf8ViewArray).to_a.should eq([
            "Hello World | alice@example.com",
            "Crystal-Lang | bob@corp.io",
            " | ",
          ])
          r["is_example"].as(BooleanArray).to_a.should eq([true, false, nil])
          r["masked"].as(Utf8ViewArray).to_a.should eq(["alice@redacted", "bob@redacted", nil])
        ensure
          results.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end

  it "executes date_trunc, extract, and now_ns via SQL with zero leaks" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      t1 = Time.utc(2025, 6, 15, 14, 35, 47, nanosecond: 123_456_789).to_unix_ns.to_i64
      t1_day = Time.utc(2025, 6, 15, 0, 0, 0).to_unix_ns.to_i64
      t1_hour = Time.utc(2025, 6, 15, 14, 0, 0).to_unix_ns.to_i64
      t1_min = Time.utc(2025, 6, 15, 14, 35, 0).to_unix_ns.to_i64
      t1_sec = Time.utc(2025, 6, 15, 14, 35, 47).to_unix_ns.to_i64

      schema = Schema.new([
        Field.new("ts", DataType.timestamp(TimeUnit::Nanosecond), nullable: true),
      ])
      ts_arr = Int64Array.from_nullable([t1, nil], pool: pool, data_type: DataType.timestamp(TimeUnit::Nanosecond))
      batch = RecordBatch.new(schema, [ts_arr.as(ColumnArray)])
      begin
        session.register_batches("logs", schema, [batch])

        sql = <<-SQL
          SELECT
            date_trunc('day', ts) AS d_day,
            date_trunc('hour', ts) AS d_hour,
            date_trunc('minute', ts) AS d_min,
            date_trunc('second', ts) AS d_sec,
            extract('year', ts) AS yr,
            extract('month', ts) AS mo,
            extract('day', ts) AS dy,
            extract('hour', ts) AS hr,
            extract('minute', ts) AS mi,
            extract('second', ts) AS sc
          FROM logs
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          r["d_day"].as(Int64Array).to_a.should eq([t1_day, nil])
          r["d_hour"].as(Int64Array).to_a.should eq([t1_hour, nil])
          r["d_min"].as(Int64Array).to_a.should eq([t1_min, nil])
          r["d_sec"].as(Int64Array).to_a.should eq([t1_sec, nil])
          r["yr"].as(Int64Array).to_a.should eq([2025_i64, nil])
          r["mo"].as(Int64Array).to_a.should eq([6_i64, nil])
          r["dy"].as(Int64Array).to_a.should eq([15_i64, nil])
          r["hr"].as(Int64Array).to_a.should eq([14_i64, nil])
          r["mi"].as(Int64Array).to_a.should eq([35_i64, nil])
          r["sc"].as(Int64Array).to_a.should eq([47_i64, nil])
        ensure
          results.each(&.release)
        end

        # Verify now_ns() directly
        now_udf = session.udf?("now_ns").not_nil!
        now_arr = now_udf.invoke([] of ColumnArray, pool).as(Int64Array)
        begin
          now_arr.length.should eq(1)
          now_arr.raw_value(0).should be > 1_700_000_000_000_000_000_i64
        ensure
          now_arr.release
        end
      ensure
        batch.release
      end
    end
  end

  it "executes math and cryptographic/non-cryptographic hash functions via SQL" do
    with_checked_pool do |pool|
      # Verify canonical XXH64 test vector for empty input with seed 0
      Functions.xxhash64(Bytes.empty, 0_u64).should eq(0xEF46DB3751D8E999_u64)

      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      schema = Schema.new([
        Field.new("n", DataType.int64, nullable: true),
        Field.new("x", DataType.float64, nullable: true),
        Field.new("s", DataType.utf8_view, nullable: true),
      ])

      ns = Int64Array.from_nullable([-42_i64, 7_i64, nil], pool: pool)
      xs = Float64Array.from_nullable([-3.75, 16.0, nil], pool: pool)
      ss = Utf8ViewArray.from_nullable(["hello", "world", nil], pool: pool)
      batch = RecordBatch.new(schema, [ns.as(ColumnArray), xs.as(ColumnArray), ss.as(ColumnArray)])
      begin
        session.register_batches("nums", schema, [batch])

        sql = <<-SQL
          SELECT
            abs(n) AS abs_n,
            abs(x) AS abs_x,
            round(x, 1) AS rnd_x,
            ceil(x) AS ceil_x,
            floor(x) AS floor_x,
            sqrt(abs(x)) AS sqrt_x,
            sha256(s) AS h_sha,
            xxhash64(s) AS h_xx
          FROM nums
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          r["abs_n"].as(Int64Array).to_a.should eq([42_i64, 7_i64, nil])
          r["abs_x"].as(Float64Array).to_a.should eq([3.75, 16.0, nil])
          r["rnd_x"].as(Float64Array).to_a.should eq([-3.8, 16.0, nil])
          r["ceil_x"].as(Float64Array).to_a.should eq([-3.0, 16.0, nil])
          r["floor_x"].as(Float64Array).to_a.should eq([-4.0, 16.0, nil])
          r["sqrt_x"].as(Float64Array)[1].not_nil!.should be_close(4.0, 1e-9)
          r["sqrt_x"].as(Float64Array)[2].should be_nil

          r["h_sha"].as(Utf8ViewArray)[0].should eq(
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
          )
          r["h_sha"].as(Utf8ViewArray)[2].should be_nil

          r["h_xx"].as(Int64Array)[0].should eq(Functions.xxhash64("hello").to_i64!)
          r["h_xx"].as(Int64Array)[1].should eq(Functions.xxhash64("world").to_i64!)
          r["h_xx"].as(Int64Array)[2].should be_nil
        ensure
          results.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end
end

describe "Streaming Approximate Sketches" do
  describe Functions::HyperLogLog do
    it "estimates cardinality within 3% on 10,000 distinct items and merges accurately" do
      hll = Functions::HyperLogLog.new
      10_000.times do |i|
        hll.add("user_#{i}")
        hll.add("user_#{i}") # duplicates should not affect estimate
      end

      est = hll.estimate
      rel_err = (est - 10_000.0).abs / 10_000.0
      rel_err.should be < 0.03

      # Merge two disjoint 5,000-item sketches
      left = Functions::HyperLogLog.new
      right = Functions::HyperLogLog.new
      5_000.times { |i| left.add("part_a_#{i}") }
      5_000.times { |i| right.add("part_b_#{i}") }
      left.merge(right)

      merged_est = left.estimate
      ((merged_est - 10_000.0).abs / 10_000.0).should be < 0.03

      left.reset
      left.estimate.should eq(0.0)

      # Also verify raw HLL regime (above LinearCounting threshold) on 50,000 items
      large = Functions::HyperLogLog.new
      50_000.times { |i| large.add(i.to_i64) }
      ((large.estimate - 50_000.0).abs / 50_000.0).should be < 0.03
    end
  end

  describe Functions::TDigest do
    it "estimates p50, p95, p99 accurately on 10,000 samples and merges digests" do
      td = Functions::TDigest.new(compression: 150.0)
      # Insert 10,000 values in pseudo-random shuffled order (deterministic LCG)
      x = 12345_u64
      values = Array(Float64).new(10_000) { |i| i.to_f64 }
      (values.size - 1).downto(1) do |i|
        x = x &* 6364136223846793005_u64 &+ 1442695040888963407_u64
        j = ((x >> 33) % (i + 1).to_u64).to_i32
        values[i], values[j] = values[j], values[i]
      end

      values.each { |v| td.add(v) }

      td.count.should eq(10_000.0)
      td.min.should eq(0.0)
      td.max.should eq(9_999.0)
      td.quantile(0.50).should be_close(5_000.0, 100.0)
      td.quantile(0.95).should be_close(9_500.0, 75.0)
      td.quantile(0.99).should be_close(9_900.0, 40.0)

      # Merge two half-digests
      td1 = Functions::TDigest.new(compression: 150.0)
      td2 = Functions::TDigest.new(compression: 150.0)
      values[0, 5_000].each { |v| td1.add(v) }
      values[5_000, 5_000].each { |v| td2.add(v) }
      td1.merge(td2)

      td1.count.should eq(10_000.0)
      td1.min.should eq(0.0)
      td1.max.should eq(9_999.0)
      td1.quantile(0.50).should be_close(5_000.0, 120.0)
      td1.quantile(0.95).should be_close(9_500.0, 90.0)
      td1.quantile(0.99).should be_close(9_900.0, 50.0)
    end
  end

  it "handles streaming JSON edge cases (escapes, booleans, json_length, pretty-printed, string numbers, malformed) with zero leaks" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      session.register_builtin_functions

      schema = Schema.new([
        Field.new("payload", DataType.utf8_view, nullable: true),
      ])

      docs = Utf8ViewArray.from_nullable([
        %({ "msg" : "hi \\"there\\"\\n\\u0041", "ok" : true, "count" : "42", "min_i64" : -9223372036854775808, "sci" : 1.5e2, "arr" : [ 1, 2, 3 ], "nil_val" : null, "foo.bar" : "dotted" }),
        %({"msg":"plain","ok":false,"count":"-7","min_i64":12.9,"sci":"3.25","arr":[],"nil_val":"true"}),
        %({"bad": ),
        nil,
      ], pool: pool)
      batch = RecordBatch.new(schema, [docs.as(ColumnArray)])
      begin
        session.register_batches("jedge", schema, [batch])

        sql = <<-SQL
          SELECT
            json_get_str(payload, '$.msg') AS msg,
            json_get_bool(payload, '$.ok') AS ok,
            json_get_int(payload, '$.count') AS cnt,
            json_get_int(payload, '$.min_i64') AS mini,
            json_get_float(payload, '$.sci') AS sci_f,
            json_get_str(payload, '$.sci') AS sci_s,
            json_get(payload, '$.arr') AS arr_compact,
            json_length(payload, '$.arr') AS arr_len,
            json_length(payload) AS root_len,
            json_get(payload, '$.nil_val') AS nil_json,
            json_get_str(payload, '$.nil_val') AS nil_str,
            json_get_bool(payload, '$.nil_val') AS nil_bool,
            json_get_str(payload, '$["foo.bar"]') AS dotted,
            payload->>'foo.bar' AS arrow_dotted,
            payload->'foo.bar' AS arrow_dotted_raw
          FROM jedge
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          r["msg"].as(Utf8ViewArray).to_a.should eq(["hi \"there\"\nA", "plain", nil, nil])
          r["ok"].as(BooleanArray).to_a.should eq([true, false, nil, nil])
          r["cnt"].as(Int64Array).to_a.should eq([42_i64, -7_i64, nil, nil])
          r["mini"].as(Int64Array).to_a.should eq([Int64::MIN, 12_i64, nil, nil])
          r["sci_f"].as(Float64Array).to_a.should eq([150.0, 3.25, nil, nil])
          r["sci_s"].as(Utf8ViewArray).to_a.should eq(["150.0", "3.25", nil, nil])
          r["arr_compact"].as(Utf8ViewArray).to_a.should eq(["[1,2,3]", "[]", nil, nil])
          r["arr_len"].as(Int64Array).to_a.should eq([3_i64, 0_i64, nil, nil])
          r["root_len"].as(Int64Array).to_a.should eq([8_i64, 7_i64, nil, nil])
          r["nil_json"].as(Utf8ViewArray).to_a.should eq(["null", "\"true\"", nil, nil])
          r["nil_str"].as(Utf8ViewArray).to_a.should eq([nil, "true", nil, nil])
          r["nil_bool"].as(BooleanArray).to_a.should eq([nil, true, nil, nil])
          r["dotted"].as(Utf8ViewArray).to_a.should eq(["dotted", nil, nil, nil])
          r["arrow_dotted"].as(Utf8ViewArray).to_a.should eq(["dotted", nil, nil, nil])
          r["arrow_dotted_raw"].as(Utf8ViewArray).to_a.should eq(["\"dotted\"", nil, nil, nil])
        ensure
          results.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end

  it "automatically registers all colonnade-variant UDFs via register_builtin_functions" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      session.register_builtin_functions

      schema = Schema.new([
        Field.new("doc", DataType.utf8_view, nullable: true),
      ])
      docs = Utf8ViewArray.from_nullable([
        %({"user":{"name":"Ada","age":36,"active":true,"score":99.5,"note":null}}),
        nil,
      ], pool: pool)
      batch = RecordBatch.new(schema, [docs.as(ColumnArray)])
      begin
        session.register_batches("vdocs", schema, [batch])

        sql = <<-SQL
          SELECT
            variant_get_str(to_variant(doc), 'user.name') AS vname,
            variant_get_int(to_variant(doc), 'user.age') AS vage,
            variant_get_float(to_variant(doc), 'user.score') AS vscore,
            variant_get_bool(to_variant(doc), 'user.active') AS vactive,
            variant_type(to_variant(doc), 'user.age') AS vtype,
            variant_to_json(variant_get(to_variant(doc), 'user.name')) AS vjson,
            is_variant_null(to_variant(doc), 'user.note') AS vnull
          FROM vdocs
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          r["vname"].as(Utf8ViewArray).to_a.should eq(["Ada", nil])
          r["vage"].as(Int64Array).to_a.should eq([36_i64, nil])
          r["vscore"].as(Float64Array).to_a.should eq([99.5, nil])
          r["vactive"].as(BooleanArray).to_a.should eq([true, nil])
          r["vtype"].as(Utf8ViewArray).to_a.should eq(["int", nil])
          r["vjson"].as(Utf8ViewArray).to_a.should eq(["\"Ada\"", nil])
          r["vnull"].as(BooleanArray).to_a.should eq([true, true])
        ensure
          results.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end
end
