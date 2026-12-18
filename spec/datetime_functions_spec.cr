require "./spec_helper"

include Querious
include Querious::Columnar

describe "Date/Time Functions (DataFusion parity + TimeUnit/Date32 fixes)" do
  it "honors Timestamp TimeUnit (Second, Millisecond, Microsecond, Nanosecond) and Date32 in date_trunc & extract" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      # 2025-06-15 is a Sunday (ISO week 24, Monday of that week is 2025-06-09, Q2 starts 2025-04-01)
      # 2024-12-30 is a Monday in ISO year 2025, ISO week 1
      t1 = Time.utc(2025, 6, 15, 14, 35, 47, nanosecond: 123_456_789)
      t2 = Time.utc(2024, 12, 30, 8, 15, 30, nanosecond: 987_654_321)

      schema = Schema.new([
        Field.new("ts_s", DataType.timestamp(TimeUnit::Second), nullable: true),
        Field.new("ts_ms", DataType.timestamp(TimeUnit::Millisecond), nullable: true),
        Field.new("ts_us", DataType.timestamp(TimeUnit::Microsecond), nullable: true),
        Field.new("ts_ns", DataType.timestamp(TimeUnit::Nanosecond), nullable: true),
        Field.new("d32", DataType.date32, nullable: true),
      ])

      ts_s = Int64Array.from_nullable([t1.to_unix, t2.to_unix, nil], pool: pool, data_type: DataType.timestamp(TimeUnit::Second))
      ts_ms = Int64Array.from_nullable([t1.to_unix_ms, t2.to_unix_ms, nil], pool: pool, data_type: DataType.timestamp(TimeUnit::Millisecond))
      t1_us = t1.to_unix * 1_000_000_i64 + (t1.nanosecond // 1_000).to_i64
      t2_us = t2.to_unix * 1_000_000_i64 + (t2.nanosecond // 1_000).to_i64
      ts_us = Int64Array.from_nullable([t1_us, t2_us, nil], pool: pool, data_type: DataType.timestamp(TimeUnit::Microsecond))
      ts_ns = Int64Array.from_nullable([t1.to_unix_ns.to_i64, t2.to_unix_ns.to_i64, nil], pool: pool, data_type: DataType.timestamp(TimeUnit::Nanosecond))
      d32 = Int32Array.from_nullable([
        (t1.to_unix // 86_400_i64).to_i32,
        (t2.to_unix // 86_400_i64).to_i32,
        nil,
      ], pool: pool, data_type: DataType.date32)

      batch = RecordBatch.new(schema, [
        ts_s.as(ColumnArray), ts_ms.as(ColumnArray), ts_us.as(ColumnArray),
        ts_ns.as(ColumnArray), d32.as(ColumnArray),
      ])
      begin
        session.register_batches("ts_tbl", schema, [batch])

        sql = <<-SQL
          SELECT
            date_trunc('hour', ts_s) AS trunc_s_hr,
            date_trunc('minute', ts_ms) AS trunc_ms_min,
            date_trunc('second', ts_us) AS trunc_us_sec,
            date_trunc('week', ts_ns) AS trunc_ns_wk,
            date_trunc('quarter', ts_ns) AS trunc_ns_q,
            date_trunc('decade', ts_ns) AS trunc_ns_dec,
            date_trunc('century', ts_ns) AS trunc_ns_cent,
            date_trunc('millennium', ts_ns) AS trunc_ns_mil,
            date_trunc('month', d32) AS trunc_d32_mo,
            date_trunc('quarter', d32) AS trunc_d32_q,
            extract('year', ts_s) AS ex_s_yr,
            extract('hour', ts_ms) AS ex_ms_hr,
            extract('microsecond', ts_us) AS ex_us_us,
            extract('quarter', ts_ns) AS ex_ns_q,
            extract('week', ts_ns) AS ex_ns_wk,
            extract('isoyear', ts_ns) AS ex_ns_isoyr,
            extract('dow', ts_ns) AS ex_ns_dow,
            extract('isodow', ts_ns) AS ex_ns_isodow,
            date_part('month', d32) AS dp_d32_mo,
            date_part('day', d32) AS dp_d32_dy
          FROM ts_tbl
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          # Preserves TimeUnit!
          r["trunc_s_hr"].data_type.should eq(DataType.timestamp(TimeUnit::Second))
          r["trunc_s_hr"].as(Int64Array).to_a.should eq([
            Time.utc(2025, 6, 15, 14, 0, 0).to_unix,
            Time.utc(2024, 12, 30, 8, 0, 0).to_unix,
            nil,
          ])

          r["trunc_ms_min"].data_type.should eq(DataType.timestamp(TimeUnit::Millisecond))
          r["trunc_ms_min"].as(Int64Array).to_a.should eq([
            Time.utc(2025, 6, 15, 14, 35, 0).to_unix_ms,
            Time.utc(2024, 12, 30, 8, 15, 0).to_unix_ms,
            nil,
          ])

          r["trunc_us_sec"].data_type.should eq(DataType.timestamp(TimeUnit::Microsecond))
          r["trunc_us_sec"].as(Int64Array).to_a.should eq([
            Time.utc(2025, 6, 15, 14, 35, 47).to_unix * 1_000_000_i64,
            Time.utc(2024, 12, 30, 8, 15, 30).to_unix * 1_000_000_i64,
            nil,
          ])

          # week, quarter, decade, century, millennium
          r["trunc_ns_wk"].as(Int64Array).to_a.should eq([
            Time.utc(2025, 6, 9, 0, 0, 0).to_unix_ns.to_i64,
            Time.utc(2024, 12, 30, 0, 0, 0).to_unix_ns.to_i64,
            nil,
          ])
          r["trunc_ns_q"].as(Int64Array).to_a.should eq([
            Time.utc(2025, 4, 1, 0, 0, 0).to_unix_ns.to_i64,
            Time.utc(2024, 10, 1, 0, 0, 0).to_unix_ns.to_i64,
            nil,
          ])
          r["trunc_ns_dec"].as(Int64Array).to_a.should eq([
            Time.utc(2020, 1, 1, 0, 0, 0).to_unix_ns.to_i64,
            Time.utc(2020, 1, 1, 0, 0, 0).to_unix_ns.to_i64,
            nil,
          ])
          r["trunc_ns_cent"].as(Int64Array).to_a.should eq([
            Time.utc(2001, 1, 1, 0, 0, 0).to_unix_ns.to_i64,
            Time.utc(2001, 1, 1, 0, 0, 0).to_unix_ns.to_i64,
            nil,
          ])
          r["trunc_ns_mil"].as(Int64Array).to_a.should eq([
            Time.utc(2001, 1, 1, 0, 0, 0).to_unix_ns.to_i64,
            Time.utc(2001, 1, 1, 0, 0, 0).to_unix_ns.to_i64,
            nil,
          ])

          # Date32 date_trunc
          r["trunc_d32_mo"].data_type.should eq(DataType.date32)
          r["trunc_d32_mo"].as(Int32Array).to_a.should eq([
            (Time.utc(2025, 6, 1).to_unix // 86_400_i64).to_i32,
            (Time.utc(2024, 12, 1).to_unix // 86_400_i64).to_i32,
            nil,
          ])
          r["trunc_d32_q"].as(Int32Array).to_a.should eq([
            (Time.utc(2025, 4, 1).to_unix // 86_400_i64).to_i32,
            (Time.utc(2024, 10, 1).to_unix // 86_400_i64).to_i32,
            nil,
          ])

          # extract / date_part
          r["ex_s_yr"].as(Int64Array).to_a.should eq([2025_i64, 2024_i64, nil])
          r["ex_ms_hr"].as(Int64Array).to_a.should eq([14_i64, 8_i64, nil])
          r["ex_us_us"].as(Int64Array).to_a.should eq([123_456_i64, 987_654_i64, nil])
          r["ex_ns_q"].as(Int64Array).to_a.should eq([2_i64, 4_i64, nil])
          r["ex_ns_wk"].as(Int64Array).to_a.should eq([24_i64, 1_i64, nil])
          r["ex_ns_isoyr"].as(Int64Array).to_a.should eq([2025_i64, 2025_i64, nil])
          r["ex_ns_dow"].as(Int64Array).to_a.should eq([0_i64, 1_i64, nil])    # Sun=0, Mon=1
          r["ex_ns_isodow"].as(Int64Array).to_a.should eq([7_i64, 1_i64, nil]) # Sun=7, Mon=1
          r["dp_d32_mo"].as(Int64Array).to_a.should eq([6_i64, 12_i64, nil])
          r["dp_d32_dy"].as(Int64Array).to_a.should eq([15_i64, 30_i64, nil])
        ensure
          results.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end

  it "executes now, current_timestamp, current_date, to_timestamp_*, to_date, to_char/strftime, make_date, date_bin, age" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      # Zero-arg and dummy-arg checks for now(), current_timestamp(), current_date()
      dummy = Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool)
      begin
        ["now", "current_timestamp", "now_ns"].each do |fname|
          udf = session.udf?(fname).not_nil!
          a0 = udf.invoke([] of ColumnArray, pool).as(Int64Array)
          a3 = udf.invoke([dummy.as(ColumnArray)], pool).as(Int64Array)
          begin
            a0.length.should eq(1)
            a0.raw_value(0).should be > 1_700_000_000_000_000_000_i64
            a3.length.should eq(3)
            a3.raw_value(2).should be > 1_700_000_000_000_000_000_i64
          ensure
            a0.release
            a3.release
          end
        end

        cd_udf = session.udf?("current_date").not_nil!
        cd0 = cd_udf.invoke([] of ColumnArray, pool).as(Int32Array)
        cd3 = cd_udf.invoke([dummy.as(ColumnArray)], pool).as(Int32Array)
        begin
          cd0.data_type.should eq(DataType.date32)
          cd0.length.should eq(1)
          cd0.raw_value(0).should be > 19_000_i32
          cd3.length.should eq(3)
        ensure
          cd0.release
          cd3.release
        end
      ensure
        dummy.release
      end

      # Parsing, formatting, make_date, date_bin, age via SQL
      schema = Schema.new([
        Field.new("s", DataType.utf8_view, nullable: true),
      ])
      ss = Utf8ViewArray.from_nullable(["2025-06-15 14:37:22.5", "2024-02-29 00:00:00", nil], pool: pool)
      batch = RecordBatch.new(schema, [ss.as(ColumnArray)])
      begin
        session.register_batches("dt_s", schema, [batch])

        sql = <<-SQL
          SELECT
            to_timestamp(s) AS ts_ns,
            to_timestamp_seconds(s) AS ts_s,
            to_timestamp_millis(s) AS ts_ms,
            to_timestamp_micros(s) AS ts_us,
            to_date(s) AS dt,
            to_char(to_timestamp(s), '%Y/%m/%d %H:%M') AS ch,
            strftime(to_date(s), '%Y-%m-%d') AS sf,
            make_date(2025, 6, 15) AS md,
            date_bin('15 minutes', to_timestamp(s)) AS bin15,
            age(to_timestamp('2025-03-01 00:00:00'), to_timestamp('2025-02-15 00:00:00')) AS age_feb,
            age(to_timestamp('2024-03-10 00:00:00'), to_timestamp('2025-06-15 00:00:00')) AS age_neg
          FROM dt_s
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          expected0 = Time.utc(2025, 6, 15, 14, 37, 22, nanosecond: 500_000_000)
          expected1 = Time.utc(2024, 2, 29, 0, 0, 0)

          r["ts_ns"].data_type.should eq(DataType.timestamp(TimeUnit::Nanosecond))
          r["ts_ns"].as(Int64Array).to_a.should eq([expected0.to_unix_ns.to_i64, expected1.to_unix_ns.to_i64, nil])

          r["ts_s"].data_type.should eq(DataType.timestamp(TimeUnit::Second))
          r["ts_s"].as(Int64Array).to_a.should eq([expected0.to_unix, expected1.to_unix, nil])

          r["ts_ms"].data_type.should eq(DataType.timestamp(TimeUnit::Millisecond))
          r["ts_ms"].as(Int64Array).to_a.should eq([expected0.to_unix_ms, expected1.to_unix_ms, nil])

          r["ts_us"].data_type.should eq(DataType.timestamp(TimeUnit::Microsecond))
          r["ts_us"].as(Int64Array).to_a.should eq([
            expected0.to_unix * 1_000_000_i64 + 500_000_i64,
            expected1.to_unix * 1_000_000_i64,
            nil,
          ])

          r["dt"].data_type.should eq(DataType.date32)
          r["dt"].as(Int32Array).to_a.should eq([
            (Time.utc(2025, 6, 15).to_unix // 86_400_i64).to_i32,
            (Time.utc(2024, 2, 29).to_unix // 86_400_i64).to_i32,
            nil,
          ])

          r["ch"].as(Utf8ViewArray).to_a.should eq(["2025/06/15 14:37", "2024/02/29 00:00", nil])
          r["sf"].as(Utf8ViewArray).to_a.should eq(["2025-06-15", "2024-02-29", nil])
          r["md"].as(Int32Array)[0].should eq((Time.utc(2025, 6, 15).to_unix // 86_400_i64).to_i32)

          # date_bin('15 minutes', 14:37:22.5) -> 14:30:00
          r["bin15"].as(Int64Array).to_a.should eq([
            Time.utc(2025, 6, 15, 14, 30, 0).to_unix_ns.to_i64,
            Time.utc(2024, 2, 29, 0, 0, 0).to_unix_ns.to_i64,
            nil,
          ])

          # age()
          r["age_feb"].as(IntervalArray).raw_month_day_nano(0).should eq(IntervalMonthDayNano.new(0, 14, 0_i64))
          r["age_neg"].as(IntervalArray).raw_month_day_nano(0).should eq(IntervalMonthDayNano.new(-15, -5, 0_i64))
        ensure
          results.each(&.release)
        end
        # Verify 0-arg now(), current_timestamp(), current_date() directly via SQL without FROM
        z_res = session.collect(session.sql("SELECT now() AS n1, current_timestamp() AS n2, current_date() AS cd, to_date('15-06-2025', '%d-%m-%Y') AS parsed_d, to_timestamp('15/06/2025 14:30', '%d/%m/%Y %H:%M') AS parsed_ts"))
        begin
          z_res[0]["n1"].as(Int64Array).raw_value(0).should be > 1_700_000_000_000_000_000_i64
          z_res[0]["n2"].as(Int64Array).raw_value(0).should be > 1_700_000_000_000_000_000_i64
          z_res[0]["cd"].as(Int32Array).raw_value(0).should be > 19_000_i32
          z_res[0]["parsed_d"].as(Int32Array)[0].should eq((Time.utc(2025, 6, 15).to_unix // 86_400_i64).to_i32)
          z_res[0]["parsed_ts"].as(Int64Array)[0].should eq(Time.utc(2025, 6, 15, 14, 30, 0).to_unix_ns.to_i64)
        ensure
          z_res.each(&.release)
        end

        # Verify century/millennium boundary (2000 vs 2001), date_bin custom origin & Millisecond unit,
        # numeric to_timestamp_*, and 1-arg age()
        boundary_sql = <<-SQL
          SELECT
            date_trunc('century', to_timestamp('2000-06-15 12:00:00')) AS c2000,
            date_trunc('millennium', to_timestamp_seconds('2000-06-15 12:00:00')) AS m2000_sec,
            date_trunc('millennium', to_date('2000-06-15')) AS m2000_d32,
            date_bin('10 minutes', to_timestamp_millis('2025-06-15 14:37:00'), to_timestamp_millis('2025-06-15 14:05:00')) AS bin_ms_orig,
            to_timestamp(1000) AS ts_int_s,
            to_timestamp_millis(1500) AS ts_int_ms,
            to_timestamp_micros(2500) AS ts_int_us,
            to_timestamp_seconds(42) AS ts_int_sec,
            age(to_timestamp('2020-01-01 00:00:00')) AS age1
        SQL
        b_res = session.collect(session.sql(boundary_sql))
        begin
          br = b_res[0]
          br["c2000"].as(Int64Array)[0].should eq(Time.utc(1901, 1, 1).to_unix_ns.to_i64)
          br["m2000_sec"].data_type.should eq(DataType.timestamp(TimeUnit::Second))
          br["m2000_sec"].as(Int64Array)[0].should eq(Time.utc(1001, 1, 1).to_unix)
          br["m2000_d32"].data_type.should eq(DataType.date32)
          br["m2000_d32"].as(Int32Array)[0].should eq((Time.utc(1001, 1, 1).to_unix // 86_400_i64).to_i32)
          br["bin_ms_orig"].data_type.should eq(DataType.timestamp(TimeUnit::Millisecond))
          br["bin_ms_orig"].as(Int64Array)[0].should eq(Time.utc(2025, 6, 15, 14, 35, 0).to_unix_ms)
          br["ts_int_s"].as(Int64Array)[0].should eq(1000_i64 * 1_000_000_000_i64)
          br["ts_int_ms"].as(Int64Array)[0].should eq(1500_i64)
          br["ts_int_us"].as(Int64Array)[0].should eq(2500_i64)
          br["ts_int_sec"].as(Int64Array)[0].should eq(42_i64)
          br["age1"].as(IntervalArray).raw_month_day_nano(0).months.should be >= 60
        ensure
          b_res.each(&.release)
        end

        # Out-of-Int64-nanosecond range raises ArithmeticError cleanly with zero leaks
        expect_raises(Querious::ArithmeticError, /out of Int64 nanosecond range/) do
          session.collect(session.sql("SELECT date_trunc('millennium', to_timestamp('2000-06-15 12:00:00')) AS m"))
        end
      ensure
        batch.release
      end
    end
  end
end
