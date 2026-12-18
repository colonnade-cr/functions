require "./spec_helper"

include Querious
include Querious::Columnar

describe "Math Functions (DataFusion parity)" do
  it "fixes abs(): ConstantArray, unsigned ints, null slots, and guards Int::MIN safely without leaks" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)
      abs_udf = session.udf?("abs").not_nil!

      # 1. ConstantArray (non-null and null)
      const_val = Int64Array.from_values([-99_i64], pool: pool)
      const_arr = ConstantArray.new(const_val, 4)
      begin
        res = abs_udf.invoke([const_arr.as(ColumnArray)], pool).as(Int64Array)
        begin
          res.to_a.should eq([99_i64, 99_i64, 99_i64, 99_i64])
        ensure
          res.release
        end
      ensure
        const_arr.release
      end

      null_const_val = Int64Array.from_nullable([nil], pool: pool)
      null_const = ConstantArray.new(null_const_val, 3)
      begin
        res = abs_udf.invoke([null_const.as(ColumnArray)], pool).as(Int64Array)
        begin
          res.to_a.should eq([nil, nil, nil])
        ensure
          res.release
        end
      ensure
        null_const.release
      end

      # 2. Unsigned integer types UInt8..UInt64
      u8 = UInt8Array.from_nullable([0_u8, 255_u8, nil], pool: pool)
      u16 = UInt16Array.from_values([10_u16, 65000_u16], pool: pool)
      u32 = UInt32Array.from_values([42_u32], pool: pool)
      u64 = UInt64Array.from_values([UInt64::MAX], pool: pool)
      begin
        r8 = abs_udf.invoke([u8.as(ColumnArray)], pool).as(UInt8Array)
        r16 = abs_udf.invoke([u16.as(ColumnArray)], pool).as(UInt16Array)
        r32 = abs_udf.invoke([u32.as(ColumnArray)], pool).as(UInt32Array)
        r64 = abs_udf.invoke([u64.as(ColumnArray)], pool).as(UInt64Array)
        begin
          r8.to_a.should eq([0_u8, 255_u8, nil])
          r16.to_a.should eq([10_u16, 65000_u16])
          r32.to_a.should eq([42_u32])
          r64.to_a.should eq([UInt64::MAX])
        ensure
          r8.release
          r16.release
          r32.release
          r64.release
        end
      ensure
        u8.release
        u16.release
        u32.release
        u64.release
      end

      # 3. Guard Int::MIN safely (raises ArithmeticError, zero MemoryPool leak)
      min_i64 = Int64Array.from_values([1_i64, Int64::MIN], pool: pool)
      min_i8 = Int8Array.from_values([Int8::MIN], pool: pool)
      begin
        expect_raises(Querious::ArithmeticError, /abs overflow/) do
          abs_udf.invoke([min_i64.as(ColumnArray)], pool)
        end
        expect_raises(Querious::ArithmeticError, /abs overflow/) do
          abs_udf.invoke([min_i8.as(ColumnArray)], pool)
        end
      ensure
        min_i64.release
        min_i8.release
      end

      # 4. Int64::MIN in a NULL slot must NOT raise!
      raw_buf = AlignedBuffer.allocate(2_i64 * sizeof(Int64), pool: pool, zero: false)
      raw_buf.as_ptr(Int64)[0] = -7_i64
      raw_buf.as_ptr(Int64)[1] = Int64::MIN
      vb = ValidityBitmap.from_bools([true, false], pool: pool)
      arr_with_null_min = Int64Array.new(raw_buf, 2, vb)
      begin
        res = abs_udf.invoke([arr_with_null_min.as(ColumnArray)], pool).as(Int64Array)
        begin
          res.to_a.should eq([7_i64, nil])
        ensure
          res.release
        end
      ensure
        arr_with_null_min.release
      end
    end
  end

  it "executes trig, hyperbolic, log, exp, power, trunc, signum, angle functions via SQL" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      schema = Schema.new([
        Field.new("x", DataType.float64, nullable: true),
        Field.new("y", DataType.float64, nullable: true),
      ])
      xs = Float64Array.from_nullable([0.0, 1.0, -8.75, nil], pool: pool)
      ys = Float64Array.from_nullable([1.0, 2.0, 3.0, nil], pool: pool)
      batch = RecordBatch.new(schema, [xs.as(ColumnArray), ys.as(ColumnArray)])
      begin
        session.register_batches("m", schema, [batch])

        sql = <<-SQL
          SELECT
            sin(x) AS v_sin,
            cos(x) AS v_cos,
            tan(x) AS v_tan,
            cot(y) AS v_cot,
            asin(x) AS v_asin,
            acos(x) AS v_acos,
            atan(x) AS v_atan,
            atan2(y, x) AS v_atan2,
            sinh(x) AS v_sinh,
            cosh(x) AS v_cosh,
            tanh(x) AS v_tanh,
            exp(x) AS v_exp,
            ln(y) AS v_ln,
            log(y) AS v_log1,
            log(2.0, 8.0) AS v_log2arg,
            log2(8.0) AS v_log2,
            log10(1000.0) AS v_log10,
            pow(y, 3.0) AS v_pow,
            power(2.0, y) AS v_power,
            cbrt(x) AS v_cbrt,
            signum(x) AS v_sig,
            trunc(x) AS v_trunc0,
            trunc(x, 1) AS v_trunc1,
            trunc(1234.56, -2) AS v_truncneg,
            degrees(pi(x)) AS v_deg,
            radians(180.0) AS v_rad,
            ceiling(x) AS v_ceil
          FROM m
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          r["v_sin"].as(Float64Array)[0].not_nil!.should be_close(0.0, 1e-9)
          r["v_sin"].as(Float64Array)[3].should be_nil
          r["v_cos"].as(Float64Array)[0].not_nil!.should be_close(1.0, 1e-9)
          r["v_tan"].as(Float64Array)[0].not_nil!.should be_close(0.0, 1e-9)
          r["v_cot"].as(Float64Array)[0].not_nil!.should be_close(1.0 / Math.tan(1.0), 1e-9)
          r["v_asin"].as(Float64Array)[1].not_nil!.should be_close(Math::PI / 2.0, 1e-9)
          r["v_acos"].as(Float64Array)[1].not_nil!.should be_close(0.0, 1e-9)
          r["v_atan"].as(Float64Array)[1].not_nil!.should be_close(Math::PI / 4.0, 1e-9)
          r["v_atan2"].as(Float64Array)[0].not_nil!.should be_close(Math::PI / 2.0, 1e-9)
          r["v_sinh"].as(Float64Array)[0].not_nil!.should be_close(0.0, 1e-9)
          r["v_cosh"].as(Float64Array)[0].not_nil!.should be_close(1.0, 1e-9)
          r["v_tanh"].as(Float64Array)[0].not_nil!.should be_close(0.0, 1e-9)
          r["v_exp"].as(Float64Array)[0].not_nil!.should be_close(1.0, 1e-9)
          r["v_ln"].as(Float64Array)[0].not_nil!.should be_close(0.0, 1e-9)
          r["v_log1"].as(Float64Array)[0].not_nil!.should be_close(0.0, 1e-9)
          r["v_log2arg"].as(Float64Array)[0].not_nil!.should be_close(3.0, 1e-9)
          r["v_log2"].as(Float64Array)[0].not_nil!.should be_close(3.0, 1e-9)
          r["v_log10"].as(Float64Array)[0].not_nil!.should be_close(3.0, 1e-9)
          r["v_pow"].as(Float64Array)[1].not_nil!.should be_close(8.0, 1e-9)
          r["v_power"].as(Float64Array)[2].not_nil!.should be_close(8.0, 1e-9)
          r["v_cbrt"].as(Float64Array)[2].not_nil!.should be_close(-Math.cbrt(8.75), 1e-9)
          r["v_sig"].as(Float64Array).to_a.should eq([0.0, 1.0, -1.0, nil])
          r["v_trunc0"].as(Float64Array).to_a.should eq([0.0, 1.0, -8.0, nil])
          r["v_trunc1"].as(Float64Array)[2].not_nil!.should be_close(-8.7, 1e-9)
          r["v_truncneg"].as(Float64Array)[0].not_nil!.should be_close(1200.0, 1e-9)
          r["v_deg"].as(Float64Array)[0].not_nil!.should be_close(180.0, 1e-9)
          r["v_rad"].as(Float64Array)[0].not_nil!.should be_close(Math::PI, 1e-9)
          r["v_ceil"].as(Float64Array)[2].should eq(-8.0)
        ensure
          results.each(&.release)
        end

        # Verify 0-arg pi() and random() directly via SQL (1-row SELECT without FROM)
        z_res = session.collect(session.sql("SELECT degrees(pi()) AS deg, random() AS rnd"))
        begin
          z_res[0]["deg"].as(Float64Array)[0].not_nil!.should be_close(180.0, 1e-9)
          (0.0...1.0).should contain(z_res[0]["rnd"].as(Float64Array)[0].not_nil!)
        ensure
          z_res.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end

  it "executes isnan, iszero, nanvl, greatest, least, gcd, lcm, factorial, pi, random" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      # 0-arg and dummy-arg pi() & random()
      pi_udf = session.udf?("pi").not_nil!
      rand_udf = session.udf?("random").not_nil!
      dummy = Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool)
      begin
        p0 = pi_udf.invoke([] of ColumnArray, pool).as(Float64Array)
        p3 = pi_udf.invoke([dummy.as(ColumnArray)], pool).as(Float64Array)
        r0 = rand_udf.invoke([] of ColumnArray, pool).as(Float64Array)
        r3 = rand_udf.invoke([dummy.as(ColumnArray)], pool).as(Float64Array)
        begin
          p0.length.should eq(1)
          p0[0].not_nil!.should be_close(Math::PI, 1e-12)
          p3.length.should eq(3)
          p3[2].not_nil!.should be_close(Math::PI, 1e-12)
          r0.length.should eq(1)
          (0.0...1.0).should contain(r0[0].not_nil!)
          r3.length.should eq(3)
          3.times { |i| (0.0...1.0).should contain(r3[i].not_nil!) }
        ensure
          p0.release
          p3.release
          r0.release
          r3.release
        end
      ensure
        dummy.release
      end

      # isnan, iszero, nanvl
      schema = Schema.new([
        Field.new("f", DataType.float64, nullable: true),
        Field.new("a", DataType.int64, nullable: true),
        Field.new("b", DataType.int64, nullable: true),
        Field.new("s1", DataType.utf8_view, nullable: true),
        Field.new("s2", DataType.utf8_view, nullable: true),
      ])
      fs = Float64Array.from_nullable([0.0, Float64::NAN, -5.5, nil], pool: pool)
      as_arr = Int64Array.from_nullable([12_i64, -18_i64, 0_i64, nil], pool: pool)
      bs_arr = Int64Array.from_nullable([18_i64, 24_i64, 5_i64, nil], pool: pool)
      s1 = Utf8ViewArray.from_nullable(["apple", nil, "zebra", nil], pool: pool)
      s2 = Utf8ViewArray.from_nullable(["banana", "cherry", "ant", nil], pool: pool)
      batch = RecordBatch.new(schema, [
        fs.as(ColumnArray), as_arr.as(ColumnArray), bs_arr.as(ColumnArray),
        s1.as(ColumnArray), s2.as(ColumnArray),
      ])
      begin
        session.register_batches("t", schema, [batch])

        sql = <<-SQL
          SELECT
            isnan(f) AS is_nan,
            iszero(f) AS is_zero,
            nanvl(f, 99.0) AS no_nan,
            greatest(a, b, 10) AS g_int,
            least(a, b, 10) AS l_int,
            greatest(s1, s2) AS g_str,
            least(s1, s2) AS l_str,
            gcd(a, b) AS v_gcd,
            lcm(a, b) AS v_lcm,
            factorial(b) AS v_fact_b
          FROM t
        SQL
        # b has 18, 24 (>20!), 5, nil — test factorial separately with valid inputs
        sql2 = <<-SQL
          SELECT
            isnan(f) AS is_nan,
            iszero(f) AS is_zero,
            nanvl(f, 99.0) AS no_nan,
            greatest(a, b, 10) AS g_int,
            least(a, b, 10) AS l_int,
            greatest(s1, s2) AS g_str,
            least(s1, s2) AS l_str,
            gcd(a, b) AS v_gcd,
            lcm(a, b) AS v_lcm
          FROM t
        SQL
        results = session.collect(session.sql(sql2))
        begin
          r = results[0]
          r["is_nan"].as(BooleanArray).to_a.should eq([false, true, false, nil])
          r["is_zero"].as(BooleanArray).to_a.should eq([true, false, false, nil])
          r["no_nan"].as(Float64Array).to_a.should eq([0.0, 99.0, -5.5, nil])
          r["g_int"].as(Int64Array).to_a.should eq([18_i64, 24_i64, 10_i64, 10_i64])
          r["l_int"].as(Int64Array).to_a.should eq([10_i64, -18_i64, 0_i64, 10_i64])
          r["g_str"].as(Utf8ViewArray).to_a.should eq(["banana", "cherry", "zebra", nil])
          r["l_str"].as(Utf8ViewArray).to_a.should eq(["apple", "cherry", "ant", nil])
          r["v_gcd"].as(Int64Array).to_a.should eq([6_i64, 6_i64, 5_i64, nil])
          r["v_lcm"].as(Int64Array).to_a.should eq([36_i64, 72_i64, 0_i64, nil])
        ensure
          results.each(&.release)
        end

        # factorial valid + overflow leak check
        fact_udf = session.udf?("factorial").not_nil!
        f_in = Int64Array.from_nullable([-3_i64, 0_i64, 1_i64, 5_i64, 20_i64, nil], pool: pool)
        f_ovf = Int64Array.from_values([21_i64], pool: pool)
        begin
          f_res = fact_udf.invoke([f_in.as(ColumnArray)], pool).as(Int64Array)
          begin
            f_res.to_a.should eq([1_i64, 1_i64, 1_i64, 120_i64, 2_432_902_008_176_640_000_i64, nil])
          ensure
            f_res.release
          end
          expect_raises(Querious::ArithmeticError, /factorial overflow/) do
            fact_udf.invoke([f_ovf.as(ColumnArray)], pool)
          end
        ensure
          f_in.release
          f_ovf.release
        end
      ensure
        batch.release
      end
    end
  end
end
