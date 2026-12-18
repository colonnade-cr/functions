require "./spec_helper"

include Querious
include Querious::Columnar

describe "String & Regexp Functions (DataFusion parity)" do
  it "executes trim, pad, left/right, repeat, reverse, replace, translate, strpos, predicates via SQL" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      schema = Schema.new([
        Field.new("s", DataType.utf8_view, nullable: true),
      ])
      ss = Utf8ViewArray.from_nullable(["  hello world  ", "xxabcxx", nil], pool: pool)
      batch = RecordBatch.new(schema, [ss.as(ColumnArray)])
      begin
        session.register_batches("strs", schema, [batch])

        sql = <<-SQL
          SELECT
            ltrim(s) AS lt,
            rtrim(s) AS rt,
            btrim(s, ' x') AS bt,
            lpad(btrim(s, ' x'), 10, '0') AS lp,
            rpad(btrim(s, ' x'), 5, '.') AS rp,
            left(btrim(s, ' x'), 3) AS lf3,
            left(btrim(s, ' x'), -2) AS lfn2,
            right(btrim(s, ' x'), 3) AS rg3,
            right(btrim(s, ' x'), -2) AS rgn2,
            repeat('ab', 3) AS rep,
            reverse(btrim(s, ' x')) AS rev,
            replace(btrim(s, ' x'), 'l', 'L') AS rpl,
            translate(btrim(s, ' x'), 'aeiou', '1234') AS tr,
            strpos(btrim(s, ' x'), 'o') AS sp,
            instr(btrim(s, ' x'), 'bc') AS ins,
            position(btrim(s, ' x'), 'world') AS pos,
            starts_with(btrim(s, ' x'), 'he') AS sw,
            ends_with(btrim(s, ' x'), 'bc') AS ew,
            contains(btrim(s, ' x'), 'lo') AS ct,
            ascii(btrim(s, ' x')) AS asc_v,
            chr(65) AS chr_v,
            initcap(btrim(s, ' x')) AS icap
          FROM strs
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          r["lt"].as(Utf8ViewArray).to_a.should eq(["hello world  ", "xxabcxx", nil])
          r["rt"].as(Utf8ViewArray).to_a.should eq(["  hello world", "xxabcxx", nil])
          r["bt"].as(Utf8ViewArray).to_a.should eq(["hello world", "abc", nil])
          r["lp"].as(Utf8ViewArray).to_a.should eq(["hello worl", "0000000abc", nil])
          r["rp"].as(Utf8ViewArray).to_a.should eq(["hello", "abc..", nil])
          r["lf3"].as(Utf8ViewArray).to_a.should eq(["hel", "abc", nil])
          r["lfn2"].as(Utf8ViewArray).to_a.should eq(["hello wor", "a", nil])
          r["rg3"].as(Utf8ViewArray).to_a.should eq(["rld", "abc", nil])
          r["rgn2"].as(Utf8ViewArray).to_a.should eq(["llo world", "c", nil])
          r["rep"].as(Utf8ViewArray).to_a.should eq(["ababab", "ababab", "ababab"])
          r["rev"].as(Utf8ViewArray).to_a.should eq(["dlrow olleh", "cba", nil])
          r["rpl"].as(Utf8ViewArray).to_a.should eq(["heLLo worLd", "abc", nil])
          r["tr"].as(Utf8ViewArray).to_a.should eq(["h2ll4 w4rld", "1bc", nil])
          r["sp"].as(Int64Array).to_a.should eq([5_i64, 0_i64, nil])
          r["ins"].as(Int64Array).to_a.should eq([0_i64, 2_i64, nil])
          r["pos"].as(Int64Array).to_a.should eq([7_i64, 0_i64, nil])
          r["sw"].as(BooleanArray).to_a.should eq([true, false, nil])
          r["ew"].as(BooleanArray).to_a.should eq([false, true, nil])
          r["ct"].as(BooleanArray).to_a.should eq([true, false, nil])
          r["asc_v"].as(Int64Array).to_a.should eq([104_i64, 97_i64, nil])
          r["chr_v"].as(Utf8ViewArray).to_a.should eq(["A", "A", "A"])
          r["icap"].as(Utf8ViewArray).to_a.should eq(["Hello World", "Abc", nil])
        ensure
          results.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end

  it "executes octet_length, bit_length, concat_ws, overlay, encode/decode, to_hex, levenshtein, substr_index, find_in_set" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      schema = Schema.new([
        Field.new("s", DataType.utf8_view, nullable: true),
        Field.new("n", DataType.int64, nullable: true),
      ])
      # "café" is 4 chars, 5 UTF-8 bytes (40 bits)
      ss = Utf8ViewArray.from_nullable(["café", "Txxxxas", nil], pool: pool)
      ns = Int64Array.from_nullable([255_i64, 0_i64, nil], pool: pool)
      batch = RecordBatch.new(schema, [ss.as(ColumnArray), ns.as(ColumnArray)])
      begin
        session.register_batches("s2", schema, [batch])

        sql = <<-SQL
          SELECT
            char_length(s) AS clen,
            octet_length(s) AS olen,
            bit_length(s) AS blen,
            concat_ws('-', 'a', s, 'z') AS cws,
            overlay(s, 'hom', 2, 4) AS ovl,
            encode(s, 'hex') AS e_hex,
            encode(s, 'base64') AS e_b64,
            to_hex(n) AS h_n,
            levenshtein('kitten', 'sitting') AS lev,
            substr_index('www.apache.org', '.', 2) AS si_pos,
            substr_index('www.apache.org', '.', -2) AS si_neg,
            find_in_set('b', 'a,b,c') AS fis1,
            find_in_set('z', 'a,b,c') AS fis0
          FROM s2
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          r["clen"].as(Int64Array).to_a.should eq([4_i64, 7_i64, nil])
          r["olen"].as(Int64Array).to_a.should eq([5_i64, 7_i64, nil])
          r["blen"].as(Int64Array).to_a.should eq([40_i64, 56_i64, nil])
          r["cws"].as(Utf8ViewArray).to_a.should eq(["a-café-z", "a-Txxxxas-z", "a-z"])
          r["ovl"].as(Utf8ViewArray).to_a.should eq(["chom", "Thomas", nil])
          r["e_hex"].as(Utf8ViewArray).to_a.should eq(["636166c3a9", "54787878786173", nil])
          r["e_b64"].as(Utf8ViewArray).to_a.should eq(["Y2Fmw6k=", "VHh4eHhhcw==", nil])
          r["h_n"].as(Utf8ViewArray).to_a.should eq(["ff", "0", nil])
          r["lev"].as(Int64Array).to_a.should eq([3_i64, 3_i64, 3_i64])
          r["si_pos"].as(Utf8ViewArray).to_a.should eq(["www.apache", "www.apache", "www.apache"])
          r["si_neg"].as(Utf8ViewArray).to_a.should eq(["apache.org", "apache.org", "apache.org"])
          r["fis1"].as(Int64Array).to_a.should eq([2_i64, 2_i64, 2_i64])
          r["fis0"].as(Int64Array).to_a.should eq([0_i64, 0_i64, 0_i64])
        ensure
          results.each(&.release)
        end

        # Verify decode('hex' / 'base64') -> BinaryViewArray round-trip
        dec_sql = <<-SQL
          SELECT
            decode(encode(s, 'hex'), 'hex') AS d_hex,
            decode(encode(s, 'base64'), 'base64') AS d_b64
          FROM s2
        SQL
        dec_res = session.collect(session.sql(dec_sql))
        begin
          r = dec_res[0]
          r["d_hex"].as(BinaryViewArray).to_a.should eq(["café".to_slice, "Txxxxas".to_slice, nil])
          r["d_b64"].as(BinaryViewArray).to_a.should eq(["café".to_slice, "Txxxxas".to_slice, nil])
        ensure
          dec_res.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end

  it "executes regexp_like, regexp_extract/substr, regexp_count, regexp_replace, and string_to_array" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      schema = Schema.new([
        Field.new("s", DataType.utf8_view, nullable: true),
      ])
      ss = Utf8ViewArray.from_nullable(["order-123-item-456", "ORDER-99", "no-digits", nil], pool: pool)
      batch = RecordBatch.new(schema, [ss.as(ColumnArray)])
      begin
        session.register_batches("rx", schema, [batch])

        sql = <<-SQL
          SELECT
            regexp_match(s, '^order-[0-9]+') AS rm,
            regexp_like(s, '^order-[0-9]+', 'i') AS rl_i,
            regexp_extract(s, '([a-z]+)-([0-9]+)', 2) AS re_g2,
            regexp_substr(s, '[0-9]+') AS rs_0,
            regexp_count(s, '[0-9]+') AS rc,
            string_to_array(s, '-', '99') AS sta
          FROM rx
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          r["rm"].as(BooleanArray).to_a.should eq([true, false, false, nil])
          r["rl_i"].as(BooleanArray).to_a.should eq([true, true, false, nil])
          r["re_g2"].as(Utf8ViewArray).to_a.should eq(["123", nil, nil, nil])
          r["rs_0"].as(Utf8ViewArray).to_a.should eq(["123", "99", nil, nil])
          r["rc"].as(Int64Array).to_a.should eq([2_i64, 1_i64, 0_i64, nil])

          sta = r["sta"].as(ListArray)
          sta.length.should eq(4)
          sta.null?(3).should be_true
          s0 = sta.list_slice(0).as(Utf8ViewArray)
          s1 = sta.list_slice(1).as(Utf8ViewArray)
          s2 = sta.list_slice(2).as(Utf8ViewArray)
          begin
            s0.to_a.should eq(["order", "123", "item", "456"])
            s1.to_a.should eq(["ORDER", nil])
            s2.to_a.should eq(["no", "digits"])
          ensure
            s0.release
            s1.release
            s2.release
          end
        ensure
          results.each(&.release)
        end

        # Verify extra edge cases: 3-arg overlay, 2-arg lpad/rpad, NULL concat_ws sep,
        # string_to_array with NULL delim & empty string, 4-arg regexp_replace, regexp_count with start+flags
        edge_sql = <<-SQL
          SELECT
            overlay('Txxxxas', 'hom', 2) AS ovl3,
            lpad('hi', 4) AS lp2,
            rpad('hi', 4) AS rp2,
            lpad('hi', 0) AS lp0,
            concat_ws(NULL, 'a', 'b') AS cws_null,
            ascii('') AS asc_empty,
            regexp_replace('foo FOO foo', 'foo', 'bar', 'i') AS rr_first_i,
            regexp_replace('foo FOO foo', 'foo', 'bar', 'ig') AS rr_all_ig,
            regexp_count('AaBbAa', 'a', 2, 'i') AS rc_start_i,
            string_to_array('abc', NULL) AS sta_chars,
            string_to_array('', ',') AS sta_empty
        SQL
        edge_res = session.collect(session.sql(edge_sql))
        begin
          er = edge_res[0]
          er["ovl3"].as(Utf8ViewArray)[0].should eq("Thomxas")
          er["lp2"].as(Utf8ViewArray)[0].should eq("  hi")
          er["rp2"].as(Utf8ViewArray)[0].should eq("hi  ")
          er["lp0"].as(Utf8ViewArray)[0].should eq("")
          er["cws_null"].as(Utf8ViewArray)[0].should be_nil
          er["asc_empty"].as(Int64Array)[0].should eq(0_i64)
          er["rr_first_i"].as(Utf8ViewArray)[0].should eq("bar FOO foo")
          er["rr_all_ig"].as(Utf8ViewArray)[0].should eq("bar bar bar")
          er["rc_start_i"].as(Int64Array)[0].should eq(3_i64)

          sc = er["sta_chars"].as(ListArray).list_slice(0).as(Utf8ViewArray)
          se = er["sta_empty"].as(ListArray).list_slice(0).as(Utf8ViewArray)
          begin
            sc.to_a.should eq(["a", "b", "c"])
            se.to_a.should eq([] of String?)
          ensure
            sc.release
            se.release
          end
        ensure
          edge_res.each(&.release)
        end

        # Verify ConstantArray direct invocation & error path zero leaks
        lev_udf = session.udf?("levenshtein").not_nil!
        ca = ConstantArray.new(Utf8ViewArray.from_values(["flaw"], pool: pool), 2)
        cb = ConstantArray.new(Utf8ViewArray.from_values(["lawn"], pool: pool), 2)
        begin
          lr = lev_udf.invoke([ca.as(ColumnArray), cb.as(ColumnArray)], pool).as(Int64Array)
          begin
            lr.to_a.should eq([2_i64, 2_i64])
          ensure
            lr.release
          end
        ensure
          ca.release
          cb.release
        end

        expect_raises(ArgumentError, /out of valid Unicode range/) do
          session.collect(session.sql("SELECT chr(-1) AS bad"))
        end
        expect_raises(ArgumentError, /Unsupported decode format/) do
          session.collect(session.sql("SELECT decode('abc', 'rot13') AS bad"))
        end
      ensure
        batch.release
      end
    end
  end
end
