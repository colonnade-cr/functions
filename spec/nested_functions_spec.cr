require "./spec_helper"

include Querious
include Querious::Columnar

private def list_to_i64_arrays(la : ListArray) : Array(Array(Int64?)?)
  Array(Array(Int64?)?).new(la.length) do |i|
    if la.null?(i)
      nil
    else
      sl = la.list_slice(i).as(Int64Array)
      begin
        sl.to_a
      ensure
        sl.release
      end
    end
  end
end

private def list_to_str_arrays(la : ListArray) : Array(Array(String?)?)
  Array(Array(String?)?).new(la.length) do |i|
    if la.null?(i)
      nil
    else
      sl = la.list_slice(i).as(Utf8ViewArray)
      begin
        sl.to_a
      ensure
        sl.release
      end
    end
  end
end

describe "Nested Functions: Array / List / Struct / Map (datafusion-functions-nested parity)" do
  it "executes make_array, array_length, cardinality, array_element/element_at, array_slice, append, prepend, concat" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      schema = Schema.new([
        Field.new("a", DataType.int64, nullable: true),
        Field.new("b", DataType.int64, nullable: true),
        Field.new("c", DataType.int64, nullable: true),
      ])
      as_col = Int64Array.from_nullable([10_i64, 1_i64], pool: pool)
      bs_col = Int64Array.from_nullable([20_i64, 2_i64], pool: pool)
      cs_col = Int64Array.from_nullable([30_i64, nil], pool: pool)
      batch = RecordBatch.new(schema, [as_col.as(ColumnArray), bs_col.as(ColumnArray), cs_col.as(ColumnArray)])
      begin
        session.register_batches("arr_t", schema, [batch])

        sql = <<-SQL
          SELECT
            make_array(a, b, c) AS arr,
            array_length(make_array(a, b, c)) AS alen,
            cardinality(make_array(a, b, c)) AS card,
            array_element(make_array(a, b, c), 1) AS el1,
            element_at(make_array(a, b, c), -1) AS el_last,
            element_at(make_array(a, b, c), -2) AS el_neg2,
            array_element(make_array(a, b, c), 0) AS el0,
            array_element(make_array(a, b, c), 99) AS el_oob,
            array_slice(make_array(a, b, c, 40, 50), 2, 4) AS sl_pos,
            array_slice(make_array(a, b, c, 40, 50), -3, -1) AS sl_neg,
            array_slice(make_array(a, b, c, 40, 50), 1, 5, 2) AS sl_step,
            array_slice(make_array(a, b, c, 40, 50), 4, 2, -1) AS sl_rev,
            array_append(make_array(a, b), 99) AS app,
            array_prepend(0, make_array(a, b)) AS prep,
            array_concat(make_array(a), make_array(b, c)) AS cat,
            array_to_string(make_array(a, b, c), ',', 'NULL') AS ats
          FROM arr_t
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          list_to_i64_arrays(r["arr"].as(ListArray)).should eq([[10_i64, 20_i64, 30_i64], [1_i64, 2_i64, nil]])
          r["alen"].as(Int64Array).to_a.should eq([3_i64, 3_i64])
          r["card"].as(Int64Array).to_a.should eq([3_i64, 3_i64])
          r["el1"].as(Int64Array).to_a.should eq([10_i64, 1_i64])
          r["el_last"].as(Int64Array).to_a.should eq([30_i64, nil])
          r["el_neg2"].as(Int64Array).to_a.should eq([20_i64, 2_i64])
          r["el0"].as(Int64Array).to_a.should eq([nil, nil])
          r["el_oob"].as(Int64Array).to_a.should eq([nil, nil])
          list_to_i64_arrays(r["sl_pos"].as(ListArray)).should eq([[20_i64, 30_i64, 40_i64], [2_i64, nil, 40_i64]])
          list_to_i64_arrays(r["sl_neg"].as(ListArray)).should eq([[30_i64, 40_i64, 50_i64], [nil, 40_i64, 50_i64]])
          list_to_i64_arrays(r["sl_step"].as(ListArray)).should eq([[10_i64, 30_i64, 50_i64], [1_i64, nil, 50_i64]])
          list_to_i64_arrays(r["sl_rev"].as(ListArray)).should eq([[40_i64, 30_i64, 20_i64], [40_i64, nil, 2_i64]])
          list_to_i64_arrays(r["app"].as(ListArray)).should eq([[10_i64, 20_i64, 99_i64], [1_i64, 2_i64, 99_i64]])
          list_to_i64_arrays(r["prep"].as(ListArray)).should eq([[0_i64, 10_i64, 20_i64], [0_i64, 1_i64, 2_i64]])
          list_to_i64_arrays(r["cat"].as(ListArray)).should eq([[10_i64, 20_i64, 30_i64], [1_i64, 2_i64, nil]])
          r["ats"].as(Utf8ViewArray).to_a.should eq(["10,20,30", "1,2,NULL"])
        ensure
          results.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end

  it "executes contains/has/has_all/has_any, position, remove, distinct, sort, reverse, repeat, set ops, flatten, range/generate_series" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      schema = Schema.new([
        Field.new("nums", DataType.list(DataType.int64), nullable: true),
        Field.new("other", DataType.list(DataType.int64), nullable: true),
      ])
      nums = ListArray.from_int64_lists([[3_i64, 1_i64, 2_i64, 2_i64, 1_i64], [5_i64, 4_i64], nil], pool: pool)
      other = ListArray.from_int64_lists([[2_i64, 4_i64], [4_i64, 5_i64], nil], pool: pool)
      batch = RecordBatch.new(schema, [nums.as(ColumnArray), other.as(ColumnArray)])
      begin
        session.register_batches("sets", schema, [batch])

        sql = <<-SQL
          SELECT
            array_contains(nums, 2) AS has2,
            has(nums, 9) AS has9,
            has_all(nums, make_array(1, 3)) AS hall,
            has_any(nums, other) AS hany,
            array_position(nums, 2) AS pos2,
            array_position(nums, 2, 4) AS pos2_from4,
            array_position(nums, 99) AS pos_miss,
            array_remove(nums, 2) AS rem1,
            array_remove_all(nums, 2) AS rem_all,
            array_distinct(nums) AS dist,
            array_sort(nums) AS s_asc,
            array_sort(nums, 'DESC') AS s_desc,
            array_reverse(nums) AS rev,
            array_repeat('x', 3) AS rep3,
            array_union(nums, other) AS u_arr,
            array_intersect(nums, other) AS i_arr,
            array_except(nums, other) AS e_arr,
            range(1, 5) AS rng,
            range(5, 1, -2) AS rng_neg,
            generate_series(1, 4) AS gs,
            generate_series(1, 5, 2) AS gs_step
          FROM sets
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          r["has2"].as(BooleanArray).to_a.should eq([true, false, nil])
          r["has9"].as(BooleanArray).to_a.should eq([false, false, nil])
          r["hall"].as(BooleanArray).to_a.should eq([true, false, nil])
          r["hany"].as(BooleanArray).to_a.should eq([true, true, nil])
          r["pos2"].as(Int64Array).to_a.should eq([3_i64, nil, nil])
          r["pos2_from4"].as(Int64Array).to_a.should eq([4_i64, nil, nil])
          r["pos_miss"].as(Int64Array).to_a.should eq([nil, nil, nil])
          list_to_i64_arrays(r["rem1"].as(ListArray)).should eq([[3_i64, 1_i64, 2_i64, 1_i64], [5_i64, 4_i64], nil])
          list_to_i64_arrays(r["rem_all"].as(ListArray)).should eq([[3_i64, 1_i64, 1_i64], [5_i64, 4_i64], nil])
          list_to_i64_arrays(r["dist"].as(ListArray)).should eq([[3_i64, 1_i64, 2_i64], [5_i64, 4_i64], nil])
          list_to_i64_arrays(r["s_asc"].as(ListArray)).should eq([[1_i64, 1_i64, 2_i64, 2_i64, 3_i64], [4_i64, 5_i64], nil])
          list_to_i64_arrays(r["s_desc"].as(ListArray)).should eq([[3_i64, 2_i64, 2_i64, 1_i64, 1_i64], [5_i64, 4_i64], nil])
          list_to_i64_arrays(r["rev"].as(ListArray)).should eq([[1_i64, 2_i64, 2_i64, 1_i64, 3_i64], [4_i64, 5_i64], nil])
          list_to_str_arrays(r["rep3"].as(ListArray)).should eq([["x", "x", "x"], ["x", "x", "x"], ["x", "x", "x"]])
          list_to_i64_arrays(r["u_arr"].as(ListArray)).should eq([[3_i64, 1_i64, 2_i64, 4_i64], [5_i64, 4_i64], nil])
          list_to_i64_arrays(r["i_arr"].as(ListArray)).should eq([[2_i64], [5_i64, 4_i64], nil])
          list_to_i64_arrays(r["e_arr"].as(ListArray)).should eq([[3_i64, 1_i64], [] of Int64?, nil])
          list_to_i64_arrays(r["rng"].as(ListArray))[0].should eq([1_i64, 2_i64, 3_i64, 4_i64])
          list_to_i64_arrays(r["rng_neg"].as(ListArray))[0].should eq([5_i64, 3_i64])
          list_to_i64_arrays(r["gs"].as(ListArray))[0].should eq([1_i64, 2_i64, 3_i64, 4_i64])
          list_to_i64_arrays(r["gs_step"].as(ListArray))[0].should eq([1_i64, 3_i64, 5_i64])
        ensure
          results.each(&.release)
        end

        # Verify flatten() and recursive cardinality() on 2D List<List<Int64>>
        inner_lists = ListArray.from_int64_lists([[1_i64, 2_i64], [3_i64], nil, [4_i64, 5_i64]], pool: pool)
        lb = ListArrayBuilder.new(3, pool: pool)
        lb.append_list(2) # row 0: [[1, 2], [3]]
        lb.append_list(2) # row 1: [nil, [4, 5]]
        lb.append_null    # row 2: nil
        nested_2d = lb.finish(inner_lists)
        begin
          flat_udf = session.udf?("flatten").not_nil!
          card_udf = session.udf?("cardinality").not_nil!
          flat = flat_udf.invoke([nested_2d.as(ColumnArray)], pool).as(ListArray)
          card = card_udf.invoke([nested_2d.as(ColumnArray)], pool).as(Int64Array)
          begin
            list_to_i64_arrays(flat).should eq([[1_i64, 2_i64, 3_i64], [4_i64, 5_i64], nil])
            card.to_a.should eq([3_i64, 2_i64, nil])
          ensure
            flat.release
            card.release
          end
        ensure
          nested_2d.release
        end
      ensure
        batch.release
      end
    end
  end

  it "executes struct, named_struct, struct_extract, map, map_keys, map_values, map_extract with zero leaks" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      schema = Schema.new([
        Field.new("k", DataType.utf8_view, nullable: true),
        Field.new("v1", DataType.int64, nullable: true),
        Field.new("v2", DataType.int64, nullable: true),
      ])
      ks = Utf8ViewArray.from_nullable(["alpha", "beta"], pool: pool)
      v1s = Int64Array.from_nullable([10_i64, 20_i64], pool: pool)
      v2s = Int64Array.from_nullable([100_i64, 200_i64], pool: pool)
      batch = RecordBatch.new(schema, [ks.as(ColumnArray), v1s.as(ColumnArray), v2s.as(ColumnArray)])
      begin
        session.register_batches("kv", schema, [batch])

        sql = <<-SQL
          SELECT
            struct(v1, v2) AS pos_s,
            named_struct('x', v1, 'y', v2) AS nom_s,
            struct_extract(named_struct('x', v1, 'y', v2), 'y') AS ext_y,
            struct_extract(struct(v1, v2), 1) AS ext_1,
            map(make_array(k, 'other'), make_array(v1, v2)) AS m_list,
            map(k, v1, 'other', v2) AS m_pairs,
            map_keys(map(k, v1, 'other', v2)) AS mk,
            map_values(map(k, v1, 'other', v2)) AS mv,
            map_extract(map(k, v1, 'other', v2), 'alpha') AS me_alpha,
            element_at(map(k, v1, 'other', v2), 'other') AS ea_other,
            cardinality(map(k, v1, 'other', v2)) AS m_card
          FROM kv
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          pos_s = r["pos_s"].as(StructArray)
          pos_s.field_names.should eq(["c0", "c1"])
          pos_s.child("c0").as(Int64Array).to_a.should eq([10_i64, 20_i64])

          nom_s = r["nom_s"].as(StructArray)
          nom_s.field_names.should eq(["x", "y"])
          nom_s.child("x").as(Int64Array).to_a.should eq([10_i64, 20_i64])
          nom_s.child("y").as(Int64Array).to_a.should eq([100_i64, 200_i64])

          r["ext_y"].as(Int64Array).to_a.should eq([100_i64, 200_i64])
          r["ext_1"].as(Int64Array).to_a.should eq([10_i64, 20_i64])
        ensure
          results.each(&.release)
        end

        # Verify heterogeneous struct_extract resolves non-first field's actual DataType!
        het_res = session.collect(session.sql("SELECT struct_extract(named_struct('name', k, 'age', v1), 'age') AS age, struct_extract(named_struct('name', k, 'age', v1), 2) AS age2 FROM kv"))
        begin
          het_res[0]["age"].as(Int64Array).to_a.should eq([10_i64, 20_i64])
          het_res[0]["age2"].as(Int64Array).to_a.should eq([10_i64, 20_i64])
        ensure
          het_res.each(&.release)
        end

        # Re-run map assertions (already verified above)
        results2 = session.collect(session.sql(sql))
        begin
          r = results2[0]
          r["m_list"].as(MapArray).length.should eq(2)
          r["m_pairs"].as(MapArray).length.should eq(2)
          list_to_str_arrays(r["mk"].as(ListArray)).should eq([["alpha", "other"], ["beta", "other"]])
          list_to_i64_arrays(r["mv"].as(ListArray)).should eq([[10_i64, 100_i64], [20_i64, 200_i64]])
          list_to_i64_arrays(r["me_alpha"].as(ListArray)).should eq([[10_i64], [] of Int64?])
          r["ea_other"].as(Int64Array).to_a.should eq([100_i64, 200_i64])
          r["m_card"].as(Int64Array).to_a.should eq([2_i64, 2_i64])
        ensure
          results2.each(&.release)
        end

        # Verify struct_extract propagates struct-level NULLs cleanly!
        c0 = Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool)
        c1 = Utf8ViewArray.from_values(["a", "b", "c"], pool: pool)
        s_valid = ValidityBitmap.from_bools([true, false, true], pool: pool)
        nullable_struct = StructArray.new(["id", "label"], [c0.as(ColumnArray), c1.as(ColumnArray)], 3, s_valid)
        fname = ConstantArray.new(Utf8ViewArray.from_values(["label"], pool: pool), 3)
        begin
          se_udf = session.udf?("struct_extract").not_nil!
          ext = se_udf.invoke([nullable_struct.as(ColumnArray), fname.as(ColumnArray)], pool).as(Utf8ViewArray)
          begin
            ext.to_a.should eq(["a", nil, "c"])
          ensure
            ext.release
          end
        ensure
          nullable_struct.release
          fname.release
        end

        # Verify edge cases & error paths with zero MemoryPool leaks
        # 1. array_sort with NULLS FIRST / NULLS LAST
        sort_udf = session.udf?("array_sort").not_nil!
        vals = Int64Array.from_nullable([3_i64, nil, 1_i64, 2_i64], pool: pool)
        lb = ListArrayBuilder.new(1, pool: pool)
        lb.append_list(4)
        l_with_null = lb.finish(vals)
        ord_asc = ConstantArray.new(Utf8ViewArray.from_values(["ASC"], pool: pool), 1)
        nf = ConstantArray.new(Utf8ViewArray.from_values(["NULLS FIRST"], pool: pool), 1)
        nl = ConstantArray.new(Utf8ViewArray.from_values(["NULLS LAST"], pool: pool), 1)
        begin
          r_nf = sort_udf.invoke([l_with_null.as(ColumnArray), ord_asc.as(ColumnArray), nf.as(ColumnArray)], pool).as(ListArray)
          r_nl = sort_udf.invoke([l_with_null.as(ColumnArray), ord_asc.as(ColumnArray), nl.as(ColumnArray)], pool).as(ListArray)
          begin
            list_to_i64_arrays(r_nf).should eq([[nil, 1_i64, 2_i64, 3_i64]])
            list_to_i64_arrays(r_nl).should eq([[1_i64, 2_i64, 3_i64, nil]])
          ensure
            r_nf.release
            r_nl.release
          end
        ensure
          l_with_null.release
          ord_asc.release
          nf.release
          nl.release
        end

        # 2. 1-arg range(4) & 0-arg make_array()
        range_res = session.collect(session.sql("SELECT range(4) AS r4, make_array() AS empty_arr"))
        begin
          list_to_i64_arrays(range_res[0]["r4"].as(ListArray)).should eq([[0_i64, 1_i64, 2_i64, 3_i64]])
          range_res[0]["empty_arr"].as(ListArray).list_length(0).should eq(0)
        ensure
          range_res.each(&.release)
        end

        # 3. Error paths (stride=0, step=0, map length mismatch) must not leak
        expect_raises(ArgumentError, /step cannot be 0/) do
          session.collect(session.sql("SELECT range(1, 5, 0) AS bad"))
        end
        expect_raises(ArgumentError, /stride cannot be 0/) do
          session.collect(session.sql("SELECT array_slice(make_array(1, 2, 3), 1, 2, 0) AS bad"))
        end
        expect_raises(ArgumentError, /keys length/) do
          session.collect(session.sql("SELECT map(make_array('a', 'b'), make_array(1)) AS bad"))
        end
      ensure
        batch.release
      end
    end
  end
end
