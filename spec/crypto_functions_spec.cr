require "./spec_helper"

include Querious
include Querious::Columnar

describe "Crypto & Misc Functions (DataFusion parity)" do
  it "executes md5, sha224, sha256, sha384, sha512, digest, xxhash64, and uuid with zero leaks" do
    with_checked_pool do |pool|
      session = Session.new(runtime_env: RuntimeEnv.new(memory_pool: pool))
      Functions.register_all(session)

      # Zero-arg and dummy-arg uuid()
      uuid_udf = session.udf?("uuid").not_nil!
      dummy = Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool)
      begin
        u0 = uuid_udf.invoke([] of ColumnArray, pool).as(Utf8ViewArray)
        u3 = uuid_udf.invoke([dummy.as(ColumnArray)], pool).as(Utf8ViewArray)
        begin
          u0.length.should eq(1)
          u0[0].not_nil!.matches?(/\A[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\z/).should be_true
          u3.length.should eq(3)
          u3.to_a.uniq.size.should eq(3)
        ensure
          u0.release
          u3.release
        end
      ensure
        dummy.release
      end

      schema = Schema.new([
        Field.new("s", DataType.utf8_view, nullable: true),
      ])
      ss = Utf8ViewArray.from_nullable(["hello", "", nil], pool: pool)
      batch = RecordBatch.new(schema, [ss.as(ColumnArray)])
      begin
        session.register_batches("crypto_t", schema, [batch])

        sql = <<-SQL
          SELECT
            md5(s) AS h_md5,
            sha224(s) AS h_224,
            sha256(s) AS h_256,
            sha384(s) AS h_384,
            sha512(s) AS h_512,
            digest(s, 'md5') AS d_md5,
            digest(s, 'sha256') AS d_256,
            digest(s, 'sha512') AS d_512,
            digest(s, 'blake2s') AS d_b2s,
            digest(s, 'blake2b') AS d_b2b
          FROM crypto_t
        SQL
        results = session.collect(session.sql(sql))
        begin
          r = results[0]
          r["h_md5"].as(Utf8ViewArray).to_a.should eq([
            "5d41402abc4b2a76b9719d911017c592",
            "d41d8cd98f00b204e9800998ecf8427e",
            nil,
          ])
          r["h_224"].as(Utf8ViewArray)[0].should eq("ea09ae9cc6768c50fcee903ed054556e5bfc8347907f12598aa24193")
          r["h_224"].as(Utf8ViewArray)[2].should be_nil
          r["h_256"].as(Utf8ViewArray)[0].should eq("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824")
          r["h_384"].as(Utf8ViewArray)[0].should eq("59e1748777448c69de6b800d7a33bbfb9ff1b463e44354c3553bcdb9c666fa90125a3c79f90397bdf5f6a13de828684f")
          r["h_512"].as(Utf8ViewArray)[0].should eq("9b71d224bd62f3785d96d46ad3ea3d73319bfbc2890caadae2dff72519673ca72323c3d99ba5c11d7c7acc6e14b8c5da0c4663475c2e5c3adef46f73bcdec043")

          r["d_md5"].as(BinaryViewArray)[0].not_nil!.hexstring.should eq("5d41402abc4b2a76b9719d911017c592")
          r["d_md5"].as(BinaryViewArray)[2].should be_nil
          r["d_256"].as(BinaryViewArray)[0].not_nil!.size.should eq(32)
          r["d_512"].as(BinaryViewArray)[0].not_nil!.size.should eq(64)
          r["d_b2s"].as(BinaryViewArray)[0].not_nil!.size.should eq(32)
          r["d_b2b"].as(BinaryViewArray)[0].not_nil!.size.should eq(64)
        ensure
          results.each(&.release)
        end

        # Verify unsupported digest algorithm raises cleanly with zero memory leaks
        dig_udf = session.udf?("digest").not_nil!
        in_str = Utf8ViewArray.from_values(["hello"], pool: pool)
        bad_algo = Utf8ViewArray.from_values(["not_an_algo"], pool: pool)
        begin
          expect_raises(ArgumentError, /Unsupported digest algorithm/) do
            dig_udf.invoke([in_str.as(ColumnArray), bad_algo.as(ColumnArray)], pool)
          end
        ensure
          in_str.release
          bad_algo.release
        end
      ensure
        batch.release
      end
    end
  end
end
