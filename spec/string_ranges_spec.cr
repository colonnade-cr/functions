require "./spec_helper"

# Runs `sql` on `texts` and returns its first column.
private def evaluate(sql : String, texts : Array(String?)) : Array(String? | Bool?)
  result = [] of String? | Bool?
  with_checked_pool do |pool|
    session = Colonnade::Session.new(runtime_env: Colonnade::RuntimeEnv.new(memory_pool: pool))
    Colonnade::Functions.register_all(session)
    schema = Arrow::Schema.new([Arrow::Field.new("s", Arrow::DataType.utf8_view, nullable: true)])
    batch = Arrow::RecordBatch.new(schema, [Arrow::Utf8ViewArray.from_nullable(texts, pool: pool).as(Arrow::ColumnArray)])
    session.register_batches("t", schema, [batch])
    session.collect(session.sql(sql)).each do |rows|
      case column = rows[0]
      when Arrow::Utf8ViewArray then result.concat(column.to_a)
      when Arrow::BooleanArray  then result.concat(column.to_a)
      end
      rows.release
    end
    batch.release
  end
  result
end

private TEXTS = ["", "a", "hello world, this is long", "héllo wörld ünd mehr", "日本語テキスト", "ab\u{1F600}cd", nil] of String?

describe "functions on parts of strings" do
  it "counts characters, not bytes, in substr, left and right" do
    [-30, -3, -1, 0, 1, 2, 5, 13, 40].each do |start|
      expected = TEXTS.map do |text|
        next unless text
        from = start > 0 ? start - 1 : start < 0 ? Math.max(0, text.size + start) : 0
        text[from..]? || ""
      end
      evaluate("SELECT substr(s, #{start}) AS r FROM t", TEXTS).should eq(expected)

      [-1, 0, 1, 3, 100].each do |count|
        expected = TEXTS.map do |text|
          next unless text
          from = start > 0 ? start - 1 : start < 0 ? Math.max(0, text.size + start) : 0
          size = start == 0 ? count - 1 : count
          size > 0 ? text[from, size]? || "" : ""
        end
        evaluate("SELECT substr(s, #{start}, #{count}) AS r FROM t", TEXTS).should eq(expected)
      end

      size = ->(text : String) { start < 0 ? Math.max(0, text.size + start) : Math.min(start, text.size) }
      evaluate("SELECT left(s, #{start}) AS r FROM t", TEXTS).should eq(TEXTS.map { |text| text && text[0, size.call(text)] })
      evaluate("SELECT right(s, #{start}) AS r FROM t", TEXTS).should eq(TEXTS.map { |text| text && text[text.size - size.call(text)..] })
    end
  end

  it "accepts positions and sizes beyond 32 bits" do
    evaluate("SELECT substr(s, 2, 9999999999) AS r FROM t", ["abc"] of String?).should eq(["bc"])
    evaluate("SELECT substr(s, 9999999999) AS r FROM t", ["abc"] of String?).should eq([""])
    evaluate("SELECT left(s, 9999999999) AS r FROM t", ["äbc"] of String?).should eq(["äbc"])
    evaluate("SELECT right(s, -9999999999) AS r FROM t", ["abc"] of String?).should eq([""])
  end

  it "finds parts at the start, at the end and anywhere" do
    ["", "a", "h", "hé", "llo", "long", "本語", "ト", "aab", "hello world, this is long and more"].each do |part|
      texts = TEXTS + ["aaab", "baaaab", part] of String?
      evaluate("SELECT starts_with(s, '#{part}') AS r FROM t", texts).should eq(texts.map(&.try(&.starts_with?(part))))
      evaluate("SELECT ends_with(s, '#{part}') AS r FROM t", texts).should eq(texts.map(&.try(&.ends_with?(part))))
      evaluate("SELECT contains(s, '#{part}') AS r FROM t", texts).should eq(texts.map(&.try(&.includes?(part))))
    end
  end
end
