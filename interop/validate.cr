require "file_utils"
require "json"
require "process"
require "../src/querious-functions"

record QuerySpec,
  id : String,
  category : String,
  sql : String,
  duckdb_sql : String? = nil

enum CellKind
  Null
  Bool
  Num
  Str
end

struct NormCell
  getter kind : CellKind
  getter bool_val : Bool
  getter num_val : Float64
  getter str_val : String

  def initialize(
    @kind : CellKind,
    @bool_val : Bool = false,
    @num_val : Float64 = 0.0,
    @str_val : String = "",
  )
  end

  def self.null : NormCell
    new(CellKind::Null)
  end

  def self.from_bool(v : Bool) : NormCell
    new(CellKind::Bool, bool_val: v)
  end

  def self.from_num(v : Float64) : NormCell
    new(CellKind::Num, num_val: v)
  end

  def self.from_str(v : String) : NormCell
    new(CellKind::Str, str_val: v)
  end

  def self.from_json(v : JSON::Any) : NormCell
    raw = v.raw
    case raw
    when Nil     then null
    when Bool    then from_bool(raw)
    when Int64   then from_num(raw.to_f64)
    when Float64 then from_num(raw)
    when String  then from_str(raw)
    else              from_str(v.to_json)
    end
  end

  def approx_eq?(other : NormCell) : Bool
    return false unless @kind == other.kind
    case @kind
    when .null? then true
    when .bool? then @bool_val == other.bool_val
    when .str?  then @str_val == other.str_val
    when .num?
      return true if @num_val.nan? && other.num_val.nan?
      return @num_val == other.num_val if @num_val.infinite? || other.num_val.infinite?
      diff = (@num_val - other.num_val).abs
      scale = Math.max(1.0, Math.max(@num_val.abs, other.num_val.abs))
      diff <= 1e-6 * scale
    else
      false
    end
  end

  def to_s(io : IO) : Nil
    case @kind
    when .null? then io << "NULL"
    when .bool? then io << @bool_val
    when .num?  then io << @num_val
    when .str?  then io << @str_val.inspect
    end
  end
end

def sql_quote(s : String) : String
  "'" + s.gsub("'", "''") + "'"
end

def duckdb_exec(duckdb_bin : String, db_path : String, sql : String) : Nil
  stdout = IO::Memory.new
  stderr = IO::Memory.new
  status = Process.run(duckdb_bin, [db_path], input: IO::Memory.new(sql), output: stdout, error: stderr)
  unless status.success?
    raise "DuckDB exec failed (exit #{status.exit_code}):\nSTDERR: #{stderr}\nSTDOUT: #{stdout}"
  end
end

def duckdb_query(duckdb_bin : String, db_path : String, sql : String) : Array(Array(NormCell))
  stdout = IO::Memory.new
  stderr = IO::Memory.new
  status = Process.run(duckdb_bin, ["-json", db_path, "-c", sql], output: stdout, error: stderr)
  unless status.success?
    raise "DuckDB query failed (exit #{status.exit_code}): #{stderr}\nSQL: #{sql}"
  end
  raw = stdout.to_s.strip
  return [] of Array(NormCell) if raw.empty? || raw == "[]"
  arr = JSON.parse(raw).as_a
  return [] of Array(NormCell) if arr.empty?

  cols = arr[0].as_h.keys
  arr.map do |row_any|
    h = row_any.as_h
    cols.map { |c| NormCell.from_json(h[c]) }
  end
end

def extract_cell(col : Querious::Columnar::ColumnArray, row : Int32) : NormCell
  if col.is_a?(Querious::Columnar::ConstantArray)
    return extract_cell(col.value, 0)
  end
  return NormCell.null if col.is_a?(Querious::Columnar::NullColumnArray) || col.null?(row)
  case col
  when Querious::Columnar::Int8Array  then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::Int16Array then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::Int32Array
    if col.data_type.kind.date32?
      days = col.raw_value(row).to_i64
      t = Time.unix(days * 86_400_i64)
      NormCell.from_str(t.to_s("%Y-%m-%d"))
    else
      NormCell.from_num(col.raw_value(row).to_f64)
    end
  when Querious::Columnar::Int64Array   then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::UInt8Array   then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::UInt16Array  then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::UInt32Array  then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::UInt64Array  then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::Float32Array then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::Float64Array then NormCell.from_num(col.raw_value(row))
  when Querious::Columnar::BooleanArray then NormCell.from_bool(col.raw_value(row))
  when Querious::Columnar::Utf8ViewArray
    NormCell.from_str(String.new(col.raw_bytes(row)))
  when Querious::Columnar::DictionaryArray
    NormCell.from_str(col.value_string_at(row))
  else
    raise "Unsupported column type in differential extractor: #{col.class}"
  end
end

def querious_query(session : Querious::Session, sql : String) : Array(Array(NormCell))
  batches = session.collect(session.sql(sql))
  rows = [] of Array(NormCell)
  begin
    batches.each do |batch|
      ncols = batch.column_count
      if sel = batch.selection
        sel_ptr = sel.indices_ptr
        sel.length.times do |k|
          r = sel_ptr[k].to_i32
          rows << Array(NormCell).new(ncols) { |c| extract_cell(batch[c], r) }
        end
      else
        batch.physical_row_count.times do |r|
          rows << Array(NormCell).new(ncols) { |c| extract_cell(batch[c], r) }
        end
      end
    end
  ensure
    batches.each(&.release)
  end
  rows
end

def compare_rows(q_rows : Array(Array(NormCell)), d_rows : Array(Array(NormCell))) : String?
  unless q_rows.size == d_rows.size
    return "row count mismatch: querious=#{q_rows.size}, duckdb=#{d_rows.size}"
  end
  q_rows.size.times do |r|
    qr = q_rows[r]
    dr = d_rows[r]
    unless qr.size == dr.size
      return "column count mismatch at row #{r}: querious=#{qr.size}, duckdb=#{dr.size}"
    end
    qr.size.times do |c|
      unless qr[c].approx_eq?(dr[c])
        return "mismatch at row #{r}, col #{c}: querious=#{qr[c]} (#{qr[c].kind}) vs duckdb=#{dr[c]} (#{dr[c].kind})"
      end
    end
  end
  nil
end

def build_i64_array(vals : Array(Int64?), pool : Querious::Columnar::MemoryPool, data_type : Querious::Columnar::DataType = Querious::Columnar::DataType.int64) : Querious::Columnar::ColumnArray
  b = Querious::Columnar::PrimitiveArrayBuilder(Int64).new(vals.size, pool: pool, data_type: data_type)
  vals.each { |v| v.nil? ? b.append_null : b.append(v) }
  b.finish
end

def build_f64_array(vals : Array(Float64?), pool : Querious::Columnar::MemoryPool) : Querious::Columnar::ColumnArray
  b = Querious::Columnar::PrimitiveArrayBuilder(Float64).new(vals.size, pool: pool)
  vals.each { |v| v.nil? ? b.append_null : b.append(v) }
  b.finish
end

def build_str_array(vals : Array(String?), pool : Querious::Columnar::MemoryPool) : Querious::Columnar::ColumnArray
  b = Querious::Columnar::Utf8ViewArrayBuilder.new(vals.size, pool: pool)
  vals.each { |v| v.nil? ? b.append_null : b.append(v) }
  b.finish
end

def build_i64_list_array(vals : Array(Array(Int64)?), pool : Querious::Columnar::MemoryPool) : Querious::Columnar::ColumnArray
  lb = Querious::Columnar::ListArrayBuilder.new(vals.size, pool: pool)
  vb = Querious::Columnar::PrimitiveArrayBuilder(Int64).new(vals.size * 4, pool: pool)
  vals.each do |list|
    if list.nil?
      lb.append_null
    else
      list.each { |x| vb.append(x) }
      lb.append_list(list.size)
    end
  end
  child = vb.finish
  lb.finish(child, Querious::Columnar::DataType.list(Querious::Columnar::DataType.int64))
end

def build_queries : Array(QuerySpec)
  q = [] of QuerySpec
  add = ->(id : String, cat : String, sql : String, duck : String?) do
    q << QuerySpec.new(id, cat, sql, duck)
  end

  # --- 1. String Functions (20 queries) ---
  add.call("str_01_lower", "string", "SELECT id, lower(s) FROM fn_data ORDER BY id", nil)
  add.call("str_02_upper", "string", "SELECT id, upper(s) FROM fn_data ORDER BY id", nil)
  add.call("str_03_length", "string", "SELECT id, length(s), char_length(s) FROM fn_data ORDER BY id", nil)
  add.call("str_04_substr", "string", "SELECT id, substr(s, 2, 4), substring(s, 3) FROM fn_data ORDER BY id", nil)
  add.call("str_05_trim", "string", "SELECT id, trim(s), ltrim(s), rtrim(s) FROM fn_data ORDER BY id", nil)
  add.call("str_06_trim_chars", "string", "SELECT id, trim(s, ' x!'), ltrim(s, ' '), rtrim(s, ' !') FROM fn_data ORDER BY id", nil)
  add.call("str_07_replace", "string", "SELECT id, replace(s, 'a', 'Z') FROM fn_data ORDER BY id", nil)
  add.call("str_08_translate", "string", "SELECT id, translate(s, 'aeiou', '12345') FROM fn_data ORDER BY id", nil)
  add.call("str_09_split_part", "string", "SELECT id, split_part(s2, '-', 1), split_part(s2, '-', 2), split_part(s2, '-', 3) FROM fn_data ORDER BY id", nil)
  add.call("str_10_concat", "string", "SELECT id, concat(s, ':', s2) FROM fn_data ORDER BY id", nil)
  add.call("str_11_concat_ws", "string", "SELECT id, concat_ws('|', s, s2, 'end') FROM fn_data ORDER BY id", nil)
  add.call("str_12_starts_ends", "string", "SELECT id, starts_with(s, '  He'), ends_with(s, '!') FROM fn_data ORDER BY id", nil)
  add.call("str_13_contains", "string", "SELECT id, contains(s, 'o'), contains(s2, 'foo') FROM fn_data ORDER BY id", nil)
  add.call("str_14_reverse", "string", "SELECT id, reverse(s) FROM fn_data ORDER BY id", nil)
  add.call("str_15_left_right", "string", "SELECT id, left(s, 4), right(s, 3) FROM fn_data ORDER BY id", nil)
  add.call("str_16_lpad_rpad", "string", "SELECT id, lpad(s2, 10, '.'), rpad(s2, 10, '*') FROM fn_data ORDER BY id", nil)
  add.call("str_17_repeat", "string", "SELECT id, repeat(s2, 2) FROM fn_data ORDER BY id", nil)
  add.call("str_18_strpos", "string", "SELECT id, strpos(s, 'o'), instr(s2, '-') FROM fn_data ORDER BY id", nil)
  add.call(
    "str_19_ascii_chr",
    "string",
    "SELECT id, ascii(s2) AS c1, chr(65 + id) AS c2 FROM fn_data ORDER BY id",
    "SELECT id, ascii(s2) AS c1, chr(CAST(65 + id AS INTEGER)) AS c2 FROM fn_data ORDER BY id"
  )
  add.call(
    "str_20_octet_bit_lev",
    "string",
    "SELECT id, octet_length(s) AS c1, bit_length(s) AS c2, levenshtein(s2, 'alpha-beta') AS c3 FROM fn_data ORDER BY id",
    "SELECT id, octet_length(encode(s)) AS c1, bit_length(s) AS c2, levenshtein(s2, 'alpha-beta') AS c3 FROM fn_data ORDER BY id"
  )

  # --- 2. Math Functions (15 queries) ---
  add.call("math_01_abs", "math", "SELECT id, abs(i), abs(f) FROM fn_data ORDER BY id", nil)
  add.call("math_02_ceil_floor", "math", "SELECT id, ceil(f), ceiling(f), floor(f) FROM fn_data ORDER BY id", nil)
  add.call("math_03_round", "math", "SELECT id, round(f), round(f, 2) FROM fn_data ORDER BY id", nil)
  add.call("math_04_trunc", "math", "SELECT id, trunc(f) FROM fn_data ORDER BY id", nil)
  add.call("math_05_sqrt_cbrt", "math", "SELECT id, sqrt(f_pos), cbrt(f) FROM fn_data ORDER BY id", nil)
  add.call("math_06_power", "math", "SELECT id, power(f_pos, 2.5), pow(f_pos, 0.5) FROM fn_data ORDER BY id", nil)
  add.call("math_07_logs", "math", "SELECT id, ln(f_pos), log2(f_pos), log10(f_pos) FROM fn_data ORDER BY id", nil)
  add.call("math_08_exp", "math", "SELECT id, exp(f_unit) FROM fn_data ORDER BY id", nil)
  add.call("math_09_trig", "math", "SELECT id, sin(f), cos(f), tan(f_unit) FROM fn_data ORDER BY id", nil)
  add.call("math_10_inv_trig", "math", "SELECT id, asin(f_unit), acos(f_unit), atan(f), atan2(f, f_pos) FROM fn_data ORDER BY id", nil)
  add.call("math_11_signum", "math", "SELECT id, signum(f) FROM fn_data ORDER BY id", "SELECT id, CAST(sign(f) AS DOUBLE) FROM fn_data ORDER BY id")
  add.call("math_12_deg_rad", "math", "SELECT id, degrees(f_unit), radians(f) FROM fn_data ORDER BY id", nil)
  add.call("math_13_greatest_least", "math", "SELECT id, greatest(i, i2, 0), least(i, i2, 100) FROM fn_data ORDER BY id", nil)
  add.call("math_14_gcd_lcm", "math", "SELECT id, gcd(i, i2), lcm(i, i2) FROM fn_data ORDER BY id", nil)
  add.call(
    "math_15_factorial",
    "math",
    "SELECT id, factorial(abs(i)) AS c1 FROM fn_data WHERE abs(i) <= 12 OR i IS NULL ORDER BY id",
    "SELECT id, CAST(factorial(CAST(abs(i) AS INTEGER)) AS BIGINT) AS c1 FROM fn_data WHERE abs(i) <= 12 OR i IS NULL ORDER BY id"
  )

  # --- 3. Datetime Functions (8 queries) ---
  add.call(
    "dt_01_trunc_year_qtr_month",
    "datetime",
    "SELECT id, strftime(date_trunc('year', ts), '%Y-%m-%d %H:%M:%S'), strftime(date_trunc('quarter', ts), '%Y-%m-%d %H:%M:%S'), strftime(date_trunc('month', ts), '%Y-%m-%d %H:%M:%S') FROM fn_data ORDER BY id",
    "SELECT id, strftime(date_trunc('year', ts), '%Y-%m-%d %H:%M:%S'), strftime(date_trunc('quarter', ts), '%Y-%m-%d %H:%M:%S'), strftime(date_trunc('month', ts), '%Y-%m-%d %H:%M:%S') FROM fn_data ORDER BY id"
  )
  add.call(
    "dt_02_trunc_week_day_hour",
    "datetime",
    "SELECT id, strftime(date_trunc('week', ts), '%Y-%m-%d %H:%M:%S'), strftime(date_trunc('day', ts), '%Y-%m-%d %H:%M:%S'), strftime(date_trunc('hour', ts), '%Y-%m-%d %H:%M:%S') FROM fn_data ORDER BY id",
    "SELECT id, strftime(date_trunc('week', ts), '%Y-%m-%d %H:%M:%S'), strftime(date_trunc('day', ts), '%Y-%m-%d %H:%M:%S'), strftime(date_trunc('hour', ts), '%Y-%m-%d %H:%M:%S') FROM fn_data ORDER BY id"
  )
  add.call(
    "dt_03_trunc_min_sec",
    "datetime",
    "SELECT id, strftime(date_trunc('minute', ts), '%Y-%m-%d %H:%M:%S'), strftime(date_trunc('second', ts), '%Y-%m-%d %H:%M:%S') FROM fn_data ORDER BY id",
    "SELECT id, strftime(date_trunc('minute', ts), '%Y-%m-%d %H:%M:%S'), strftime(date_trunc('second', ts), '%Y-%m-%d %H:%M:%S') FROM fn_data ORDER BY id"
  )
  add.call(
    "dt_04_date_part_ymd",
    "datetime",
    "SELECT id, date_part('year', ts), date_part('quarter', ts), date_part('month', ts), date_part('day', ts) FROM fn_data ORDER BY id",
    nil
  )
  add.call(
    "dt_05_extract_hms",
    "datetime",
    "SELECT id, extract('hour', ts), extract('minute', ts), extract('second', ts) FROM fn_data ORDER BY id",
    "SELECT id, date_part('hour', ts), date_part('minute', ts), date_part('second', ts) FROM fn_data ORDER BY id"
  )
  add.call(
    "dt_06_date_part_cal",
    "datetime",
    "SELECT id, date_part('dow', ts), date_part('isodow', ts), date_part('doy', ts), date_part('week', ts) FROM fn_data ORDER BY id",
    nil
  )
  add.call(
    "dt_07_extract_epoch",
    "datetime",
    "SELECT id, extract('epoch', ts) FROM fn_data ORDER BY id",
    "SELECT id, CAST(epoch(ts) AS BIGINT) FROM fn_data ORDER BY id"
  )
  add.call(
    "dt_08_make_date_strftime",
    "datetime",
    "SELECT id, make_date(2024, id, 15), strftime(ts, '%Y/%m/%d') FROM fn_data ORDER BY id",
    "SELECT id, strftime(make_date(2024, CAST(id AS INTEGER), 15), '%Y-%m-%d'), strftime(ts, '%Y/%m/%d') FROM fn_data ORDER BY id"
  )

  # --- 4. JSON Functions (7 queries) ---
  add.call(
    "json_01_get_str",
    "json",
    "SELECT id, json_get_str(jdoc, '$.user.name'), json_get_str(jdoc, '$.missing') FROM fn_data ORDER BY id",
    "SELECT id, json_extract_string(jdoc, '$.user.name'), json_extract_string(jdoc, '$.missing') FROM fn_data ORDER BY id"
  )
  add.call(
    "json_02_get_int",
    "json",
    "SELECT id, json_get_int(jdoc, '$.user.age'), json_get_int(jdoc, '$.scores[1]') FROM fn_data ORDER BY id",
    "SELECT id, CAST(json_extract(jdoc, '$.user.age') AS BIGINT), CAST(json_extract(jdoc, '$.scores[1]') AS BIGINT) FROM fn_data ORDER BY id"
  )
  add.call(
    "json_03_get_float",
    "json",
    "SELECT id, json_get_float(jdoc, '$.price') FROM fn_data ORDER BY id",
    "SELECT id, CAST(json_extract(jdoc, '$.price') AS DOUBLE) FROM fn_data ORDER BY id"
  )
  add.call(
    "json_04_get_bool",
    "json",
    "SELECT id, json_get_bool(jdoc, '$.active') FROM fn_data ORDER BY id",
    "SELECT id, CAST(json_extract(jdoc, '$.active') AS BOOLEAN) FROM fn_data ORDER BY id"
  )
  add.call(
    "json_05_get_raw",
    "json",
    "SELECT id, json_get(jdoc, '$.scores[0]'), json_get(jdoc, '$.active') FROM fn_data ORDER BY id",
    "SELECT id, CAST(json_extract(jdoc, '$.scores[0]') AS VARCHAR), CAST(json_extract(jdoc, '$.active') AS VARCHAR) FROM fn_data ORDER BY id"
  )
  add.call(
    "json_06_length_array",
    "json",
    "SELECT id, json_length(jdoc, '$.scores') FROM fn_data ORDER BY id",
    "SELECT id, CAST(json_array_length(jdoc, '$.scores') AS BIGINT) FROM fn_data ORDER BY id"
  )
  add.call(
    "json_07_length_object",
    "json",
    "SELECT id, json_length(jdoc) FROM fn_data ORDER BY id",
    "SELECT id, CAST(len(json_keys(jdoc)) AS BIGINT) FROM fn_data ORDER BY id"
  )

  # --- 5. Regex Functions (5 queries) ---
  add.call(
    "re_01_like",
    "regex",
    "SELECT id, regexp_like(s, '[0-9]+'), regexp_like(s, 'hello', 'i') FROM fn_data ORDER BY id",
    "SELECT id, regexp_matches(s, '[0-9]+'), regexp_matches(s, 'hello', 'i') FROM fn_data ORDER BY id"
  )
  add.call(
    "re_02_match",
    "regex",
    "SELECT id, regexp_match(s2, '^[a-z]+-[a-z]+') FROM fn_data ORDER BY id",
    "SELECT id, regexp_matches(s2, '^[a-z]+-[a-z]+') FROM fn_data ORDER BY id"
  )
  add.call(
    "re_03_replace_global",
    "regex",
    "SELECT id, regexp_replace(s, '[aeiou]', '_', 'g') FROM fn_data ORDER BY id",
    "SELECT id, regexp_replace(s, '[aeiou]', '_', 'g') FROM fn_data ORDER BY id"
  )
  add.call(
    "re_04_replace_first",
    "regex",
    "SELECT id, regexp_replace(s, '[a-z]+', 'WORD', 'c') FROM fn_data ORDER BY id",
    "SELECT id, regexp_replace(s, '[a-z]+', 'WORD') FROM fn_data ORDER BY id"
  )
  add.call(
    "re_05_extract",
    "regex",
    "SELECT id, regexp_extract(s2, '([a-z]+)-([a-z]+)', 2) FROM fn_data ORDER BY id",
    "SELECT id, NULLIF(regexp_extract(s2, '([a-z]+)-([a-z]+)', 2), '') FROM fn_data ORDER BY id"
  )

  # --- 6. Crypto & Encoding Functions (4 queries) ---
  add.call("crypto_01_md5", "crypto", "SELECT id, md5(s), md5(s2) FROM fn_data ORDER BY id", nil)
  add.call("crypto_02_sha256", "crypto", "SELECT id, sha256(s), sha256(s2) FROM fn_data ORDER BY id", nil)
  add.call(
    "crypto_03_encode_hex",
    "crypto",
    "SELECT id, encode(s2, 'hex') FROM fn_data ORDER BY id",
    "SELECT id, lower(hex(encode(s2))) FROM fn_data ORDER BY id"
  )
  add.call(
    "crypto_04_encode_base64",
    "crypto",
    "SELECT id, encode(s2, 'base64') FROM fn_data ORDER BY id",
    "SELECT id, base64(encode(s2)) FROM fn_data ORDER BY id"
  )

  # --- 7. Nested / Array Functions (5 queries) ---
  add.call(
    "arr_01_length_card",
    "array",
    "SELECT id, array_length(arr) AS c1, cardinality(arr) AS c2 FROM fn_data ORDER BY id",
    "SELECT id, CAST(len(arr) AS BIGINT) AS c1, CAST(len(arr) AS BIGINT) AS c2 FROM fn_data ORDER BY id"
  )
  add.call(
    "arr_02_contains",
    "array",
    "SELECT id, array_contains(arr, 20), array_has(arr, 99) FROM fn_data ORDER BY id",
    "SELECT id, list_contains(arr, 20), list_contains(arr, 99) FROM fn_data ORDER BY id"
  )
  add.call(
    "arr_03_element_at",
    "array",
    "SELECT id, element_at(arr, 2) FROM fn_data ORDER BY id",
    "SELECT id, list_extract(arr, 2) FROM fn_data ORDER BY id"
  )
  add.call(
    "arr_04_position",
    "array",
    "SELECT id, array_position(arr, 20) FROM fn_data ORDER BY id",
    "SELECT id, CASE WHEN arr IS NULL THEN NULL ELSE NULLIF(CAST(list_position(arr, 20) AS BIGINT), 0) END FROM fn_data ORDER BY id"
  )
  add.call(
    "arr_05_to_string",
    "array",
    "SELECT id, array_to_string(arr, ',') FROM fn_data ORDER BY id",
    "SELECT id, array_to_string(arr, ',') FROM fn_data ORDER BY id"
  )

  q
end

duckdb_bin = Process.find_executable("duckdb") || raise "duckdb binary not found in PATH"
puts "=== querious-functions External Differential Validation (DuckDB) ==="
puts "  DuckDB: #{duckdb_bin}"

work_dir = File.tempname("querious_functions_interop")
Dir.mkdir_p(work_dir)
db_path = File.join(work_dir, "functions.duckdb")

pool = Querious::Columnar::MemoryPool.new

begin
  # 8 deterministic rows covering normal values, edge cases, and NULLs in every column
  rows = [
    {
      1_i64,
      "  Hello World 42!  ".as(String?),
      "alpha-beta-gamma".as(String?),
      -12_i64.as(Int64?),
      18_i64.as(Int64?),
      -3.74.as(Float64?),
      16.0.as(Float64?),
      0.5.as(Float64?),
      Time.utc(2024, 2, 29, 14, 35, 22).as(Time?),
      %({"user":{"name":"Alice","age":30},"price":19.95,"active":true,"scores":[10,20,30]}).as(String?),
      [10_i64, 20_i64, 30_i64].as(Array(Int64)?),
    },
    {
      2_i64,
      "banana apple".as(String?),
      "foo-bar".as(String?),
      6_i64.as(Int64?),
      9_i64.as(Int64?),
      2.34.as(Float64?),
      2.25.as(Float64?),
      -0.25.as(Float64?),
      Time.utc(2023, 1, 1, 0, 0, 0).as(Time?),
      %({"user":{"name":"Bob","age":25},"price":0.5,"active":false,"scores":[5,15]}).as(String?),
      [5_i64, 15_i64, 20_i64, 25_i64].as(Array(Int64)?),
    },
    {
      3_i64,
      "xxxQuerious!!!".as(String?),
      "one-two-three-four".as(String?),
      0_i64.as(Int64?),
      5_i64.as(Int64?),
      0.0.as(Float64?),
      100.0.as(Float64?),
      0.0.as(Float64?),
      Time.utc(2024, 7, 4, 23, 59, 59).as(Time?),
      %({"user":{"name":"Carol","age":41},"price":100.25,"active":true,"scores":[]}).as(String?),
      ([] of Int64).as(Array(Int64)?),
    },
    {
      4_i64,
      "  hello 2025".as(String?),
      "single".as(String?),
      7_i64.as(Int64?),
      -14_i64.as(Int64?),
      9.876.as(Float64?),
      1.0.as(Float64?),
      0.85.as(Float64?),
      Time.utc(2025, 11, 15, 8, 12, 45).as(Time?),
      %({"user":{"name":"Dave","age":18},"price":-4.5,"active":false,"scores":[42,99,100]}).as(String?),
      [99_i64].as(Array(Int64)?),
    },
    {
      5_i64,
      "".as(String?),
      "a-b".as(String?),
      5_i64.as(Int64?),
      0_i64.as(Int64?),
      -0.123.as(Float64?),
      8.0.as(Float64?),
      -0.75.as(Float64?),
      Time.utc(2024, 12, 31, 18, 30, 0).as(Time?),
      %({"user":{"name":"Eve","age":0},"price":3.14159,"active":true,"scores":[20,20]}).as(String?),
      [20_i64, 20_i64].as(Array(Int64)?),
    },
    {
      6_i64,
      "12345".as(String?),
      "".as(String?),
      10_i64.as(Int64?),
      15_i64.as(Int64?),
      42.68.as(Float64?),
      64.0.as(Float64?),
      0.2.as(Float64?),
      Time.utc(2024, 5, 6, 12, 0, 1).as(Time?),
      %({"user":{"name":"Frank"},"price":7.0,"active":true,"scores":[1,2,3,4]}).as(String?),
      [1_i64, 2_i64, 3_i64, 4_i64].as(Array(Int64)?),
    },
    {
      7_i64,
      "  HeLLo!  ".as(String?),
      "foo-bar-baz".as(String?),
      nil.as(Int64?),
      12_i64.as(Int64?),
      nil.as(Float64?),
      nil.as(Float64?),
      nil.as(Float64?),
      nil.as(Time?),
      nil.as(String?),
      nil.as(Array(Int64)?),
    },
    {
      8_i64,
      nil.as(String?),
      nil.as(String?),
      4_i64.as(Int64?),
      nil.as(Int64?),
      -7.25.as(Float64?),
      4.0.as(Float64?),
      0.1.as(Float64?),
      Time.utc(2024, 10, 20, 6, 45, 30).as(Time?),
      %({"user":{"name":"Grace","age":55},"price":12.5,"active":false,"scores":[7,20]}).as(String?),
      [7_i64, 20_i64].as(Array(Int64)?),
    },
  ]

  # Populate DuckDB
  ddl = String.build do |io|
    io.puts "CREATE TABLE fn_data (id BIGINT, s VARCHAR, s2 VARCHAR, i BIGINT, i2 BIGINT, f DOUBLE, f_pos DOUBLE, f_unit DOUBLE, ts TIMESTAMP, jdoc VARCHAR, arr BIGINT[]);"
    rows.each do |r|
      ts_sql = if t = r[8]
                 "TIMESTAMP '#{t.to_s("%Y-%m-%d %H:%M:%S")}'"
               else
                 "NULL"
               end
      arr_sql = if a = r[10]
                  "CAST([#{a.join(", ")}] AS BIGINT[])"
                else
                  "NULL"
                end
      io.puts "INSERT INTO fn_data VALUES (" \
              "#{r[0]}, " \
              "#{r[1] ? sql_quote(r[1].not_nil!) : "NULL"}, " \
              "#{r[2] ? sql_quote(r[2].not_nil!) : "NULL"}, " \
              "#{r[3] || "NULL"}, " \
              "#{r[4] || "NULL"}, " \
              "#{r[5] || "NULL"}, " \
              "#{r[6] || "NULL"}, " \
              "#{r[7] || "NULL"}, " \
              "#{ts_sql}, " \
              "#{r[9] ? sql_quote(r[9].not_nil!) : "NULL"}, " \
              "#{arr_sql});"
    end
  end
  duckdb_exec(duckdb_bin, db_path, ddl)

  # Populate Querious MemTable
  session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
  session.register_builtin_functions

  ts_dt = Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond)
  arr_dt = Querious::Columnar::DataType.list(Querious::Columnar::DataType.int64)
  schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64),
    Querious::Columnar::Field.new("s", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("s2", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("i", Querious::Columnar::DataType.int64, nullable: true),
    Querious::Columnar::Field.new("i2", Querious::Columnar::DataType.int64, nullable: true),
    Querious::Columnar::Field.new("f", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("f_pos", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("f_unit", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("ts", ts_dt, nullable: true),
    Querious::Columnar::Field.new("jdoc", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("arr", arr_dt, nullable: true),
  ])

  batch = Querious::Columnar::RecordBatch.new(schema, [
    build_i64_array(rows.map { |r| r[0].as(Int64?) }, pool),
    build_str_array(rows.map { |r| r[1] }, pool),
    build_str_array(rows.map { |r| r[2] }, pool),
    build_i64_array(rows.map { |r| r[3] }, pool),
    build_i64_array(rows.map { |r| r[4] }, pool),
    build_f64_array(rows.map { |r| r[5] }, pool),
    build_f64_array(rows.map { |r| r[6] }, pool),
    build_f64_array(rows.map { |r| r[7] }, pool),
    build_i64_array(rows.map { |r| r[8].try(&.to_unix_ns.to_i64) }, pool, ts_dt),
    build_str_array(rows.map { |r| r[9] }, pool),
    build_i64_list_array(rows.map { |r| r[10] }, pool),
  ] of Querious::Columnar::ColumnArray, rows.size)

  tbl = session.register_batches("fn_data", schema, [batch])

  begin
    queries = build_queries
    passed = 0
    failures = [] of String

    queries.each do |spec|
      begin
        q_rows = querious_query(session, spec.sql)
        d_rows = duckdb_query(duckdb_bin, db_path, spec.duckdb_sql || spec.sql)
        if err = compare_rows(q_rows, d_rows)
          failures << "[FAIL] #{spec.id} (#{spec.category}): #{err}\n  Q-SQL: #{spec.sql}\n  D-SQL: #{spec.duckdb_sql || spec.sql}"
        else
          passed += 1
        end
      rescue ex
        failures << "[ERROR] #{spec.id} (#{spec.category}): #{ex.class}: #{ex.message}\n  SQL: #{spec.sql}"
      end
    end

    puts "  Queries executed: #{queries.size} | Passed: #{passed} | Failed: #{failures.size}"
    unless failures.empty?
      failures.each { |f| STDERR.puts f }
      raise "querious-functions differential validation failed on #{failures.size}/#{queries.size} queries"
    end
  ensure
    tbl.release
  end

  unless pool.used_bytes == 0_i64 && pool.live_allocations == 0_i64
    raise "MemoryPool leak detected: used_bytes=#{pool.used_bytes}, live_allocations=#{pool.live_allocations}"
  end
  puts "  [PASS] All #{build_queries.size} differential SQL queries matched DuckDB cell-for-cell!"
  puts "  [PASS] Zero MemoryPool leaks (used_bytes=0, live_allocations=0)"
ensure
  FileUtils.rm_rf(work_dir)
end

puts "PASS: querious-functions DuckDB differential SQL validation succeeded!"
