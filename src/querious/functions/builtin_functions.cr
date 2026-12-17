require "json"
require "digest/sha256"
require "querious-engine"
require "./observability"

module Querious
  # Standard SQL, JSON, String, Date/Time, Math, Hash, and Streaming Approximate
  # Sketch library for Querious.
  module Functions
    # ------------------------------------------------------------------
    # Pure-Crystal XXHash64 (canonical specification, zero dependencies)
    # ------------------------------------------------------------------
    private XXH_PRIME64_1 = 0x9E3779B185EBCA87_u64
    private XXH_PRIME64_2 = 0xC2B2AE3D27D4EB4F_u64
    private XXH_PRIME64_3 = 0x165667B19E3779F9_u64
    private XXH_PRIME64_4 = 0x85EBCA77C2B2AE63_u64
    private XXH_PRIME64_5 = 0x27D4EB2F165667C5_u64

    @[AlwaysInline]
    private def self.rotl64(x : UInt64, r : Int32) : UInt64
      (x << r) | (x >> (64 - r))
    end

    @[AlwaysInline]
    private def self.xxh64_round(acc : UInt64, input : UInt64) : UInt64
      acc = acc &+ (input &* XXH_PRIME64_2)
      acc = rotl64(acc, 31)
      acc &* XXH_PRIME64_1
    end

    @[AlwaysInline]
    private def self.xxh64_merge_round(acc : UInt64, val : UInt64) : UInt64
      v = xxh64_round(0_u64, val)
      acc ^= v
      (acc &* XXH_PRIME64_1) &+ XXH_PRIME64_4
    end

    @[AlwaysInline]
    private def self.read_u64_le(ptr : Pointer(UInt8), off : Int32) : UInt64
      ptr[off].to_u64 |
        (ptr[off + 1].to_u64 << 8) |
        (ptr[off + 2].to_u64 << 16) |
        (ptr[off + 3].to_u64 << 24) |
        (ptr[off + 4].to_u64 << 32) |
        (ptr[off + 5].to_u64 << 40) |
        (ptr[off + 6].to_u64 << 48) |
        (ptr[off + 7].to_u64 << 56)
    end

    @[AlwaysInline]
    private def self.read_u32_le(ptr : Pointer(UInt8), off : Int32) : UInt32
      ptr[off].to_u32 |
        (ptr[off + 1].to_u32 << 8) |
        (ptr[off + 2].to_u32 << 16) |
        (ptr[off + 3].to_u32 << 24)
    end

    # Computes the canonical 64-bit XXH64 hash of `bytes` with optional `seed`.
    def self.xxhash64(bytes : Bytes, seed : UInt64 = 0_u64) : UInt64
      ptr = bytes.to_unsafe
      len = bytes.size
      p = 0

      if len >= 32
        v1 = seed &+ XXH_PRIME64_1 &+ XXH_PRIME64_2
        v2 = seed &+ XXH_PRIME64_2
        v3 = seed
        v4 = seed &- XXH_PRIME64_1
        limit = len - 32

        while p <= limit
          v1 = xxh64_round(v1, read_u64_le(ptr, p))
          p += 8
          v2 = xxh64_round(v2, read_u64_le(ptr, p))
          p += 8
          v3 = xxh64_round(v3, read_u64_le(ptr, p))
          p += 8
          v4 = xxh64_round(v4, read_u64_le(ptr, p))
          p += 8
        end

        h64 = rotl64(v1, 1) &+ rotl64(v2, 7) &+ rotl64(v3, 12) &+ rotl64(v4, 18)
        h64 = xxh64_merge_round(h64, v1)
        h64 = xxh64_merge_round(h64, v2)
        h64 = xxh64_merge_round(h64, v3)
        h64 = xxh64_merge_round(h64, v4)
      else
        h64 = seed &+ XXH_PRIME64_5
      end

      h64 = h64 &+ len.to_u64

      while p + 8 <= len
        k1 = xxh64_round(0_u64, read_u64_le(ptr, p))
        h64 ^= k1
        h64 = (rotl64(h64, 27) &* XXH_PRIME64_1) &+ XXH_PRIME64_4
        p += 8
      end

      if p + 4 <= len
        h64 ^= read_u32_le(ptr, p).to_u64 &* XXH_PRIME64_1
        h64 = (rotl64(h64, 23) &* XXH_PRIME64_2) &+ XXH_PRIME64_3
        p += 4
      end

      while p < len
        h64 ^= ptr[p].to_u64 &* XXH_PRIME64_5
        h64 = rotl64(h64, 11) &* XXH_PRIME64_1
        p += 1
      end

      h64 ^= h64 >> 33
      h64 = h64 &* XXH_PRIME64_2
      h64 ^= h64 >> 29
      h64 = h64 &* XXH_PRIME64_3
      h64 ^= h64 >> 32
      h64
    end

    def self.xxhash64(str : String, seed : UInt64 = 0_u64) : UInt64
      xxhash64(str.to_slice, seed)
    end

    # ------------------------------------------------------------------
    # Streaming Approximate Sketches: HyperLogLog (p = 12, 4096 registers)
    # ------------------------------------------------------------------
    class HyperLogLog
      PRECISION = 12
      REGISTERS = 1 << PRECISION # 4096
      Q_BITS    = 64 - PRECISION # 52
      ALPHA_INF = 0.5 / Math.log(2.0)

      getter registers : Slice(UInt8)

      def initialize
        @registers = Slice(UInt8).new(REGISTERS, 0_u8)
      end

      def add_hash(hash : UInt64) : Nil
        idx = (hash >> (64 - PRECISION)).to_i32
        # Place a sentinel 1-bit after the 52 remaining bits so rho <= 53
        w = (hash << PRECISION) | (1_u64 << (PRECISION - 1))
        rho = (w.leading_zeros_count + 1).to_u8
        @registers[idx] = rho if rho > @registers[idx]
      end

      def add(value : String) : Nil
        add_hash(Functions.xxhash64(value.to_slice))
      end

      def add(value : Bytes) : Nil
        add_hash(Functions.xxhash64(value))
      end

      def add(value : Int64) : Nil
        v = value
        add_hash(Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Int64))))
      end

      def add(value : Int32) : Nil
        add(value.to_i64)
      end

      def add(value : UInt64) : Nil
        v = value
        add_hash(Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(UInt64))))
      end

      def add(value : Float64) : Nil
        v = value
        add_hash(Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Float64))))
      end

      def merge(other : HyperLogLog) : self
        other_regs = other.registers
        REGISTERS.times do |i|
          ov = other_regs[i]
          @registers[i] = ov if ov > @registers[i]
        end
        self
      end

      # Improved HyperLogLog cardinality estimator (Ertl 2017):
      # unbiased across all cardinalities with zero threshold discontinuities.
      def estimate : Float64
        counts = StaticArray(Int32, 54).new(0)
        REGISTERS.times do |i|
          r = @registers[i].to_i32
          counts[r] += 1 if r < 54
        end

        m = REGISTERS.to_f64
        return 0.0 if counts[0] == REGISTERS

        z = m * ertl_tau(1.0 - counts[Q_BITS + 1].to_f64 / m)
        Q_BITS.downto(1) do |k|
          z = (z + counts[k].to_f64) * 0.5
        end
        z += m * ertl_sigma(counts[0].to_f64 / m)
        ALPHA_INF * m * m / z
      end

      def reset : Nil
        @registers.fill(0_u8)
      end

      private def ertl_sigma(x : Float64) : Float64
        return Float64::INFINITY if x == 1.0
        y = 1.0
        z = x
        loop do
          x *= x
          z_prev = z
          z += x * y
          y += y
          break if z_prev == z
        end
        z
      end

      private def ertl_tau(x : Float64) : Float64
        return 0.0 if x == 0.0 || x == 1.0
        y = 1.0
        z = 1.0 - x
        loop do
          x = Math.sqrt(x)
          z_prev = z
          y *= 0.5
          z -= (1.0 - x) * (1.0 - x) * y
          break if z_prev == z
        end
        z / 3.0
      end
    end

    # ------------------------------------------------------------------
    # Streaming Approximate Sketches: Merging Centroid T-Digest
    # ------------------------------------------------------------------
    class TDigest
      struct Centroid
        property mean : Float64
        property weight : Float64

        def initialize(@mean : Float64, @weight : Float64 = 1.0)
        end
      end

      getter compression : Float64
      getter min : Float64 = Float64::INFINITY
      getter max : Float64 = -Float64::INFINITY

      @centroids : Array(Centroid)
      @buffer : Array(Centroid)
      @total_weight : Float64 = 0.0
      @max_buffer_size : Int32

      def initialize(@compression : Float64 = 100.0)
        raise ArgumentError.new("TDigest compression must be > 0") if @compression <= 0.0
        @centroids = [] of Centroid
        @buffer = [] of Centroid
        @max_buffer_size = Math.max(500, (@compression * 5.0).to_i32)
      end

      def count : Float64
        @total_weight
      end

      def empty? : Bool
        @total_weight == 0.0
      end

      def add(value : Float64, weight : Float64 = 1.0) : Nil
        return if value.nan? || weight <= 0.0
        @min = value if value < @min
        @max = value if value > @max
        @total_weight += weight
        @buffer << Centroid.new(value, weight)
        compress! if @buffer.size >= @max_buffer_size
      end

      def add(value : Int64 | Int32, weight : Float64 = 1.0) : Nil
        add(value.to_f64, weight)
      end

      def merge(other : TDigest) : self
        return self if other.empty?
        other.compress!
        @min = other.min if other.min < @min
        @max = other.max if other.max > @max
        other.centroids_internal.each do |c|
          @buffer << c
          @total_weight += c.weight
        end
        compress!
        self
      end

      def compress! : Nil
        return if @buffer.empty?

        all = Array(Centroid).new(@centroids.size + @buffer.size)
        all.concat(@centroids)
        all.concat(@buffer)
        @buffer.clear
        @centroids.clear
        return if all.empty?

        all.sort_by!(&.mean)

        total = 0.0
        all.each { |c| total += c.weight }
        @total_weight = total

        cur_mean = all[0].mean
        cur_weight = all[0].weight
        weight_so_far = 0.0
        k_limit = scale_k(0.0) + 1.0
        q_limit = scale_q(k_limit)

        i = 1
        while i < all.size
          c = all[i]
          proposed = weight_so_far + cur_weight + c.weight
          if proposed / total <= q_limit
            new_weight = cur_weight + c.weight
            cur_mean = cur_mean + (c.mean - cur_mean) * (c.weight / new_weight)
            cur_weight = new_weight
          else
            @centroids << Centroid.new(cur_mean, cur_weight)
            weight_so_far += cur_weight
            k_limit = scale_k(weight_so_far / total) + 1.0
            q_limit = scale_q(k_limit)
            cur_mean = c.mean
            cur_weight = c.weight
          end
          i += 1
        end
        @centroids << Centroid.new(cur_mean, cur_weight)
      end

      def quantile(q : Float64) : Float64
        compress!
        return Float64::NAN if @centroids.empty?
        return @min if q <= 0.0
        return @max if q >= 1.0
        return @centroids[0].mean if @centroids.size == 1

        index = q * @total_weight

        first = @centroids[0]
        if index < first.weight * 0.5
          return @min if first.weight <= 1.0
          return @min + (first.mean - @min) * (index / (first.weight * 0.5))
        end

        last = @centroids[-1]
        if index > @total_weight - last.weight * 0.5
          return @max if last.weight <= 1.0
          rem = @total_weight - index
          return @max - (@max - last.mean) * (rem / (last.weight * 0.5))
        end

        weight_so_far = first.weight * 0.5
        i = 0
        while i < @centroids.size - 1
          c1 = @centroids[i]
          c2 = @centroids[i + 1]
          dw = (c1.weight + c2.weight) * 0.5
          if weight_so_far + dw >= index
            frac = dw > 0.0 ? (index - weight_so_far) / dw : 0.5
            return c1.mean + (c2.mean - c1.mean) * frac
          end
          weight_so_far += dw
          i += 1
        end

        last.mean
      end

      def reset : Nil
        @centroids.clear
        @buffer.clear
        @total_weight = 0.0
        @min = Float64::INFINITY
        @max = -Float64::INFINITY
      end

      protected def centroids_internal : Array(Centroid)
        @centroids
      end

      private def scale_k(q : Float64) : Float64
        clamped = q < 0.0 ? 0.0 : (q > 1.0 ? 1.0 : q)
        (@compression / (2.0 * Math::PI)) * Math.asin(2.0 * clamped - 1.0)
      end

      private def scale_q(k : Float64) : Float64
        max_k = @compression * 0.25
        return 1.0 if k >= max_k
        return 0.0 if k <= -max_k
        (Math.sin(2.0 * Math::PI * k / @compression) + 1.0) * 0.5
      end
    end

    # ------------------------------------------------------------------
    # Dynamic-return-type ScalarUDF helper (for polymorphic math/temporal ops)
    # ------------------------------------------------------------------
    class DynamicScalarUDF
      include ScalarUDF

      getter name : String

      @return_type_fn : Proc(Array(Columnar::DataType), Columnar::DataType)
      @nullable : Bool
      @fn : Proc(Array(Columnar::ColumnArray), Columnar::MemoryPool, Columnar::ColumnArray)

      def initialize(
        @name : String,
        @return_type_fn : Proc(Array(Columnar::DataType), Columnar::DataType),
        @nullable : Bool = true,
        &block : Array(Columnar::ColumnArray), Columnar::MemoryPool -> Columnar::ColumnArray
      )
        @fn = block
      end

      def return_type(arg_types : Array(Columnar::DataType)) : Columnar::DataType
        @return_type_fn.call(arg_types)
      end

      def nullable?(arg_nullables : Array(Bool)) : Bool
        @nullable
      end

      def invoke(
        args : Array(Columnar::ColumnArray),
        pool : Columnar::MemoryPool,
      ) : Columnar::ColumnArray
        @fn.call(args, pool)
      end
    end

    # ------------------------------------------------------------------
    # JSON Path Parsing & Navigation
    # ------------------------------------------------------------------
    private struct JsonPathStep
      getter key : String?
      getter index : Int32?

      def initialize(@key : String? = nil, @index : Int32? = nil)
      end
    end

    private def self.parse_json_path(path : String) : Array(JsonPathStep)
      steps = [] of JsonPathStep
      p = path
      if p.starts_with?('$')
        p = p[1..]
      end
      if p.starts_with?('.')
        p = p[1..]
      end
      return steps if p.empty?

      i = 0
      n = p.bytesize
      while i < n
        ch = p.byte_at(i)
        if ch == '.'.ord.to_u8
          i += 1
          next
        elsif ch == '['.ord.to_u8
          close = p.index(']', i + 1)
          return [JsonPathStep.new(index: -1)] unless close
          inner = p[(i + 1)...close].strip
          if (inner.starts_with?('"') && inner.ends_with?('"')) || (inner.starts_with?('\'') && inner.ends_with?('\''))
            steps << JsonPathStep.new(key: inner[1...-1])
          elsif idx = inner.to_i32?
            steps << JsonPathStep.new(index: idx)
          else
            return [JsonPathStep.new(index: -1)]
          end
          i = close + 1
        else
          start = i
          while i < n && p.byte_at(i) != '.'.ord.to_u8 && p.byte_at(i) != '['.ord.to_u8
            i += 1
          end
          steps << JsonPathStep.new(key: p.byte_slice(start, i - start))
        end
      end
      steps
    end

    private def self.traverse_json(root : JSON::Any, steps : Array(JsonPathStep)) : JSON::Any?
      cur = root
      steps.each do |step|
        if k = step.key
          raw = cur.raw
          return nil unless raw.is_a?(Hash)
          nxt = raw[k]?
          return nil unless nxt
          cur = nxt
        elsif idx = step.index
          raw = cur.raw
          return nil unless raw.is_a?(Array)
          return nil if idx < 0 || idx >= raw.size
          cur = raw[idx]
        end
      end
      cur
    end

    private def self.json_extract_any(json_str : String, steps : Array(JsonPathStep)) : JSON::Any?
      parsed = JSON.parse(json_str)
      traverse_json(parsed, steps)
    rescue JSON::ParseException
      nil
    end

    # ------------------------------------------------------------------
    # Column Element Helpers (handles dense arrays and ConstantArray)
    # ------------------------------------------------------------------
    private def self.read_string(arr : Columnar::ColumnArray, row : Int32) : String?
      if arr.is_a?(Columnar::ConstantArray)
        return read_string(arr.value, 0)
      end
      return nil if arr.null?(row)
      case arr
      when Columnar::Utf8ViewArray
        String.new(arr.raw_bytes(row))
      else
        raise TypeError.new("Expected Utf8ViewArray, got #{arr.data_type}")
      end
    end

    private def self.read_int64(arr : Columnar::ColumnArray, row : Int32) : Int64?
      if arr.is_a?(Columnar::ConstantArray)
        return read_int64(arr.value, 0)
      end
      return nil if arr.null?(row)
      case arr
      when Columnar::Int64Array  then arr.raw_value(row)
      when Columnar::Int32Array  then arr.raw_value(row).to_i64
      when Columnar::Int16Array  then arr.raw_value(row).to_i64
      when Columnar::Int8Array   then arr.raw_value(row).to_i64
      when Columnar::UInt64Array then arr.raw_value(row).to_i64
      when Columnar::UInt32Array then arr.raw_value(row).to_i64
      when Columnar::UInt16Array then arr.raw_value(row).to_i64
      when Columnar::UInt8Array  then arr.raw_value(row).to_i64
      else
        raise TypeError.new("Expected integer array, got #{arr.data_type}")
      end
    end

    private def self.read_float64(arr : Columnar::ColumnArray, row : Int32) : Float64?
      if arr.is_a?(Columnar::ConstantArray)
        return read_float64(arr.value, 0)
      end
      return nil if arr.null?(row)
      case arr
      when Columnar::Float64Array then arr.raw_value(row)
      when Columnar::Float32Array then arr.raw_value(row).to_f64
      when Columnar::Int64Array   then arr.raw_value(row).to_f64
      when Columnar::Int32Array   then arr.raw_value(row).to_f64
      when Columnar::Int16Array   then arr.raw_value(row).to_f64
      when Columnar::Int8Array    then arr.raw_value(row).to_f64
      when Columnar::UInt64Array  then arr.raw_value(row).to_f64
      when Columnar::UInt32Array  then arr.raw_value(row).to_f64
      when Columnar::UInt16Array  then arr.raw_value(row).to_f64
      when Columnar::UInt8Array   then arr.raw_value(row).to_f64
      else
        raise TypeError.new("Expected numeric array, got #{arr.data_type}")
      end
    end

    private def self.read_as_string(arr : Columnar::ColumnArray, row : Int32) : String?
      if arr.is_a?(Columnar::ConstantArray)
        return read_as_string(arr.value, 0)
      end
      return nil if arr.null?(row)
      case arr
      when Columnar::Utf8ViewArray then String.new(arr.raw_bytes(row))
      when Columnar::Int64Array    then arr.raw_value(row).to_s
      when Columnar::Int32Array    then arr.raw_value(row).to_s
      when Columnar::Int16Array    then arr.raw_value(row).to_s
      when Columnar::Int8Array     then arr.raw_value(row).to_s
      when Columnar::UInt64Array   then arr.raw_value(row).to_s
      when Columnar::UInt32Array   then arr.raw_value(row).to_s
      when Columnar::UInt16Array   then arr.raw_value(row).to_s
      when Columnar::UInt8Array    then arr.raw_value(row).to_s
      when Columnar::Float64Array  then arr.raw_value(row).to_s
      when Columnar::Float32Array  then arr.raw_value(row).to_s
      when Columnar::BooleanArray  then arr.raw_value(row).to_s
      else
        raise TypeError.new("Cannot convert #{arr.data_type} to string")
      end
    end

    # ------------------------------------------------------------------
    # Date/Time Constants
    # ------------------------------------------------------------------
    private NS_PER_MICRO =         1_000_i64
    private NS_PER_MILLI =     1_000_000_i64
    private NS_PER_SEC   = 1_000_000_000_i64
    private NS_PER_MIN   = 60_i64 * NS_PER_SEC
    private NS_PER_HOUR  = 3_600_i64 * NS_PER_SEC
    private NS_PER_DAY   = 86_400_i64 * NS_PER_SEC

    private def self.truncate_ns(unit : String, ts_ns : Int64) : Int64?
      case unit.downcase
      when "microsecond" then (ts_ns // NS_PER_MICRO) * NS_PER_MICRO
      when "millisecond" then (ts_ns // NS_PER_MILLI) * NS_PER_MILLI
      when "second"      then (ts_ns // NS_PER_SEC) * NS_PER_SEC
      when "minute"      then (ts_ns // NS_PER_MIN) * NS_PER_MIN
      when "hour"        then (ts_ns // NS_PER_HOUR) * NS_PER_HOUR
      when "day"         then (ts_ns // NS_PER_DAY) * NS_PER_DAY
      when "month"
        t = Time.unix_ns(ts_ns)
        Time.utc(t.year, t.month, 1).to_unix_ns.to_i64
      when "year"
        t = Time.unix_ns(ts_ns)
        Time.utc(t.year, 1, 1).to_unix_ns.to_i64
      else
        nil
      end
    end

    private def self.extract_part(part : String, ts_ns : Int64) : Int64?
      t = Time.unix_ns(ts_ns)
      case part.downcase
      when "year"             then t.year.to_i64
      when "month"            then t.month.to_i64
      when "day"              then t.day.to_i64
      when "hour"             then t.hour.to_i64
      when "minute"           then t.minute.to_i64
      when "second"           then t.second.to_i64
      when "millisecond"      then t.millisecond.to_i64
      when "nanosecond"       then t.nanosecond.to_i64
      when "dow", "dayofweek" then t.day_of_week.value.to_i64
      when "doy", "dayofyear" then t.day_of_year.to_i64
      when "epoch"            then t.to_unix
      else                         nil
      end
    end

    # ------------------------------------------------------------------
    # Registration of All Vectorized Built-in Functions
    # ------------------------------------------------------------------
    def self.register_all(session : Session) : Nil
      register_json_functions(session)
      register_string_functions(session)
      register_datetime_functions(session)
      register_math_and_hash_functions(session)
      register_observability_functions(session)
    end

    # ------------------------------------------------------------------
    # 1. JSON Functions
    # ------------------------------------------------------------------
    private def self.register_json_functions(session : Session) : Nil
      session.register_udf("json_get", Columnar::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("json_get expects 2 arguments (json_str, path)") unless args.size == 2
        len = args[0].length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        last_path : String? = nil
        cached_steps = [] of JsonPathStep
        begin
          len.times do |i|
            doc = read_string(args[0], i)
            path = read_string(args[1], i)
            if doc.nil? || path.nil?
              builder.append_null
              next
            end
            if path != last_path
              last_path = path
              cached_steps = parse_json_path(path)
            end
            if val = json_extract_any(doc, cached_steps)
              builder.append(val.to_json)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("json_get_str", Columnar::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("json_get_str expects 2 arguments (json_str, path)") unless args.size == 2
        len = args[0].length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        last_path : String? = nil
        cached_steps = [] of JsonPathStep
        begin
          len.times do |i|
            doc = read_string(args[0], i)
            path = read_string(args[1], i)
            if doc.nil? || path.nil?
              builder.append_null
              next
            end
            if path != last_path
              last_path = path
              cached_steps = parse_json_path(path)
            end
            if val = json_extract_any(doc, cached_steps)
              raw = val.raw
              case raw
              when String
                builder.append(raw)
              when Int64, Float64, Bool
                builder.append(raw.to_s)
              else
                builder.append_null
              end
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("json_get_int", Columnar::DataType.int64) do |args, pool|
        raise ArgumentError.new("json_get_int expects 2 arguments (json_str, path)") unless args.size == 2
        len = args[0].length
        builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        last_path : String? = nil
        cached_steps = [] of JsonPathStep
        begin
          len.times do |i|
            doc = read_string(args[0], i)
            path = read_string(args[1], i)
            if doc.nil? || path.nil?
              builder.append_null
              next
            end
            if path != last_path
              last_path = path
              cached_steps = parse_json_path(path)
            end
            if val = json_extract_any(doc, cached_steps)
              raw = val.raw
              case raw
              when Int64
                builder.append(raw)
              when Float64
                builder.append(raw.to_i64)
              when String
                if parsed = raw.to_i64?
                  builder.append(parsed)
                else
                  builder.append_null
                end
              else
                builder.append_null
              end
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("json_get_float", Columnar::DataType.float64) do |args, pool|
        raise ArgumentError.new("json_get_float expects 2 arguments (json_str, path)") unless args.size == 2
        len = args[0].length
        builder = Columnar::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        last_path : String? = nil
        cached_steps = [] of JsonPathStep
        begin
          len.times do |i|
            doc = read_string(args[0], i)
            path = read_string(args[1], i)
            if doc.nil? || path.nil?
              builder.append_null
              next
            end
            if path != last_path
              last_path = path
              cached_steps = parse_json_path(path)
            end
            if val = json_extract_any(doc, cached_steps)
              raw = val.raw
              case raw
              when Float64
                builder.append(raw)
              when Int64
                builder.append(raw.to_f64)
              when String
                if parsed = raw.to_f64?
                  builder.append(parsed)
                else
                  builder.append_null
                end
              else
                builder.append_null
              end
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("json_keys", Columnar::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("json_keys expects 1 or 2 arguments") unless args.size == 1 || args.size == 2
        len = args[0].length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        last_path : String? = nil
        cached_steps = [] of JsonPathStep
        begin
          len.times do |i|
            doc = read_string(args[0], i)
            if doc.nil?
              builder.append_null
              next
            end
            target = if args.size == 2
                       path = read_string(args[1], i)
                       if path.nil?
                         nil
                       else
                         if path != last_path
                           last_path = path
                           cached_steps = parse_json_path(path)
                         end
                         json_extract_any(doc, cached_steps)
                       end
                     else
                       begin
                         JSON.parse(doc)
                       rescue JSON::ParseException
                         nil
                       end
                     end
            if target && (h = target.raw.as?(Hash))
              builder.append(h.keys.to_json)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
    end

    # ------------------------------------------------------------------
    # 2. String Functions
    # ------------------------------------------------------------------
    private def self.register_string_functions(session : Session) : Nil
      session.register_udf("lower", Columnar::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("lower expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if s = read_string(args[0], i)
              builder.append(s.downcase)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("upper", Columnar::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("upper expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if s = read_string(args[0], i)
              builder.append(s.upcase)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      char_length_fn = ->(args : Array(Columnar::ColumnArray), pool : Columnar::MemoryPool) : Columnar::ColumnArray do
        raise ArgumentError.new("char_length expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            if s = read_string(args[0], i)
              builder.append(s.size.to_i64)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("char_length", Columnar::DataType.int64, &char_length_fn))
      session.register_udf(BlockScalarUDF.new("length", Columnar::DataType.int64, &char_length_fn))

      session.register_udf("trim", Columnar::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("trim expects 1 or 2 arguments") unless args.size == 1 || args.size == 2
        len = args[0].length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            if s.nil?
              builder.append_null
            elsif args.size == 2
              chars = read_string(args[1], i)
              if chars.nil?
                builder.append_null
              else
                builder.append(s.strip(chars))
              end
            else
              builder.append(s.strip)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      substr_fn = ->(args : Array(Columnar::ColumnArray), pool : Columnar::MemoryPool) : Columnar::ColumnArray do
        raise ArgumentError.new("substr expects 2 or 3 arguments") unless args.size == 2 || args.size == 3
        len = args[0].length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            start_1 = read_int64(args[1], i)
            req_len = args.size == 3 ? read_int64(args[2], i) : nil
            if s.nil? || start_1.nil? || (args.size == 3 && req_len.nil?)
              builder.append_null
              next
            end

            str_len = s.size
            # SQL 1-based indexing (negative counts from end)
            start0 = if start_1 > 0
                       (start_1 - 1).to_i32
                     elsif start_1 < 0
                       Math.max(0, str_len + start_1.to_i32)
                     else
                       0
                     end

            if start0 >= str_len
              builder.append("")
            elsif rl = req_len
              count = rl.to_i32
              if start_1 == 0
                count -= 1
              end
              if count <= 0
                builder.append("")
              else
                take_n = Math.min(count, str_len - start0)
                builder.append(s[start0, take_n])
              end
            else
              builder.append(s[start0, str_len - start0])
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("substr", Columnar::DataType.utf8_view, &substr_fn))
      session.register_udf(BlockScalarUDF.new("substring", Columnar::DataType.utf8_view, &substr_fn))

      session.register_udf("split_part", Columnar::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("split_part expects 3 arguments (str, delim, idx)") unless args.size == 3
        len = args[0].length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            delim = read_string(args[1], i)
            idx = read_int64(args[2], i)
            if s.nil? || delim.nil? || idx.nil?
              builder.append_null
              next
            end
            parts = delim.empty? ? [s] : s.split(delim)
            pos = idx.to_i32
            result = if pos > 0
                       parts[pos - 1]? || ""
                     elsif pos < 0
                       neg = parts.size + pos
                       (neg >= 0 && neg < parts.size) ? parts[neg] : ""
                     else
                       ""
                     end
            builder.append(result)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("concat", Columnar::DataType.utf8_view, nullable: false) do |args, pool|
        raise ArgumentError.new("concat expects at least 1 argument") if args.empty?
        len = args[0].length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            str = String.build do |io|
              args.each do |arg|
                if piece = read_as_string(arg, i)
                  io << piece
                end
              end
            end
            builder.append(str)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("regexp_match", Columnar::DataType.boolean) do |args, pool|
        raise ArgumentError.new("regexp_match expects 2 arguments (str, pattern)") unless args.size == 2
        len = args[0].length
        words = Columnar::ValidityBitmap.words_for_bits(len)
        val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
        val_ptr = val_buf.data_ptr
        vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)
        last_pat : String? = nil
        cached_re : Regex? = nil

        begin
          len.times do |i|
            s = read_string(args[0], i)
            pat = read_string(args[1], i)
            if s.nil? || pat.nil?
              vb.append(false)
              next
            end
            if pat != last_pat
              last_pat = pat
              cached_re = Regex.new(pat)
            end
            if cached_re.not_nil!.matches?(s)
              val_ptr[i >> 3] |= (1_u8 << (i & 7))
            end
            vb.append(true)
          end
          Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
        rescue ex
          val_buf.release
          vb.release
          raise ex
        end
      end

      session.register_udf("regexp_replace", Columnar::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("regexp_replace expects 3 arguments (str, pattern, repl)") unless args.size == 3
        len = args[0].length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        last_pat : String? = nil
        cached_re : Regex? = nil

        begin
          len.times do |i|
            s = read_string(args[0], i)
            pat = read_string(args[1], i)
            repl = read_string(args[2], i)
            if s.nil? || pat.nil? || repl.nil?
              builder.append_null
              next
            end
            if pat != last_pat
              last_pat = pat
              cached_re = Regex.new(pat)
            end
            builder.append(s.gsub(cached_re.not_nil!, repl))
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
    end

    # ------------------------------------------------------------------
    # 3. Date/Time Functions
    # ------------------------------------------------------------------
    private def self.register_datetime_functions(session : Session) : Nil
      date_trunc_udf = DynamicScalarUDF.new(
        "date_trunc",
        ->(arg_types : Array(Columnar::DataType)) do
          arg_types.size >= 2 ? arg_types[1] : Columnar::DataType.int64
        end
      ) do |args, pool|
        raise ArgumentError.new("date_trunc expects 2 arguments (unit, ts_ns)") unless args.size == 2
        len = args[1].length
        out_dt = args[1].data_type
        builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: out_dt)
        begin
          len.times do |i|
            unit = read_string(args[0], i)
            ts = read_int64(args[1], i)
            if unit.nil? || ts.nil?
              builder.append_null
            elsif truncated = truncate_ns(unit, ts)
              builder.append(truncated)
            else
              raise ArgumentError.new("Unsupported date_trunc unit: #{unit.inspect}")
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(date_trunc_udf)

      session.register_udf("extract", Columnar::DataType.int64) do |args, pool|
        raise ArgumentError.new("extract expects 2 arguments (part, ts_ns)") unless args.size == 2
        len = args[1].length
        builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            part = read_string(args[0], i)
            ts = read_int64(args[1], i)
            if part.nil? || ts.nil?
              builder.append_null
            elsif val = extract_part(part, ts)
              builder.append(val)
            else
              raise ArgumentError.new("Unsupported extract part: #{part.inspect}")
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("now_ns", Columnar::DataType.int64, nullable: false) do |args, pool|
        len = args.empty? ? 1 : args[0].length
        now = Time.utc.to_unix_ns.to_i64
        buf = Columnar::AlignedBuffer.allocate(len * sizeof(Int64), pool: pool, zero: false)
        ptr = buf.as_ptr(Int64)
        len.times { |i| ptr[i] = now }
        Columnar::Int64Array.new(buf, len, nil)
      end
    end

    # ------------------------------------------------------------------
    # 4. Math & Hash Functions
    # ------------------------------------------------------------------
    private def self.abs_primitive(
      arr : Columnar::PrimitiveArray(T),
      pool : Columnar::MemoryPool,
    ) : Columnar::PrimitiveArray(T) forall T
      len = arr.length
      out_buf = Columnar::AlignedBuffer.allocate(len * sizeof(T), pool: pool, zero: false)
      out_ptr = out_buf.as_ptr(T)
      src_ptr = arr.values_ptr
      len.times do |i|
        out_ptr[i] = src_ptr[i].abs
      end
      Columnar::PrimitiveArray(T).new(out_buf, len, arr.validity.try(&.retain), arr.data_type)
    end

    private def self.register_math_and_hash_functions(session : Session) : Nil
      abs_udf = DynamicScalarUDF.new(
        "abs",
        ->(arg_types : Array(Columnar::DataType)) do
          arg_types.empty? ? Columnar::DataType.float64 : arg_types[0]
        end
      ) do |args, pool|
        raise ArgumentError.new("abs expects 1 argument") unless args.size == 1
        arr = args[0]
        case arr
        when Columnar::Int64Array   then abs_primitive(arr, pool)
        when Columnar::Int32Array   then abs_primitive(arr, pool)
        when Columnar::Int16Array   then abs_primitive(arr, pool)
        when Columnar::Int8Array    then abs_primitive(arr, pool)
        when Columnar::Float64Array then abs_primitive(arr, pool)
        when Columnar::Float32Array then abs_primitive(arr, pool)
        else
          raise TypeError.new("abs not supported for #{arr.data_type}")
        end
      end
      session.register_udf(abs_udf)

      session.register_udf("round", Columnar::DataType.float64) do |args, pool|
        raise ArgumentError.new("round expects 1 or 2 arguments") unless args.size == 1 || args.size == 2
        len = args[0].length
        builder = Columnar::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            v = read_float64(args[0], i)
            if v.nil?
              builder.append_null
            elsif args.size == 2
              digits = read_int64(args[1], i)
              if digits.nil?
                builder.append_null
              else
                builder.append(v.round(digits.to_i32, mode: :ties_away))
              end
            else
              builder.append(v.round(mode: :ties_away))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("ceil", Columnar::DataType.float64) do |args, pool|
        raise ArgumentError.new("ceil expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Columnar::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            if v = read_float64(args[0], i)
              builder.append(v.ceil)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("floor", Columnar::DataType.float64) do |args, pool|
        raise ArgumentError.new("floor expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Columnar::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            if v = read_float64(args[0], i)
              builder.append(v.floor)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("sqrt", Columnar::DataType.float64) do |args, pool|
        raise ArgumentError.new("sqrt expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Columnar::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            if v = read_float64(args[0], i)
              if v < 0.0
                builder.append_null
              else
                builder.append(Math.sqrt(v))
              end
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("sha256", Columnar::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("sha256 expects 1 argument") unless args.size == 1
        arr = args[0]
        len = arr.length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          if arr.is_a?(Columnar::Utf8ViewArray)
            len.times do |i|
              if arr.null?(i)
                builder.append_null
              else
                builder.append(Digest::SHA256.hexdigest(arr.raw_bytes(i)))
              end
            end
          else
            len.times do |i|
              if s = read_as_string(arr, i)
                builder.append(Digest::SHA256.hexdigest(s))
              else
                builder.append_null
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("xxhash64", Columnar::DataType.int64) do |args, pool|
        raise ArgumentError.new("xxhash64 expects 1 or 2 arguments (value, seed?)") unless args.size == 1 || args.size == 2
        arr = args[0]
        len = arr.length
        builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            seed = if args.size == 2
                     sv = read_int64(args[1], i)
                     if sv.nil?
                       builder.append_null
                       next
                     end
                     sv.to_u64!
                   else
                     0_u64
                   end

            if arr.null?(i)
              builder.append_null
              next
            end

            h = case arr
                when Columnar::Utf8ViewArray
                  Functions.xxhash64(arr.raw_bytes(i), seed)
                when Columnar::Int64Array
                  v = arr.raw_value(i)
                  Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Int64)), seed)
                when Columnar::Int32Array
                  v = arr.raw_value(i)
                  Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Int32)), seed)
                when Columnar::Float64Array
                  v = arr.raw_value(i)
                  Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Float64)), seed)
                else
                  if s = read_as_string(arr, i)
                    Functions.xxhash64(s.to_slice, seed)
                  else
                    builder.append_null
                    next
                  end
                end
            builder.append(h.to_i64!)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
    end
  end
end
