require "json"
require "querious-engine"
require "./helpers"
require "./math_functions"
require "./string_functions"
require "./datetime_functions"
require "./nested_functions"
require "./crypto_functions"
require "./observability"

module Querious
  # Standard SQL, JSON, String, Date/Time, Math, Nested (Array/List/Struct/Map),
  # Crypto/Hash, Observability, and Streaming Approximate Sketch library for Querious.
  module Functions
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
    # Registration of All Vectorized Built-in Functions
    # ------------------------------------------------------------------
    def self.register_all(session : Session) : Nil
      register_json_functions(session)
      register_string_functions(session)
      register_datetime_functions(session)
      register_math_functions(session)
      register_nested_functions(session)
      register_crypto_functions(session)
      register_observability_functions(session)
    end

    # ------------------------------------------------------------------
    # JSON Functions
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
  end
end
