require "querious-engine"

module Querious
  module Functions
    # ------------------------------------------------------------------
    # Dynamic-return-type ScalarUDF helper (for polymorphic ops)
    # ------------------------------------------------------------------
    class DynamicScalarUDF
      include ScalarUDF

      getter name : String

      @return_type_fn : Proc(Array(Columnar::DataType), Columnar::DataType)
      @args_return_type_fn : Proc(Array(LogicalExpr), Columnar::Schema, Columnar::DataType)?
      @nullable : Bool
      @fn : Proc(Array(Columnar::ColumnArray), Columnar::MemoryPool, Columnar::ColumnArray)

      def initialize(
        @name : String,
        @return_type_fn : Proc(Array(Columnar::DataType), Columnar::DataType),
        @nullable : Bool = true,
        @args_return_type_fn : Proc(Array(LogicalExpr), Columnar::Schema, Columnar::DataType)? = nil,
        &block : Array(Columnar::ColumnArray), Columnar::MemoryPool -> Columnar::ColumnArray
      )
        @fn = block
      end

      def return_type(arg_types : Array(Columnar::DataType)) : Columnar::DataType
        @return_type_fn.call(arg_types)
      end

      def return_type_for_args(args : Array(LogicalExpr), schema : Columnar::Schema) : Columnar::DataType
        if fn = @args_return_type_fn
          fn.call(args, schema)
        else
          return_type(args.map(&.data_type(schema)))
        end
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
    # Column Element Helpers (handles dense arrays and ConstantArray)
    # ------------------------------------------------------------------
    private def self.zero_arg_length(args : Array(Columnar::ColumnArray)) : Int32
      args.empty? ? 1 : args[0].length
    end

    private def self.unwrap_row(arr : Columnar::ColumnArray, row : Int32) : {Columnar::ColumnArray, Int32}
      while arr.is_a?(Columnar::ConstantArray)
        arr = arr.value
        row = 0
      end
      {arr, row}
    end

    private def self.read_string(arr : Columnar::ColumnArray, row : Int32) : String?
      arr, row = unwrap_row(arr, row)
      return nil if arr.is_a?(Columnar::NullColumnArray) || arr.null?(row)
      case arr
      when Columnar::Utf8ViewArray
        String.new(arr.raw_bytes(row))
      when Columnar::DictionaryArray
        arr.value_string_at?(row)
      else
        raise TypeError.new("Expected Utf8ViewArray, got #{arr.data_type}")
      end
    end

    private def self.read_bytes(arr : Columnar::ColumnArray, row : Int32) : Bytes?
      arr, row = unwrap_row(arr, row)
      return nil if arr.is_a?(Columnar::NullColumnArray) || arr.null?(row)
      case arr
      when Columnar::BinaryViewArray
        arr.raw_bytes(row)
      when Columnar::Utf8ViewArray
        arr.raw_bytes(row)
      else
        if s = read_as_string(arr, row)
          s.to_slice
        else
          nil
        end
      end
    end

    private def self.read_int64(arr : Columnar::ColumnArray, row : Int32) : Int64?
      arr, row = unwrap_row(arr, row)
      return nil if arr.is_a?(Columnar::NullColumnArray) || arr.null?(row)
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
      arr, row = unwrap_row(arr, row)
      return nil if arr.is_a?(Columnar::NullColumnArray) || arr.null?(row)
      case arr
      when Columnar::Float64Array    then arr.raw_value(row)
      when Columnar::Float32Array    then arr.raw_value(row).to_f64
      when Columnar::Int64Array      then arr.raw_value(row).to_f64
      when Columnar::Int32Array      then arr.raw_value(row).to_f64
      when Columnar::Int16Array      then arr.raw_value(row).to_f64
      when Columnar::Int8Array       then arr.raw_value(row).to_f64
      when Columnar::UInt64Array     then arr.raw_value(row).to_f64
      when Columnar::UInt32Array     then arr.raw_value(row).to_f64
      when Columnar::UInt16Array     then arr.raw_value(row).to_f64
      when Columnar::UInt8Array      then arr.raw_value(row).to_f64
      when Columnar::Decimal128Array then arr.raw_value(row).to_f64 / (10.0 ** arr.scale.to_i32)
      else
        raise TypeError.new("Expected numeric array, got #{arr.data_type}")
      end
    end

    private def self.read_bool(arr : Columnar::ColumnArray, row : Int32) : Bool?
      arr, row = unwrap_row(arr, row)
      return nil if arr.is_a?(Columnar::NullColumnArray) || arr.null?(row)
      case arr
      when Columnar::BooleanArray then arr.raw_value(row)
      else
        raise TypeError.new("Expected BooleanArray, got #{arr.data_type}")
      end
    end

    private def self.read_as_string(arr : Columnar::ColumnArray, row : Int32) : String?
      arr, row = unwrap_row(arr, row)
      return nil if arr.is_a?(Columnar::NullColumnArray) || arr.null?(row)
      case arr
      when Columnar::Utf8ViewArray   then String.new(arr.raw_bytes(row))
      when Columnar::BinaryViewArray then String.new(arr.raw_bytes(row))
      when Columnar::DictionaryArray then arr.value_string_at?(row)
      when Columnar::Int64Array
        if arr.data_type.kind.timestamp?
          t = timestamp_int64_to_time(arr.raw_value(row), arr.data_type.time_unit || Columnar::TimeUnit::Nanosecond)
          t.to_s("%Y-%m-%d %H:%M:%S")
        else
          arr.raw_value(row).to_s
        end
      when Columnar::Int32Array
        if arr.data_type.kind.date32?
          Time.unix(arr.raw_value(row).to_i64 * 86_400_i64).to_s("%Y-%m-%d")
        else
          arr.raw_value(row).to_s
        end
      when Columnar::Int16Array      then arr.raw_value(row).to_s
      when Columnar::Int8Array       then arr.raw_value(row).to_s
      when Columnar::UInt64Array     then arr.raw_value(row).to_s
      when Columnar::UInt32Array     then arr.raw_value(row).to_s
      when Columnar::UInt16Array     then arr.raw_value(row).to_s
      when Columnar::UInt8Array      then arr.raw_value(row).to_s
      when Columnar::Float64Array    then arr.raw_value(row).to_s
      when Columnar::Float32Array    then arr.raw_value(row).to_s
      when Columnar::BooleanArray    then arr.raw_value(row).to_s
      when Columnar::Decimal128Array then arr[row].to_s
      else
        raise TypeError.new("Cannot convert #{arr.data_type} to string")
      end
    end

    # ------------------------------------------------------------------
    # Generic Value Comparison, Equality, Hashing & Polymorphic Gathering
    # ------------------------------------------------------------------
    private alias ArrayRef = {Columnar::ColumnArray, Int32}
    private alias HashKey = Nil | Bool | Int64 | UInt64 | Float64 | String | Bytes

    private def self.common_element_type(types : Array(Columnar::DataType)) : Columnar::DataType
      return Columnar::DataType.null if types.empty?
      acc = Columnar::DataType.null
      types.each do |dt|
        next if dt.null?
        if acc.null?
          acc = dt
        elsif acc == dt
          next
        elsif acc.list? && dt.list?
          acc = Columnar::DataType.list(common_element_type([acc.list_element_type, dt.list_element_type]))
        else
          acc = TypeCoercion.common_type(acc, dt)
        end
      end
      acc
    end

    private def self.cast_array_for_udf(
      arr : Columnar::ColumnArray,
      target_dt : Columnar::DataType,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      if arr.is_a?(Columnar::ConstantArray)
        mat = Querious.materialize_if_constant(arr, pool)
        if mat.data_type == target_dt
          return mat
        end
        begin
          return cast_array_for_udf(mat, target_dt, pool)
        ensure
          mat.release
        end
      end
      return arr.retain if arr.data_type == target_dt
      if arr.is_a?(Columnar::NullColumnArray)
        return Querious::ScalarValue.null(target_dt).to_array(arr.length, pool)
      end
      Columnar::Kernels.cast(arr, target_dt, pool: pool)
    end

    # Equality of two non-null elements (handles cross-numeric & nested types).
    private def self.elements_equal?(
      a_arr : Columnar::ColumnArray,
      a_idx : Int32,
      b_arr : Columnar::ColumnArray,
      b_idx : Int32,
    ) : Bool
      a_arr, a_idx = unwrap_row(a_arr, a_idx)
      b_arr, b_idx = unwrap_row(b_arr, b_idx)

      a_null = a_arr.is_a?(Columnar::NullColumnArray) || a_arr.null?(a_idx)
      b_null = b_arr.is_a?(Columnar::NullColumnArray) || b_arr.null?(b_idx)
      return a_null && b_null if a_null || b_null

      case a_arr
      when Columnar::Utf8ViewArray
        if b_arr.is_a?(Columnar::Utf8ViewArray)
          a_arr.raw_bytes(a_idx) == b_arr.raw_bytes(b_idx)
        else
          false
        end
      when Columnar::BinaryViewArray
        if b_arr.is_a?(Columnar::BinaryViewArray)
          a_arr.raw_bytes(a_idx) == b_arr.raw_bytes(b_idx)
        else
          false
        end
      when Columnar::BooleanArray
        b_arr.is_a?(Columnar::BooleanArray) && a_arr.raw_value(a_idx) == b_arr.raw_value(b_idx)
      when Columnar::Float64Array, Columnar::Float32Array
        af = read_float64(a_arr, a_idx).not_nil!
        bf = read_float64(b_arr, b_idx).not_nil!
        (af.nan? && bf.nan?) || af == bf
      when Columnar::Int8Array, Columnar::Int16Array, Columnar::Int32Array, Columnar::Int64Array,
           Columnar::UInt8Array, Columnar::UInt16Array, Columnar::UInt32Array, Columnar::UInt64Array
        if b_arr.is_a?(Columnar::Float64Array) || b_arr.is_a?(Columnar::Float32Array)
          read_float64(a_arr, a_idx).not_nil! == read_float64(b_arr, b_idx).not_nil!
        elsif a_arr.is_a?(Columnar::UInt64Array) && b_arr.is_a?(Columnar::UInt64Array)
          a_arr.raw_value(a_idx) == b_arr.raw_value(b_idx)
        else
          read_int64(a_arr, a_idx) == read_int64(b_arr, b_idx)
        end
      when Columnar::ListArray
        return false unless b_arr.is_a?(Columnar::ListArray)
        a_start, a_end = a_arr.value_range(a_idx)
        b_start, b_end = b_arr.value_range(b_idx)
        return false unless (a_end - a_start) == (b_end - b_start)
        (a_end - a_start).times do |k|
          return false unless elements_equal?(a_arr.values, a_start + k, b_arr.values, b_start + k)
        end
        true
      when Columnar::StructArray
        return false unless b_arr.is_a?(Columnar::StructArray) && a_arr.field_count == b_arr.field_count
        a_arr.field_count.times do |f|
          return false unless elements_equal?(a_arr.child(f), a_idx, b_arr.child(f), b_idx)
        end
        true
      else
        read_as_string(a_arr, a_idx) == read_as_string(b_arr, b_idx)
      end
    end

    # Total order comparison of two non-null elements (for sorting / greatest / least).
    private def self.compare_elements(
      a_arr : Columnar::ColumnArray,
      a_idx : Int32,
      b_arr : Columnar::ColumnArray,
      b_idx : Int32,
    ) : Int32
      a_arr, a_idx = unwrap_row(a_arr, a_idx)
      b_arr, b_idx = unwrap_row(b_arr, b_idx)

      case a_arr
      when Columnar::Utf8ViewArray
        ba = a_arr.raw_bytes(a_idx)
        bb = b_arr.as(Columnar::Utf8ViewArray).raw_bytes(b_idx)
        cmp_bytes(ba, bb)
      when Columnar::BinaryViewArray
        ba = a_arr.raw_bytes(a_idx)
        bb = b_arr.as(Columnar::BinaryViewArray).raw_bytes(b_idx)
        cmp_bytes(ba, bb)
      when Columnar::BooleanArray
        av = a_arr.raw_value(a_idx) ? 1 : 0
        bv = b_arr.as(Columnar::BooleanArray).raw_value(b_idx) ? 1 : 0
        av <=> bv
      when Columnar::Float64Array, Columnar::Float32Array
        af = read_float64(a_arr, a_idx).not_nil!
        bf = read_float64(b_arr, b_idx).not_nil!
        cmp_float64(af, bf)
      when Columnar::UInt64Array
        if b_arr.is_a?(Columnar::UInt64Array)
          a_arr.raw_value(a_idx) <=> b_arr.raw_value(b_idx)
        elsif b_arr.is_a?(Columnar::Float64Array) || b_arr.is_a?(Columnar::Float32Array)
          cmp_float64(a_arr.raw_value(a_idx).to_f64, read_float64(b_arr, b_idx).not_nil!)
        else
          a_arr.raw_value(a_idx).to_i64 <=> read_int64(b_arr, b_idx).not_nil!
        end
      when Columnar::Int8Array, Columnar::Int16Array, Columnar::Int32Array, Columnar::Int64Array,
           Columnar::UInt8Array, Columnar::UInt16Array, Columnar::UInt32Array
        if b_arr.is_a?(Columnar::Float64Array) || b_arr.is_a?(Columnar::Float32Array)
          cmp_float64(read_float64(a_arr, a_idx).not_nil!, read_float64(b_arr, b_idx).not_nil!)
        else
          read_int64(a_arr, a_idx).not_nil! <=> read_int64(b_arr, b_idx).not_nil!
        end
      else
        (read_as_string(a_arr, a_idx) || "") <=> (read_as_string(b_arr, b_idx) || "")
      end
    end

    private def self.cmp_bytes(a : Bytes, b : Bytes) : Int32
      min_len = Math.min(a.size, b.size)
      if min_len > 0
        r = LibC.memcmp(a.to_unsafe.as(Void*), b.to_unsafe.as(Void*), min_len)
        return r < 0 ? -1 : 1 if r != 0
      end
      a.size <=> b.size
    end

    private def self.cmp_float64(a : Float64, b : Float64) : Int32
      return 0 if a.nan? && b.nan?
      return 1 if a.nan?
      return -1 if b.nan?
      a < b ? -1 : (a > b ? 1 : 0)
    end

    # Hashable canonical key for O(1) set membership in array_distinct/union/intersect/except.
    private def self.element_hash_key(arr : Columnar::ColumnArray, idx : Int32) : HashKey
      arr, idx = unwrap_row(arr, idx)
      return nil if arr.is_a?(Columnar::NullColumnArray) || arr.null?(idx)
      case arr
      when Columnar::BooleanArray    then arr.raw_value(idx)
      when Columnar::Int8Array       then arr.raw_value(idx).to_i64
      when Columnar::Int16Array      then arr.raw_value(idx).to_i64
      when Columnar::Int32Array      then arr.raw_value(idx).to_i64
      when Columnar::Int64Array      then arr.raw_value(idx)
      when Columnar::UInt8Array      then arr.raw_value(idx).to_u64
      when Columnar::UInt16Array     then arr.raw_value(idx).to_u64
      when Columnar::UInt32Array     then arr.raw_value(idx).to_u64
      when Columnar::UInt64Array     then arr.raw_value(idx)
      when Columnar::Float32Array    then arr.raw_value(idx).to_f64
      when Columnar::Float64Array    then arr.raw_value(idx)
      when Columnar::Utf8ViewArray   then String.new(arr.raw_bytes(idx))
      when Columnar::BinaryViewArray then arr.raw_bytes(idx).dup
      else
        read_as_string(arr, idx)
      end
    end

    # Builds a dense `ColumnArray` of `data_type` from an array of optional `{source_array, row_idx}` refs.
    # Handles NULL refs, ConstantArray sources, primitive casts, and arbitrary nested List/Struct/Map types.
    private def self.build_array_from_refs(
      refs : Array(ArrayRef?),
      data_type : Columnar::DataType,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      case data_type.kind
      when .null?
        Columnar::NullColumnArray.new(refs.size)
      when .boolean?
        b = Columnar::BooleanArrayBuilder.new(refs.size, pool: pool)
        begin
          refs.each do |ref|
            if ref.nil?
              b.append_null
            else
              v = read_bool(ref[0], ref[1])
              v.nil? ? b.append_null : b.append(v)
            end
          end
          b.finish
        rescue ex
          b.release
          raise ex
        end
      when .int8?
        build_int_from_refs(refs, Int8, data_type, pool)
      when .int16?
        build_int_from_refs(refs, Int16, data_type, pool)
      when .int32?, .date32?
        build_int_from_refs(refs, Int32, data_type, pool)
      when .int64?, .timestamp?, .duration?
        build_int_from_refs(refs, Int64, data_type, pool)
      when .uint8?
        build_uint_from_refs(refs, UInt8, data_type, pool)
      when .uint16?
        build_uint_from_refs(refs, UInt16, data_type, pool)
      when .uint32?
        build_uint_from_refs(refs, UInt32, data_type, pool)
      when .uint64?
        build_uint_from_refs(refs, UInt64, data_type, pool)
      when .float32?
        b = Columnar::PrimitiveArrayBuilder(Float32).new(refs.size, pool: pool, data_type: data_type)
        begin
          refs.each do |ref|
            if ref.nil?
              b.append_null
            else
              v = read_float64(ref[0], ref[1])
              v.nil? ? b.append_null : b.append(v.to_f32)
            end
          end
          b.finish
        rescue ex
          b.release
          raise ex
        end
      when .float64?
        b = Columnar::PrimitiveArrayBuilder(Float64).new(refs.size, pool: pool, data_type: data_type)
        begin
          refs.each do |ref|
            if ref.nil?
              b.append_null
            else
              v = read_float64(ref[0], ref[1])
              v.nil? ? b.append_null : b.append(v)
            end
          end
          b.finish
        rescue ex
          b.release
          raise ex
        end
      when .utf8_view?
        b = Columnar::Utf8ViewArrayBuilder.new(refs.size, pool: pool)
        begin
          refs.each do |ref|
            if ref.nil?
              b.append_null
            else
              arr, idx = unwrap_row(ref[0], ref[1])
              if arr.is_a?(Columnar::NullColumnArray) || arr.null?(idx)
                b.append_null
              elsif arr.is_a?(Columnar::Utf8ViewArray)
                b.append_bytes(arr.raw_bytes(idx))
              else
                if s = read_as_string(arr, idx)
                  b.append(s)
                else
                  b.append_null
                end
              end
            end
          end
          b.finish
        rescue ex
          b.release
          raise ex
        end
      when .binary_view?
        b = Columnar::BinaryViewArrayBuilder.new(refs.size, pool: pool)
        begin
          refs.each do |ref|
            if ref.nil?
              b.append_null
            else
              arr, idx = unwrap_row(ref[0], ref[1])
              if arr.is_a?(Columnar::NullColumnArray) || arr.null?(idx)
                b.append_null
              elsif arr.is_a?(Columnar::BinaryViewArray)
                b.append_bytes(arr.raw_bytes(idx))
              elsif arr.is_a?(Columnar::Utf8ViewArray)
                b.append_bytes(arr.raw_bytes(idx))
              else
                b.append_null
              end
            end
          end
          b.finish
        rescue ex
          b.release
          raise ex
        end
      when .list?
        elem_dt = data_type.list_element_type
        lb = Columnar::ListArrayBuilder.new(refs.size, pool: pool)
        child_refs = [] of ArrayRef?
        begin
          refs.each do |ref|
            if ref.nil?
              lb.append_null
            else
              arr, idx = unwrap_row(ref[0], ref[1])
              if arr.is_a?(Columnar::NullColumnArray) || arr.null?(idx)
                lb.append_null
              else
                la = arr.as(Columnar::ListArray)
                s, e = la.value_range(idx)
                (s...e).each { |k| child_refs << {la.values, k} }
                lb.append_list(e - s)
              end
            end
          end
          child_vals = build_array_from_refs(child_refs, elem_dt, pool)
          begin
            lb.finish(child_vals, data_type)
          rescue ex
            child_vals.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      when .struct?
        fields = data_type.struct_fields
        field_names = fields.map(&.[0])
        sb = Columnar::StructArrayBuilder.new(field_names, refs.size, pool: pool)
        per_field = Array(Array(ArrayRef?)).new(fields.size) { Array(ArrayRef?).new(refs.size) }
        begin
          refs.each do |ref|
            if ref.nil?
              sb.append_null
              fields.size.times { |f| per_field[f] << nil }
            else
              arr, idx = unwrap_row(ref[0], ref[1])
              if arr.is_a?(Columnar::NullColumnArray) || arr.null?(idx)
                sb.append_null
                fields.size.times { |f| per_field[f] << nil }
              else
                sa = arr.as(Columnar::StructArray)
                sb.append_valid
                fields.size.times { |f| per_field[f] << {sa.child(f), idx} }
              end
            end
          end
          children = Array(Columnar::ColumnArray).new(fields.size)
          begin
            fields.each_with_index do |(_, fdt), f|
              children << build_array_from_refs(per_field[f], fdt, pool)
            end
            sb.finish(children, data_type)
          rescue ex
            children.each(&.release)
            raise ex
          end
        rescue ex
          sb.release
          raise ex
        end
      when .map?
        key_dt = data_type.map_key_type
        val_dt = data_type.map_value_type
        mb = Columnar::MapArrayBuilder.new(refs.size, pool: pool)
        k_refs = [] of ArrayRef?
        v_refs = [] of ArrayRef?
        begin
          refs.each do |ref|
            if ref.nil?
              mb.append_null
            else
              arr, idx = unwrap_row(ref[0], ref[1])
              if arr.is_a?(Columnar::NullColumnArray) || arr.null?(idx)
                mb.append_null
              else
                ma = arr.as(Columnar::MapArray)
                s, e = ma.entry_range(idx)
                (s...e).each do |k|
                  k_refs << {ma.keys, k}
                  v_refs << {ma.values, k}
                end
                mb.append_map(e - s)
              end
            end
          end
          keys_arr = build_array_from_refs(k_refs, key_dt, pool)
          vals_arr = begin
            build_array_from_refs(v_refs, val_dt, pool)
          rescue ex
            keys_arr.release
            raise ex
          end
          begin
            mb.finish(keys_arr, vals_arr, data_type)
          rescue ex
            keys_arr.release
            vals_arr.release
            raise ex
          end
        rescue ex
          mb.release
          raise ex
        end
      else
        raise UnsupportedError.new("Unsupported element data type in array builder: #{data_type}")
      end
    end

    private def self.build_int_from_refs(
      refs : Array(ArrayRef?),
      type : T.class,
      data_type : Columnar::DataType,
      pool : Columnar::MemoryPool,
    ) : Columnar::PrimitiveArray(T) forall T
      b = Columnar::PrimitiveArrayBuilder(T).new(refs.size, pool: pool, data_type: data_type)
      begin
        refs.each do |ref|
          if ref.nil?
            b.append_null
          else
            v = read_int64(ref[0], ref[1])
            if v.nil?
              b.append_null
            else
              {% if T == Int8 %}
                b.append(v.to_i8)
              {% elsif T == Int16 %}
                b.append(v.to_i16)
              {% elsif T == Int32 %}
                b.append(v.to_i32)
              {% else %}
                b.append(v)
              {% end %}
            end
          end
        end
        b.finish
      rescue ex
        b.release
        raise ex
      end
    end

    private def self.build_uint_from_refs(
      refs : Array(ArrayRef?),
      type : T.class,
      data_type : Columnar::DataType,
      pool : Columnar::MemoryPool,
    ) : Columnar::PrimitiveArray(T) forall T
      b = Columnar::PrimitiveArrayBuilder(T).new(refs.size, pool: pool, data_type: data_type)
      begin
        refs.each do |ref|
          if ref.nil?
            b.append_null
          else
            arr, idx = unwrap_row(ref[0], ref[1])
            if arr.is_a?(Columnar::NullColumnArray) || arr.null?(idx)
              b.append_null
            else
              u = case arr
                  when Columnar::UInt64Array then arr.raw_value(idx)
                  when Columnar::UInt32Array then arr.raw_value(idx).to_u64
                  when Columnar::UInt16Array then arr.raw_value(idx).to_u64
                  when Columnar::UInt8Array  then arr.raw_value(idx).to_u64
                  else                            read_int64(arr, idx).not_nil!.to_u64
                  end
              {% if T == UInt8 %}
                b.append(u.to_u8)
              {% elsif T == UInt16 %}
                b.append(u.to_u16)
              {% elsif T == UInt32 %}
                b.append(u.to_u32)
              {% else %}
                b.append(u)
              {% end %}
            end
          end
        end
        b.finish
      rescue ex
        b.release
        raise ex
      end
    end
  end
end
