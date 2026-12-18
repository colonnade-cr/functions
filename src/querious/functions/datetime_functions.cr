require "./helpers"

module Querious
  module Functions
    # ------------------------------------------------------------------
    # Date / Time Constants & Conversion Helpers
    # ------------------------------------------------------------------
    private NS_PER_MICRO =         1_000_i64
    private NS_PER_MILLI =     1_000_000_i64
    private NS_PER_SEC   = 1_000_000_000_i64
    private NS_PER_MIN   = 60_i64 * NS_PER_SEC
    private NS_PER_HOUR  = 3_600_i64 * NS_PER_SEC
    private NS_PER_DAY   = 86_400_i64 * NS_PER_SEC
    private SECS_PER_DAY = 86_400_i64

    private def self.timestamp_int64_to_time(raw : Int64, unit : Columnar::TimeUnit) : Time
      case unit
      when .second?
        Time.unix(raw)
      when .millisecond?
        Time.unix_ms(raw)
      when .microsecond?
        secs = raw // 1_000_000_i64
        rem_us = raw % 1_000_000_i64
        Time.unix(secs) + (rem_us * 1_000_i64).nanoseconds
      when .nanosecond?
        Time.unix_ns(raw)
      else
        Time.unix_ns(raw)
      end
    end

    private def self.time_to_timestamp_int64(t : Time, unit : Columnar::TimeUnit) : Int64
      case unit
      when .second?
        t.to_unix
      when .millisecond?
        t.to_unix_ms
      when .microsecond?
        t.to_unix * 1_000_000_i64 + (t.nanosecond // 1_000).to_i64
      when .nanosecond?
        ns = t.to_unix_ns
        if ns < Int64::MIN || ns > Int64::MAX
          raise ArithmeticError.new("Timestamp #{t} out of Int64 nanosecond range")
        end
        ns.to_i64
      else
        ns = t.to_unix_ns
        if ns < Int64::MIN || ns > Int64::MAX
          raise ArithmeticError.new("Timestamp #{t} out of Int64 nanosecond range")
        end
        ns.to_i64
      end
    end

    private def self.time_to_date32(t : Time) : Int32
      (t.to_unix // SECS_PER_DAY).to_i32
    end

    private def self.read_time(
      arr : Columnar::ColumnArray,
      row : Int32,
      int_default_unit : Columnar::TimeUnit = Columnar::TimeUnit::Nanosecond,
    ) : Time?
      arr, row = unwrap_row(arr, row)
      return nil if arr.is_a?(Columnar::NullColumnArray) || arr.null?(row)

      dt = arr.data_type
      if dt.kind.date32?
        days = arr.as(Columnar::Int32Array).raw_value(row).to_i64
        return Time.unix(days * SECS_PER_DAY)
      elsif dt.kind.timestamp?
        raw = arr.as(Columnar::Int64Array).raw_value(row)
        return timestamp_int64_to_time(raw, dt.time_unit || Columnar::TimeUnit::Nanosecond)
      end

      case arr
      when Columnar::Int64Array
        timestamp_int64_to_time(arr.raw_value(row), int_default_unit)
      when Columnar::Int32Array
        timestamp_int64_to_time(arr.raw_value(row).to_i64, int_default_unit)
      when Columnar::Float64Array
        v = arr.raw_value(row)
        secs = v.floor.to_i64
        nanos = ((v - secs.to_f64) * 1_000_000_000.0).round.to_i64
        Time.unix(secs) + nanos.nanoseconds
      when Columnar::Float32Array
        v = arr.raw_value(row).to_f64
        secs = v.floor.to_i64
        nanos = ((v - secs.to_f64) * 1_000_000_000.0).round.to_i64
        Time.unix(secs) + nanos.nanoseconds
      when Columnar::Utf8ViewArray
        parse_timestamp_string(String.new(arr.raw_bytes(row)))
      else
        raise TypeError.new("Expected Timestamp, Date32, numeric, or string array, got #{dt}")
      end
    end

    private ISO_TS_REGEX = /\A(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?(Z|[+-]\d{2}:?\d{2})?\z/

    private def self.normalize_strftime_format(fmt : String) : String
      # Chrono/PostgreSQL/Python '%f' (microseconds) -> Crystal '%6N'
      fmt.gsub("%f", "%6N")
    end

    private def self.parse_timestamp_string(s : String, formats : Array(String)? = nil) : Time
      trimmed = s.strip
      if fmts = formats
        fmts.each do |fmt|
          begin
            return Time.parse_utc(trimmed, normalize_strftime_format(fmt))
          rescue Time::Format::Error
          end
        end
        raise ArgumentError.new("Failed to parse timestamp #{s.inspect} with formats #{fmts.inspect}")
      end

      if md = ISO_TS_REGEX.match(trimmed)
        year = md[1].to_i32
        month = md[2].to_i32
        day = md[3].to_i32
        hour = md[4]?.try(&.to_i32) || 0
        min = md[5]?.try(&.to_i32) || 0
        sec = md[6]?.try(&.to_i32) || 0
        nanos = if frac = md[7]?
                  padded = frac.ljust(9, '0')[0, 9]
                  padded.to_i32
                else
                  0
                end
        t = Time.utc(year, month, day, hour, min, sec, nanosecond: nanos)
        if tz = md[8]?
          if tz != "Z"
            sign = tz[0] == '-' ? -1 : 1
            tz_clean = tz[1..].delete(':')
            tz_h = tz_clean[0, 2].to_i32
            tz_m = tz_clean[2, 2].to_i32
            offset_sec = sign * (tz_h * 3600 + tz_m * 60)
            t = t - offset_sec.seconds
          end
        end
        return t
      end

      begin
        Time.parse_rfc3339(trimmed).to_utc
      rescue Time::Format::Error
        raise ArgumentError.new("Invalid timestamp string: #{s.inspect}")
      end
    end

    private def self.truncate_time(unit : String, t : Time) : Time?
      case unit.downcase
      when "nanosecond", "nanoseconds"
        t
      when "microsecond", "microseconds"
        us_nanos = (t.nanosecond // 1_000) * 1_000
        Time.utc(t.year, t.month, t.day, t.hour, t.minute, t.second, nanosecond: us_nanos)
      when "millisecond", "milliseconds"
        ms_nanos = (t.nanosecond // 1_000_000) * 1_000_000
        Time.utc(t.year, t.month, t.day, t.hour, t.minute, t.second, nanosecond: ms_nanos)
      when "second", "seconds"
        Time.utc(t.year, t.month, t.day, t.hour, t.minute, t.second)
      when "minute", "minutes"
        Time.utc(t.year, t.month, t.day, t.hour, t.minute, 0)
      when "hour", "hours"
        Time.utc(t.year, t.month, t.day, t.hour, 0, 0)
      when "day", "days"
        Time.utc(t.year, t.month, t.day)
      when "week", "weeks"
        # ISO week starts on Monday (day_of_week.value: Mon=1 .. Sun=7)
        midnight = Time.utc(t.year, t.month, t.day)
        midnight - (t.day_of_week.value - 1).days
      when "month", "months"
        Time.utc(t.year, t.month, 1)
      when "quarter", "quarters"
        q_month = ((t.month - 1) // 3) * 3 + 1
        Time.utc(t.year, q_month, 1)
      when "year", "years"
        Time.utc(t.year, 1, 1)
      when "decade", "decades"
        dec_year = (t.year // 10) * 10
        dec_year = 1 if dec_year < 1
        Time.utc(dec_year, 1, 1)
      when "century", "centuries"
        # PostgreSQL/DataFusion: 21st century starts 2001-01-01 (2000 -> 1901-01-01)
        cent_year = ((t.year - 1) // 100) * 100 + 1
        cent_year = 1 if cent_year < 1
        Time.utc(cent_year, 1, 1)
      when "millennium", "millennia"
        # PostgreSQL/DataFusion: 3rd millennium starts 2001-01-01 (2000 -> 1001-01-01)
        mil_year = ((t.year - 1) // 1000) * 1000 + 1
        mil_year = 1 if mil_year < 1
        Time.utc(mil_year, 1, 1)
      else
        nil
      end
    end

    private def self.extract_time_part(part : String, t : Time) : Int64?
      case part.downcase
      when "year", "years"               then t.year.to_i64
      when "isoyear"                     then t.calendar_week[0].to_i64
      when "quarter", "quarters"         then ((t.month - 1) // 3 + 1).to_i64
      when "month", "months"             then t.month.to_i64
      when "week", "weeks"               then t.calendar_week[1].to_i64
      when "day", "days"                 then t.day.to_i64
      when "hour", "hours"               then t.hour.to_i64
      when "minute", "minutes"           then t.minute.to_i64
      when "second", "seconds"           then t.second.to_i64
      when "millisecond", "milliseconds" then t.millisecond.to_i64
      when "microsecond", "microseconds" then (t.nanosecond // 1_000).to_i64
      when "nanosecond", "nanoseconds"   then t.nanosecond.to_i64
      when "dow", "dayofweek"            then (t.day_of_week.value % 7).to_i64
      when "isodow"                      then t.day_of_week.value.to_i64
      when "doy", "dayofyear"            then t.day_of_year.to_i64
      when "decade", "decades"           then (t.year // 10).to_i64
      when "century", "centuries"        then ((t.year - 1) // 100 + 1).to_i64
      when "millennium", "millennia"     then ((t.year - 1) // 1000 + 1).to_i64
      when "epoch"                       then t.to_unix
      else                                    nil
      end
    end

    private def self.parse_stride_string_ns(s : String) : Int64
      total = 0_i64
      matched = false
      s.scan(/([+-]?\d+)\s*([a-zA-Z]+)/) do |md|
        matched = true
        qty = md[1].to_i64
        unit = md[2].downcase
        mult = case unit
               when "ns", "nsec", "nsecs", "nanosecond", "nanoseconds"     then 1_i64
               when "us", "usec", "usecs", "microsecond", "microseconds"   then NS_PER_MICRO
               when "ms", "msec", "msecs", "millisecond", "milliseconds"   then NS_PER_MILLI
               when "s", "sec", "secs", "second", "seconds"                then NS_PER_SEC
               when "m", "min", "mins", "minute", "minutes"                then NS_PER_MIN
               when "h", "hr", "hrs", "hour", "hours"                      then NS_PER_HOUR
               when "d", "day", "days"                                     then NS_PER_DAY
               when "w", "wk", "wks", "week", "weeks"                      then 7_i64 * NS_PER_DAY
               else
                 raise ArgumentError.new("Unsupported date_bin stride unit: #{unit.inspect}")
               end
        total += qty * mult
      end
      raise ArgumentError.new("Invalid date_bin stride: #{s.inspect}") unless matched
      total
    end

    private def self.read_stride_ns(arr : Columnar::ColumnArray, row : Int32) : Int64?
      arr, row = unwrap_row(arr, row)
      return nil if arr.is_a?(Columnar::NullColumnArray) || arr.null?(row)
      case arr
      when Columnar::IntervalArray
        case arr.unit
        when .day_time?
          dt = arr.raw_day_time(row)
          dt.days.to_i64 * NS_PER_DAY + dt.milliseconds.to_i64 * NS_PER_MILLI
        when .month_day_nano?
          mdn = arr.raw_month_day_nano(row)
          raise ArgumentError.new("date_bin does not support month-based stride intervals") if mdn.months != 0
          mdn.days.to_i64 * NS_PER_DAY + mdn.nanoseconds
        else
          raise ArgumentError.new("date_bin does not support YearMonth stride intervals")
        end
      when Columnar::Utf8ViewArray
        parse_stride_string_ns(String.new(arr.raw_bytes(row)))
      when Columnar::Int64Array
        raw = arr.raw_value(row)
        if arr.data_type.kind.duration?
          case arr.data_type.time_unit || Columnar::TimeUnit::Nanosecond
          when .second?      then raw * NS_PER_SEC
          when .millisecond? then raw * NS_PER_MILLI
          when .microsecond? then raw * NS_PER_MICRO
          else                    raw
          end
        else
          raw
        end
      else
        if iv = read_int64(arr, row)
          iv
        else
          nil
        end
      end
    end

    private def self.time_of_day_ns(t : Time) : Int64
      ((t.hour.to_i64 * 3600_i64 + t.minute.to_i64 * 60_i64 + t.second.to_i64) * NS_PER_SEC) + t.nanosecond.to_i64
    end

    private def self.compute_calendar_age(t1 : Time, t2 : Time) : Columnar::IntervalMonthDayNano
      if t1 < t2
        return -compute_calendar_age(t2, t1)
      end
      years = t1.year - t2.year
      months = t1.month - t2.month
      days = t1.day - t2.day
      nanos = time_of_day_ns(t1) - time_of_day_ns(t2)

      if nanos < 0
        nanos += NS_PER_DAY
        days -= 1
      end
      if days < 0
        prev_y = t1.month == 1 ? t1.year - 1 : t1.year
        prev_m = t1.month == 1 ? 12 : t1.month - 1
        days += Time.days_in_month(prev_y, prev_m)
        months -= 1
      end
      if months < 0
        months += 12
        years -= 1
      end
      Columnar::IntervalMonthDayNano.new((years * 12 + months).to_i32, days.to_i32, nanos)
    end

    private def self.register_to_timestamp_variant(
      session : Session,
      name : String,
      unit : Columnar::TimeUnit,
    ) : Nil
      out_dt = Columnar::DataType.timestamp(unit)
      session.register_udf(name, out_dt) do |args, pool|
        raise ArgumentError.new("#{name} expects at least 1 argument") if args.empty?
        len = args[0].length
        builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: out_dt)
        begin
          len.times do |i|
            src_arr, src_idx = unwrap_row(args[0], i)
            if src_arr.is_a?(Columnar::NullColumnArray) || src_arr.null?(src_idx)
              builder.append_null
              next
            end

            t = if args.size > 1 && src_arr.is_a?(Columnar::Utf8ViewArray)
                  fmts = [] of String
                  any_null_fmt = false
                  (1...args.size).each do |f_idx|
                    if f = read_string(args[f_idx], i)
                      fmts << f
                    else
                      any_null_fmt = true
                      break
                    end
                  end
                  if any_null_fmt
                    builder.append_null
                    next
                  end
                  parse_timestamp_string(String.new(src_arr.raw_bytes(src_idx)), fmts)
                elsif src_arr.data_type.kind.timestamp? || src_arr.data_type.kind.date32?
                  read_time(src_arr, src_idx).not_nil!
                elsif src_arr.is_a?(Columnar::Int64Array) || src_arr.is_a?(Columnar::Int32Array) ||
                      src_arr.is_a?(Columnar::Int16Array) || src_arr.is_a?(Columnar::Int8Array) ||
                      src_arr.is_a?(Columnar::UInt64Array) || src_arr.is_a?(Columnar::UInt32Array) ||
                      src_arr.is_a?(Columnar::UInt16Array) || src_arr.is_a?(Columnar::UInt8Array)
                  # DataFusion convention: to_timestamp(int) treats int as seconds,
                  # to_timestamp_millis(int) as millis, to_timestamp_micros(int) as micros,
                  # to_timestamp_seconds(int) as seconds.
                  int_unit = name == "to_timestamp" ? Columnar::TimeUnit::Second : unit
                  timestamp_int64_to_time(read_int64(src_arr, src_idx).not_nil!, int_unit)
                else
                  read_time(src_arr, src_idx, Columnar::TimeUnit::Second).not_nil!
                end
            builder.append(time_to_timestamp_int64(t, unit))
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
    end

    private def self.register_datetime_functions(session : Session) : Nil
      # date_trunc(unit, ts) — honors Timestamp TimeUnit AND supports Date32
      date_trunc_udf = DynamicScalarUDF.new(
        "date_trunc",
        ->(arg_types : Array(Columnar::DataType)) do
          arg_types.size >= 2 ? arg_types[1] : Columnar::DataType.timestamp(Columnar::TimeUnit::Nanosecond)
        end
      ) do |args, pool|
        raise ArgumentError.new("date_trunc expects 2 arguments (unit, ts)") unless args.size == 2
        len = args[1].length
        out_dt = args[1].data_type

        if out_dt.kind.date32?
          builder = Columnar::PrimitiveArrayBuilder(Int32).new(len, pool: pool, data_type: out_dt)
          begin
            len.times do |i|
              unit = read_string(args[0], i)
              t = read_time(args[1], i)
              if unit.nil? || t.nil?
                builder.append_null
              elsif truncated = truncate_time(unit, t)
                builder.append(time_to_date32(truncated))
              else
                raise ArgumentError.new("Unsupported date_trunc unit: #{unit.inspect}")
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        else
          out_unit = out_dt.kind.timestamp? ? (out_dt.time_unit || Columnar::TimeUnit::Nanosecond) : Columnar::TimeUnit::Nanosecond
          builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: out_dt)
          begin
            len.times do |i|
              unit = read_string(args[0], i)
              t = read_time(args[1], i)
              if unit.nil? || t.nil?
                builder.append_null
              elsif truncated = truncate_time(unit, t)
                builder.append(time_to_timestamp_int64(truncated, out_unit))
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
      end
      session.register_udf(date_trunc_udf)

      # extract(part, ts) / date_part(part, ts) — honors Timestamp TimeUnit AND Date32
      extract_fn = ->(args : Array(Columnar::ColumnArray), pool : Columnar::MemoryPool) : Columnar::ColumnArray do
        raise ArgumentError.new("extract expects 2 arguments (part, ts)") unless args.size == 2
        len = args[1].length
        builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            part = read_string(args[0], i)
            t = read_time(args[1], i)
            if part.nil? || t.nil?
              builder.append_null
            elsif val = extract_time_part(part, t)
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
      session.register_udf(BlockScalarUDF.new("extract", Columnar::DataType.int64, &extract_fn))
      session.register_udf(BlockScalarUDF.new("date_part", Columnar::DataType.int64, &extract_fn))

      # now_ns() -> Int64 (nanoseconds since epoch)
      session.register_udf("now_ns", Columnar::DataType.int64, nullable: false) do |args, pool|
        raise ArgumentError.new("now_ns expects 0 or 1 arguments") if args.size > 1
        len = zero_arg_length(args)
        now = Time.utc.to_unix_ns.to_i64
        buf = Columnar::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: false)
        ptr = buf.as_ptr(Int64)
        len.times { |i| ptr[i] = now }
        Columnar::Int64Array.new(buf, len, nil)
      end

      # now() / current_timestamp() -> Timestamp(Nanosecond)
      now_ts_dt = Columnar::DataType.timestamp(Columnar::TimeUnit::Nanosecond)
      now_ts_fn = ->(args : Array(Columnar::ColumnArray), pool : Columnar::MemoryPool) : Columnar::ColumnArray do
        raise ArgumentError.new("now/current_timestamp expects 0 or 1 arguments") if args.size > 1
        len = zero_arg_length(args)
        now = Time.utc.to_unix_ns.to_i64
        buf = Columnar::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: false)
        ptr = buf.as_ptr(Int64)
        len.times { |i| ptr[i] = now }
        Columnar::Int64Array.new(buf, len, nil, now_ts_dt)
      end
      session.register_udf(BlockScalarUDF.new("now", now_ts_dt, nullable: false, &now_ts_fn))
      session.register_udf(BlockScalarUDF.new("current_timestamp", now_ts_dt, nullable: false, &now_ts_fn))

      # current_date() -> Date32
      session.register_udf("current_date", Columnar::DataType.date32, nullable: false) do |args, pool|
        raise ArgumentError.new("current_date expects 0 or 1 arguments") if args.size > 1
        len = zero_arg_length(args)
        today = time_to_date32(Time.utc)
        buf = Columnar::AlignedBuffer.allocate(len.to_i64 * sizeof(Int32), pool: pool, zero: false)
        ptr = buf.as_ptr(Int32)
        len.times { |i| ptr[i] = today }
        Columnar::Int32Array.new(buf, len, nil, Columnar::DataType.date32)
      end

      # to_timestamp / to_timestamp_seconds / to_timestamp_millis / to_timestamp_micros
      register_to_timestamp_variant(session, "to_timestamp", Columnar::TimeUnit::Nanosecond)
      register_to_timestamp_variant(session, "to_timestamp_seconds", Columnar::TimeUnit::Second)
      register_to_timestamp_variant(session, "to_timestamp_millis", Columnar::TimeUnit::Millisecond)
      register_to_timestamp_variant(session, "to_timestamp_micros", Columnar::TimeUnit::Microsecond)

      # to_date(val [, fmt, ...]) -> Date32
      session.register_udf("to_date", Columnar::DataType.date32) do |args, pool|
        raise ArgumentError.new("to_date expects at least 1 argument") if args.empty?
        len = args[0].length
        builder = Columnar::PrimitiveArrayBuilder(Int32).new(len, pool: pool, data_type: Columnar::DataType.date32)
        begin
          len.times do |i|
            src_arr, src_idx = unwrap_row(args[0], i)
            if src_arr.is_a?(Columnar::NullColumnArray) || src_arr.null?(src_idx)
              builder.append_null
              next
            end

            if src_arr.data_type.kind.date32?
              builder.append(src_arr.as(Columnar::Int32Array).raw_value(src_idx))
            elsif src_arr.data_type.kind.timestamp?
              t = read_time(src_arr, src_idx).not_nil!
              builder.append(time_to_date32(t))
            elsif src_arr.is_a?(Columnar::Int64Array) || src_arr.is_a?(Columnar::Int32Array)
              builder.append(read_int64(src_arr, src_idx).not_nil!.to_i32)
            elsif src_arr.is_a?(Columnar::Utf8ViewArray)
              fmts = if args.size > 1
                       list = [] of String
                       any_null_fmt = false
                       (1...args.size).each do |f_idx|
                         if f = read_string(args[f_idx], i)
                           list << f
                         else
                           any_null_fmt = true
                           break
                         end
                       end
                       if any_null_fmt
                         builder.append_null
                         next
                       end
                       list
                     else
                       nil
                     end
              t = parse_timestamp_string(String.new(src_arr.raw_bytes(src_idx)), fmts)
              builder.append(time_to_date32(t))
            else
              raise TypeError.new("to_date does not support #{src_arr.data_type}")
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # to_char(ts, fmt) / strftime(ts, fmt) -> Utf8View
      to_char_fn = ->(args : Array(Columnar::ColumnArray), pool : Columnar::MemoryPool) : Columnar::ColumnArray do
        raise ArgumentError.new("to_char/strftime expects 2 arguments (ts, format)") unless args.size == 2
        len = args[0].length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            t = read_time(args[0], i)
            fmt = read_string(args[1], i)
            if t.nil? || fmt.nil?
              builder.append_null
            else
              builder.append(t.to_s(normalize_strftime_format(fmt)))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("to_char", Columnar::DataType.utf8_view, &to_char_fn))
      session.register_udf(BlockScalarUDF.new("strftime", Columnar::DataType.utf8_view, &to_char_fn))

      # make_date(year, month, day) -> Date32
      session.register_udf("make_date", Columnar::DataType.date32) do |args, pool|
        raise ArgumentError.new("make_date expects 3 arguments (year, month, day)") unless args.size == 3
        len = args[0].length
        builder = Columnar::PrimitiveArrayBuilder(Int32).new(len, pool: pool, data_type: Columnar::DataType.date32)
        begin
          len.times do |i|
            y = read_int64(args[0], i)
            m = read_int64(args[1], i)
            d = read_int64(args[2], i)
            if y.nil? || m.nil? || d.nil?
              builder.append_null
            else
              t = Time.utc(y.to_i32, m.to_i32, d.to_i32)
              builder.append(time_to_date32(t))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # date_bin(stride, source [, origin]) -> Timestamp
      date_bin_udf = DynamicScalarUDF.new(
        "date_bin",
        ->(arg_types : Array(Columnar::DataType)) do
          if arg_types.size >= 2 && arg_types[1].kind.timestamp?
            arg_types[1]
          else
            Columnar::DataType.timestamp(Columnar::TimeUnit::Nanosecond)
          end
        end
      ) do |args, pool|
        raise ArgumentError.new("date_bin expects 2 or 3 arguments (stride, source [, origin])") unless args.size == 2 || args.size == 3
        len = args[1].length
        out_dt = args[1].data_type.kind.timestamp? ? args[1].data_type : Columnar::DataType.timestamp(Columnar::TimeUnit::Nanosecond)
        out_unit = out_dt.time_unit || Columnar::TimeUnit::Nanosecond
        builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: out_dt)
        begin
          len.times do |i|
            stride_ns = read_stride_ns(args[0], i)
            src_t = read_time(args[1], i)
            orig_t = args.size == 3 ? read_time(args[2], i) : Time.unix(0)
            if stride_ns.nil? || src_t.nil? || (args.size == 3 && orig_t.nil?)
              builder.append_null
              next
            end
            raise ArgumentError.new("date_bin stride must be > 0, got #{stride_ns}") if stride_ns <= 0
            orig_ns = orig_t.not_nil!.to_unix_ns.to_i64
            src_ns = src_t.to_unix_ns.to_i64
            diff = src_ns - orig_ns
            binned_ns = orig_ns + (diff // stride_ns) * stride_ns
            binned_t = Time.unix_ns(binned_ns)
            builder.append(time_to_timestamp_int64(binned_t, out_unit))
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(date_bin_udf)

      # age(ts1 [, ts2]) -> Interval(MonthDayNano)
      age_dt = Columnar::DataType.interval(Columnar::IntervalUnit::MonthDayNano)
      session.register_udf("age", age_dt) do |args, pool|
        raise ArgumentError.new("age expects 1 or 2 arguments (ts1 [, ts2])") unless args.size == 1 || args.size == 2
        len = args[0].length
        items = Array(Columnar::IntervalMonthDayNano?).new(len, nil)
        today_midnight = begin
          now = Time.utc
          Time.utc(now.year, now.month, now.day)
        end
        len.times do |i|
          t1 = read_time(args[0], i)
          if args.size == 1
            items[i] = t1 ? compute_calendar_age(today_midnight, t1) : nil
          else
            t2 = read_time(args[1], i)
            items[i] = (t1 && t2) ? compute_calendar_age(t1, t2) : nil
          end
        end
        Columnar::IntervalArray.from_month_day_nano(items, pool: pool)
      end
    end
  end
end
