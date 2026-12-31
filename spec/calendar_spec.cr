require "./spec_helper"

private alias Part = QueryFlow::Functions::TimePart
private alias Calendar = QueryFlow::Functions::Calendar

# What `Calendar.extract` should return, computed with the standard library.
private def reference(part : Part, t : Time) : Int64
  case part
  in .year?            then t.year
  in .iso_year?        then t.calendar_week[0]
  in .quarter?         then (t.month - 1) // 3 + 1
  in .month?           then t.month
  in .week?            then t.calendar_week[1]
  in .day?             then t.day
  in .hour?            then t.hour
  in .minute?          then t.minute
  in .second?          then t.second
  in .millisecond?     then t.millisecond
  in .microsecond?     then t.nanosecond // 1_000
  in .nanosecond?      then t.nanosecond
  in .day_of_week?     then t.day_of_week.value % 7
  in .iso_day_of_week? then t.day_of_week.value
  in .day_of_year?     then t.day_of_year
  in .decade?          then t.year // 10
  in .century?         then (t.year - 1) // 100 + 1
  in .millennium?      then (t.year - 1) // 1000 + 1
  in .epoch?           then t.to_unix
  end.to_i64
end

# The start of the `part` that `t` is in, computed with the standard library.
private def start_of(part : Part, t : Time) : Time
  case part
  when .nanosecond?  then t
  when .microsecond? then t - (t.nanosecond % 1_000).nanoseconds
  when .millisecond? then t - (t.nanosecond % 1_000_000).nanoseconds
  when .second?      then t.at_beginning_of_second
  when .minute?      then t.at_beginning_of_minute
  when .hour?        then t.at_beginning_of_hour
  when .day?         then t.at_beginning_of_day
  when .week?        then t.at_beginning_of_week
  when .month?       then t.at_beginning_of_month
  when .quarter?     then t.at_beginning_of_quarter
  when .year?        then t.at_beginning_of_year
  when .decade?      then Time.utc(Math.max(t.year // 10 * 10, 1), 1, 1)
  when .century?     then Time.utc((t.year - 1) // 100 * 100 + 1, 1, 1)
  else                    Time.utc((t.year - 1) // 1000 * 1000 + 1, 1, 1)
  end
end

private def times : Array(Time)
  rng = Random.new(4)
  first = Time.utc(1, 1, 8)
  edges = [first, Time.utc(9999, 12, 31, 23, 59, 59), Time.utc(1970, 1, 1), Time.utc(1969, 12, 31, 23, 59, 59, nanosecond: 999_999_999)]
  [1600, 1900, 1904, 1999, 2000, 2001, 2015, 2016, 2020, 2021, 2024, 2100].each do |year|
    [{1, 1}, {1, 4}, {2, 28}, {3, 1}, {6, 30}, {7, 1}, {12, 28}, {12, 31}].each { |(month, day)| edges << Time.utc(year, month, day, 13, 7, 9, nanosecond: 123_456_789) }
  end
  edges + Array.new(3_000) { first + rng.rand(3_652_000).days + rng.rand(86_400).seconds + rng.rand(1_000_000_000).nanoseconds }
end

describe QueryFlow::Functions::Calendar do
  it "extracts every part like Time does" do
    times.each do |t|
      day = t.to_unix // 86_400
      ns = (t.to_unix % 86_400) * 1_000_000_000 + t.nanosecond
      Part.each { |part| {part, t, Calendar.extract(part, day, ns)}.should eq({part, t, reference(part, t)}) }
    end
  end

  it "truncates to every part like Time does" do
    times.each do |t|
      Part.values.select(&.truncatable?).each do |part|
        micros = t.to_unix * 1_000_000 + t.nanosecond // 1_000
        start = start_of(part, t)
        expected = start.to_unix * 1_000_000 + start.nanosecond // 1_000
        {part, t, Calendar.truncate(part, micros, 86_400_000_000_i64)}.should eq({part, t, expected})
        days = t.to_unix // 86_400
        {part, t, Calendar.truncate(part, days, 1_i64)}.should eq({part, t, start.to_unix // 86_400}) unless part.value < Part::Day.value
      end
    end
  end

  it "leaves dates alone when truncating to less than a day" do
    Calendar.truncate(Part::Hour, 20_000_i64, 1_i64).should eq(20_000)
  end

  it "raises when the result does not fit" do
    expect_raises(ArithmeticError) { Calendar.truncate(Part::Millennium, 0_i64, Calendar::NS_PER_DAY) }
  end
end

describe "date functions on unusual arguments" do
  it "handles strings outside the nanosecond range, varying units, and NULLs" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(runtime_env: QueryFlow::RuntimeEnv.new(memory_pool: pool))
      QueryFlow::Functions.register_all(session)
      rows = session.collect(session.sql(<<-SQL))
        SELECT extract(unit, day) AS part, extract('year', '2500-01-02') AS far, date_trunc(unit, day) AS start
        FROM (VALUES ('Year', DATE '2024-02-29'), ('MONTH', DATE '2024-02-29'), ('month', DATE '1969-12-31'), (NULL, DATE '2000-01-01'), ('day', NULL)) AS t(unit, day)
        SQL
      rows.flat_map { |b| b.row_count.times.map { |i| {b[0].as(Arrow::Int64Array)[i], b[1].as(Arrow::Int64Array)[i], b[2].as(Arrow::Int32Array)[i]} }.to_a }.should eq([
        {2024, 2500, 19723}, {2, 2500, 19754}, {12, 2500, -31}, {nil, 2500, nil}, {nil, 2500, nil},
      ])
      rows.each(&.release)

      expect_raises(ArgumentError, /Unsupported extract part: "fortnight"/) { session.collect(session.sql("SELECT extract('fortnight', DATE '2024-02-29')")) }
      expect_raises(ArgumentError, /Unsupported date_trunc unit: "epoch"/) { session.collect(session.sql("SELECT date_trunc('epoch', DATE '2024-02-29')")) }
    end
  end
end
