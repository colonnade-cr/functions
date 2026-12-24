require "querious-engine"
require "arrow-variant"
require "./querious/functions/variant"
require "./querious/functions/builtin_functions"

module Querious
  class Session
    # Registers the full built-in vectorized SQL scalar function pack
    # (JSON, Variant, strings, date/time, math, nested, crypto/hashing, and
    # observability time-series UDFs) on this session.
    #
    # ```
    # require "querious-functions"
    #
    # session = Querious::Session.new
    # session.register_builtin_functions
    # batches = session.collect(session.sql("SELECT UPPER('querious') AS name, SHA256('hello') AS digest"))
    # batches.each(&.release)
    # ```
    def register_builtin_functions : Nil
      Functions.register_all(self)
    end
  end
end
