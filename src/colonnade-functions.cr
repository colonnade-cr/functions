require "colonnade-engine"
require "arrow-variant"
require "./colonnade/functions/variant"
require "./colonnade/functions/builtin_functions"

module Colonnade
  class Session
    # Registers the full built-in vectorized SQL scalar function pack
    # (JSON, Variant, strings, date/time, math, nested, crypto/hashing, and
    # observability time-series UDFs) on this session.
    #
    # ```
    # require "colonnade-functions"
    #
    # session = Colonnade::Session.new
    # session.register_builtin_functions
    # batches = session.collect(session.sql("SELECT UPPER('colonnade') AS name, SHA256('hello') AS digest"))
    # batches.each(&.release)
    # ```
    def register_builtin_functions : Nil
      Functions.register_all(self)
    end
  end
end
