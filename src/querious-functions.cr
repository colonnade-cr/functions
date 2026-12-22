require "querious-engine"
require "arrow-variant"
require "./querious/functions/variant"
require "./querious/functions/builtin_functions"

module Querious
  class Session
    # Registers the full built-in vectorized SQL scalar function pack
    # (JSON, strings, date/time, math, and hashing).
    def register_builtin_functions : Nil
      Functions.register_all(self)
    end
  end
end
