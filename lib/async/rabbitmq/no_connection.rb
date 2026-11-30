# frozen_string_literal: true

require_relative "error"

module Async
  module RabbitMQ
    # Internal: the +no_connection+ and +wait_timeout+ options of
    # publishers and consumers, which say what to do when something needs a
    # connection and the client has none.
    #
    # [no_connection] :wait (the default) waits for one; :raise raises
    #                 NoConnectionError at once.
    # [wait_timeout]  with :wait, seconds to wait before raising
    #                 NoConnectionError; nil (the default) waits for as long
    #                 as it takes. An outage shorter than that is waited
    #                 out, and callers that would only retry - a browser
    #                 reconnecting a stream, say - are held back for that
    #                 long instead of coming straight back to fail again.
    module NoConnection
      POLICIES = %i[wait raise].freeze

      # Raises ArgumentError for a pair that makes no sense.
      def self.check(no_connection, wait_timeout)
        unless POLICIES.include?(no_connection)
          raise ArgumentError, "no_connection must be :wait or :raise (got #{no_connection.inspect})"
        end
        unless wait_timeout.nil? || (wait_timeout.is_a?(Numeric) && wait_timeout.positive?)
          raise ArgumentError, "wait_timeout must be a positive number of seconds or nil " \
                               "(got #{wait_timeout.inspect})"
        end
        return unless no_connection == :raise && wait_timeout

        raise ArgumentError, "wait_timeout is how long no_connection: :wait waits; :raise does not wait"
      end

      # True if the pair can end in NoConnectionError instead of waiting.
      def self.bounded?(no_connection, wait_timeout)
        no_connection == :raise || !wait_timeout.nil?
      end

      # When to stop waiting, from now; nil to wait for ever.
      def self.deadline(no_connection, wait_timeout)
        return Deadline.new(0, nil) if no_connection == :raise

        wait_timeout && Deadline.new(wait_timeout, wait_timeout)
      end

      def self.clock = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      class Deadline
        def initialize(seconds, timeout)
          @timeout = timeout
          @at      = NoConnection.clock + seconds
        end

        def remaining = @at - NoConnection.clock
        def expired? = remaining <= 0

        def error(endpoint)
          if @timeout
            NoConnectionError.new("No connection to #{endpoint} within #{@timeout}s (wait_timeout: #{@timeout})")
          else
            NoConnectionError.new("No connection to #{endpoint}, and no_connection: :raise does not wait for one")
          end
        end
      end
    end
  end
end
