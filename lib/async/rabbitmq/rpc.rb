# frozen_string_literal: true

require "securerandom"
require "async"
require "async/promise"

require_relative "error"
require_relative "publisher"
require_relative "consumer"

module Async
  module RabbitMQ
    # Ask a question over the broker and wait for the answer.
    #
    #   rpc   = client.rpc("orders")
    #   reply = rpc.request("ABC-1", routing_key: "order.price", timeout: 5)
    #   reply.body
    #
    # #request publishes the message with a +reply_to+ and a +correlation_id+
    # and returns the Message that comes back carrying the same id. Many
    # fibers can ask through one Rpc at once; each waits only for its own
    # answer. Whoever answers does it with Message#reply:
    #
    #   client.consumer("order.price").each do |message|
    #     message.reply(price_of(message.body))
    #     message.ack
    #   end
    #
    # == Where the answers come back
    #
    # To a queue of the Rpc's own, which the broker names: exclusive to its
    # connection and gone when that goes. +reply_via: :queue+ says so, and
    # is the default and for now the only choice.
    #
    # == What can go wrong
    #
    # [NoReplyError]    no answer came within +timeout+. The request may or
    #                   may not have been acted on.
    # [ReplyLostError]  the connection was lost while the request waited.
    #                   The queue the answer was to come back to went with
    #                   it, so the answer can no longer arrive. The request
    #                   may or may not have been acted on; asking again is
    #                   the caller's call.
    # [ReturnedError]   no queue was bound to take the request. Requests are
    #                   published +mandatory+ so that this is an error at
    #                   once and not a timeout.
    #
    # And whatever Publisher#publish raises. After a lost connection the Rpc
    # declares a new queue on the next one and carries on; a request made
    # while there is no connection waits for one, within its timeout.
    #
    # Options:
    #
    # [timeout]    seconds #request waits for the answer, unless it is given
    #              its own. Default 30; nil to wait for ever.
    # [reply_via]  :queue. See above.
    #
    # The rest are the Publisher's. Two have other defaults here: +mandatory+
    # is true, and +persistent+ is false, because a request whose answer has
    # nowhere to go after a broker restart is not worth writing to disk.
    #
    # A request carries its timeout as the message's +expiration+, so that
    # one nobody has picked up by then is dropped by the broker and not
    # answered to nobody. Give +expiration:+ to say otherwise.
    class Rpc
      DEFAULT_TIMEOUT = 30
      REPLY_VIA       = %i[queue].freeze

      attr :client, :exchange

      # Seconds #request waits unless told otherwise; nil for no limit.
      attr :timeout

      # :queue.
      attr :reply_via

      def initialize(client, exchange = "", reply_via: :queue, timeout: DEFAULT_TIMEOUT, mandatory: true,
                     persistent: false, **publisher_options)
        unless REPLY_VIA.include?(reply_via)
          raise ArgumentError, "reply_via must be :queue (got #{reply_via.inspect})"
        end

        check_timeout(timeout)
        @client    = client
        @exchange  = exchange.respond_to?(:name) ? exchange.name : exchange.to_s
        @reply_via = reply_via
        @timeout   = timeout
        @pending   = {} # correlation id => Promise for the reply
        @closed    = false
        @failure   = nil
        # Resolved while there is a reply queue to name in a request;
        # replaced when the connection that queue was on is lost.
        @ready     = Async::Promise.new
        @publisher = Publisher.new(client, @exchange, mandatory: mandatory, persistent: persistent,
                                                      **publisher_options)
        begin
          @replies = Consumer.new(client, nil, on_connection_loss: :end)
        rescue Exception # rubocop:disable Lint/RescueException
          @publisher.close(timeout: 0)
          raise
        end
        @replies.on_attach { @ready.resolve(true) unless @ready.resolved? }
        @ready.resolve(true)
        @listener = client.spawn { listen }
      end

      # The queue the answers come back to. The name changes when the queue
      # is declared again on a new connection.
      def reply_queue
        @replies.queue_name
      end

      # How many requests are waiting for their answer.
      def pending_count
        @pending.size
      end

      def closed?
        @closed
      end

      # Publish +body+ as a request and return the Message that answers it,
      # already acknowledged. Raises as the class comment says.
      #
      # +timeout+ covers everything: the wait for a connection, the publish
      # and the answer. The rest are what Publisher#publish takes, other than
      # +reply_to+ and +correlation_id+, which are the Rpc's to set.
      def request(body, routing_key: "", timeout: @timeout, **properties)
        if properties.key?(:reply_to) || properties.key?(:correlation_id)
          raise ArgumentError, "reply_to and correlation_id are set by the Rpc"
        end

        check_timeout(timeout)
        id      = SecureRandom.uuid
        waiting = Async::Promise.new
        ask     = lambda do
          queue = register(id, waiting)
          properties[:expiration] ||= (timeout * 1000).ceil if timeout
          @publisher.publish(body, routing_key: routing_key, reply_to: queue, correlation_id: id, **properties)
          waiting.wait
        end
        begin
          timeout ? Async::Task.current.with_timeout(timeout, &ask) : ask.call
        rescue Async::TimeoutError
          raise NoReplyError, "No reply within #{timeout}s to the request sent to exchange #{@exchange.inspect} " \
                              "with routing key #{routing_key.to_s.inspect}"
        ensure
          @pending.delete(id)
        end
      end

      # Close the Rpc: its publisher and its reply queue. Requests still
      # waiting raise ClosedError.
      def close
        return if @closed

        @closed = true
        @replies.close
        @publisher.close
        release(ClosedError.new("This Rpc has been closed"))
        nil
      end

      def inspect
        state = @closed ? "closed" : "open"
        "#<#{self.class.name} exchange=#{@exchange.inspect} reply_queue=#{reply_queue.inspect} " \
          "pending=#{@pending.size} #{state}>"
      end

      private

      def check_timeout(timeout)
        return if timeout.nil? || (timeout.is_a?(Numeric) && timeout.positive?)

        raise ArgumentError, "timeout must be a positive number of seconds or nil (got #{timeout.inspect})"
      end

      # Wait until there is a reply queue, then put +waiting+ down for +id+
      # and return the queue's name. Nothing yields between the last look at
      # the queue and the request being on the list, so a connection lost
      # from here on finds the request there and fails it.
      def register(id, waiting)
        loop do
          raise ClosedError, "This Rpc has been closed" if @closed
          raise @failure if @failure

          ready = @ready
          break if ready.resolved?

          ready.wait
        end
        @pending[id] = waiting
        @replies.queue_name
      end

      # Take the answers off the reply queue for as long as there is one.
      def listen
        loop do
          result = @replies.each do |message|
            message.ack
            answer(message)
          end
          unless result == :connection_lost
            # The queue was taken away, or the consumer or its client closed.
            ended(result == :cancelled ? Error.new("The reply queue of this Rpc was deleted") : nil)
            break
          end

          @ready = Async::Promise.new if @ready.resolved?
          release(ReplyLostError.new)
        end
      rescue Error => error
        # The broker refused the queue, or the client gave up reconnecting.
        ended(error.is_a?(ClosedError) ? nil : error)
      end

      def answer(message)
        waiting = @pending.delete(message.correlation_id)
        if waiting
          waiting.resolve(message)
        else
          # Its request stopped waiting, or it was never ours.
          @client.logger.debug(self, "A reply nobody is waiting for was dropped",
                               correlation_id: message.correlation_id.to_s)
        end
      end

      # No more answers will come. +error+ is why, if it was not a close.
      def ended(error)
        if error
          @failure = error
          @client.logger.error(self, "Rpc to #{@exchange.inspect} can no longer receive replies", exception: error)
        else
          @closed = true
        end
        error ||= ClosedError.new("This Rpc has been closed")
        @ready.reject(error) unless @ready.resolved?
        release(error)
      end

      # Fail every request that is waiting.
      def release(error)
        pending, @pending = @pending, {}
        pending.each_value { |waiting| waiting.reject(error) unless waiting.resolved? }
      end
    end
  end
end
