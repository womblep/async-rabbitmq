# frozen_string_literal: true

require_relative "error"
require_relative "consumer"

module Async
  module RabbitMQ
    # A consumer for something short-lived - a stream to one browser, one
    # request's worth of events - that leaves nothing behind when it ends.
    #
    #   stream = client.transient_consumer(prefetch: 50).bind("events", routing_key: "user.42.*")
    #   stream.each do |message|
    #     sse.write(message.body)
    #     message.ack
    #   end
    #   # The consumer is closed and its queue deleted, however #each ended.
    #
    # Its queue is its own: named by the broker, exclusive to its connection
    # and auto-delete. There is no queue to name and no other queue to
    # consume.
    #
    # #each runs once. Whatever ends it closes the consumer and deletes the
    # queue, with whatever was in it: #stop, a +break+, an exception from
    # the block, the broker cancelling the consumer, the connection going, or
    # the consumer or its client being closed. #each returns why, as
    # Consumer#each does: :stopped, :cancelled, :connection_lost or :closed.
    # A second #each raises ClosedError.
    #
    # A lost connection ends it with :connection_lost, and never waits for
    # the next one: the queue, and anything waiting in it, went with the
    # connection, and a stream carrying on from a new queue would have
    # silently missed what was published in between. That includes a
    # connection lost after the consumer was made and before #each began.
    #
    # Closing a transient consumer that never ran deletes its queue too.
    #
    # Options:
    #
    # [prefetch]        unsettled messages the broker sends at once. Default
    #                   100; nil for no limit.
    # [queue_arguments] arguments for the queue (x-max-length, say).
    # [arguments]       arguments for basic.consume.
    # [no_connection]   :wait (the default) or :raise: what making it and
    #                   #bind do while the client has no connection. :raise
    #                   raises NoConnectionError at once.
    # [wait_timeout]    with :wait, seconds to wait for a connection before
    #                   raising NoConnectionError. Default nil: for as long
    #                   as it takes. For a stream per browser, a few seconds
    #                   rides out a short outage and keeps clients that would
    #                   only retry from coming straight back.
    class TransientConsumer
      def initialize(client, prefetch: 100, queue_arguments: {}, arguments: {}, no_connection: :wait,
                     wait_timeout: nil)
        @closed   = false
        @ran      = false
        @consumer = Consumer.new(client, nil, prefetch: prefetch, exclusive: true, on_connection_loss: :end,
                                              queue_arguments: queue_arguments, arguments: arguments,
                                              no_connection: no_connection, wait_timeout: wait_timeout,
                                              auto_delete: true, link: self)
      end

      # The client the consumer is attached to.
      def client = @consumer.client

      # The name the broker gave the queue.
      def queue_name = @consumer.queue_name

      def prefetch = @consumer.prefetch
      def no_connection = @consumer.no_connection
      def wait_timeout = @consumer.wait_timeout
      def consumer_tag = @consumer.consumer_tag
      def running? = @consumer.running?
      def closed? = @closed

      def exclusive? = true

      # Bind the queue to +exchange+ (an Exchange or its name). See
      # Consumer#bind.
      def bind(exchange, **options)
        raise ClosedError, "This consumer has been closed" if @closed

        @consumer.bind(exchange, **options)
        self
      end

      # Undo a #bind.
      def unbind(exchange, **options)
        raise ClosedError, "This consumer has been closed" if @closed

        @consumer.unbind(exchange, **options)
        self
      end

      # Consume, yielding one Message at a time to the block in the calling
      # fiber, as Consumer#each does. Runs once; however it ends, the
      # consumer is then closed and its queue deleted. Returns why it ended.
      def each(&block)
        raise ArgumentError, "TransientConsumer#each needs a block" unless block
        raise ClosedError, "This consumer has been closed" if @closed
        raise Error, "A transient consumer runs once, and this one is running" if @ran

        @ran = true
        begin
          # Its queue went with a connection lost before now.
          return :connection_lost unless @consumer.own_queue_open?

          @consumer.each(&block)
        ensure
          close
        end
      end

      # Ask a running #each to end. It returns :stopped, and the consumer is
      # closed. See Consumer#stop.
      def stop
        @consumer.stop
      end

      # Close the consumer and delete its queue, stopping #each if it is
      # running. Messages left unsettled go with the queue.
      def close
        return if @closed

        @closed = true
        @consumer.close
        nil
      end

      def inspect
        state = @closed ? "closed" : (running? ? "running" : "idle")
        "#<#{self.class.name} queue=#{queue_name.inspect} #{state}>"
      end
    end
  end
end
