# frozen_string_literal: true

require_relative "helper"

RSpec.describe Async::RabbitMQ::Rpc, :integration do
  include V1Helpers

  def with_client(port: RABBITMQ_PORT, endpoint_options: {}, **options)
    with_vhost do |vhost|
      Async::RabbitMQ::Client.open(endpoint(vhost: vhost, port: port, **endpoint_options),
                                   reconnect_interval: 0.1, **options) do |client|
        yield client, vhost
      end
    end
  end

  def current_connection(client)
    client.instance_variable_get(:@connection)
  end

  # Answers every request on +queue+ with what the block makes of it, until
  # the example ends. Returns the requests it has seen.
  def responder(client, queue = "price", &block)
    block ||= ->(message) { "reply to #{message.body}" }
    seen     = []
    consumer = client.queue(queue).consumer
    Async(transient: true) do
      consumer.each do |message|
        seen << message
        answer = block.call(message)
        message.reply(answer) if answer
        message.ack
      end
    end
    wait_for { consumer.consumer_tag }
    seen
  end

  it "publishes a request and returns the message that answers it" do
    with_client do |client, _|
      seen  = responder(client)
      rpc   = client.rpc
      reply = rpc.request("ABC-1", routing_key: "price", content_type: "text/plain")

      expect(reply).to be_a(Async::RabbitMQ::Message)
      expect(reply.body).to eq("reply to ABC-1")
      expect(reply.settlement).to eq(:ack)
      request = seen.first
      expect(request.reply_to).to eq(rpc.reply_queue)
      expect(request.correlation_id).to eq(reply.correlation_id)
      expect(request.content_type).to eq("text/plain")
      expect(request).not_to be_persistent
      expect(request.expiration).to eq("30000")
      expect(rpc.pending_count).to eq(0)
      expect(rpc.reply_via).to eq(:queue)
    end
  end

  it "gives each of many fibers its own answer, whatever order they come back in" do
    with_client do |client, _|
      # The later a request, the sooner its answer.
      requests = client.queue("price").consumer
      Async(transient: true) do
        requests.each do |message|
          message.ack
          Async do
            sleep(0.2 - (message.body.to_i * 0.015))
            message.reply("answer #{message.body}")
          end
        end
      end
      rpc     = client.rpc
      asking  = (0...10).map { |i| Async { rpc.request(i.to_s, routing_key: "price").body } }

      expect(asking.map(&:wait)).to eq((0...10).map { |i| "answer #{i}" })
    end
  end

  it "goes through an exchange, by name or from the Exchange" do
    with_client do |client, _|
      responder(client)
      exchange = client.exchange("orders", :topic)
      client.queue("price").bind(exchange, routing_key: "order.price.*")

      expect(client.rpc("orders").request("a", routing_key: "order.price.uk").body).to eq("reply to a")
      expect(exchange.rpc.request("b", routing_key: "order.price.fr").body).to eq("reply to b")
      expect(exchange.rpc.exchange).to eq("orders")
    end
  end

  it "raises NoReplyError when nothing answers in time, and drops an answer that comes late" do
    with_client do |client, _|
      held = []
      seen = responder(client) { |message| held << message and nil }
      rpc  = client.rpc(timeout: 0.3)
      expect(rpc.timeout).to eq(0.3)

      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      expect { rpc.request("slow", routing_key: "price") }
        .to raise_error(Async::RabbitMQ::NoReplyError, /No reply within 0.3s/)
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be_between(0.25, 1)
      expect(seen.first.expiration).to eq("300")
      expect(rpc.pending_count).to eq(0)

      # The late answer is nobody's, and the next request is not given it.
      held.first.reply("too late")
      seen.clear
      expect { rpc.request("again", routing_key: "price", timeout: 0.2) }
        .to raise_error(Async::RabbitMQ::NoReplyError)
      expect(seen.map(&:body)).to eq(%w[again])
    end
  end

  it "raises ReturnedError at once when no queue takes the request" do
    with_client do |client, _|
      rpc = client.rpc(timeout: 5)
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      expect { rpc.request("x", routing_key: "nobody.home") }.to raise_error(Async::RabbitMQ::ReturnedError)
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 2
      expect(rpc.pending_count).to eq(0)
    end
  end

  it "fails a request that is waiting when the connection is lost, and carries on with a new reply queue" do
    with_client do |client, _|
      answering = true
      seen  = responder(client) { |message| answering ? "reply to #{message.body}" : nil }
      rpc   = client.rpc
      first = current_connection(client)
      queue = rpc.reply_queue
      expect(rpc.request("before", routing_key: "price").body).to eq("reply to before")

      answering = false
      waiting   = Async do
        rpc.request("during", routing_key: "price")
      rescue Async::RabbitMQ::Error => error
        error
      end
      # Taken by the broker and by whoever should answer: only the reply is owed.
      wait_for { seen.size == 2 }
      sever!(first)
      expect(waiting.wait).to be_a(Async::RabbitMQ::ReplyLostError)
      expect(rpc.pending_count).to eq(0)

      answering = true
      expect(rpc.request("after", routing_key: "price", timeout: 5).body).to eq("reply to after")
      expect(rpc.reply_queue).not_to eq(queue)
      expect(current_connection(client)).not_to equal(first)
    end
  end

  it "waits for a connection, within the timeout, when asked while there is none" do
    skip "toxiproxy not available" unless toxiproxy_available?

    with_client(port: TOXIPROXY_PORT, endpoint_options: { timeout: 1 }) do |client, _|
      responder(client)
      rpc = client.rpc
      toxiproxy_rabbitmq.down do
        wait_for { !client.connected? }
        expect { rpc.request("x", routing_key: "price", timeout: 0.3) }
          .to raise_error(Async::RabbitMQ::NoReplyError)
      end
      # The responder's consumer has to come back as well.
      wait_for { client.connected? }
      reply = nil
      wait_for(timeout: 10) do
        reply = rpc.request("y", routing_key: "price", timeout: 1)
      rescue Async::RabbitMQ::NoReplyError, Async::RabbitMQ::ReplyLostError
        false
      end
      expect(reply.body).to eq("reply to y")
    end
  end

  it "raises ClosedError from a request that is waiting when it is closed, and from any made after" do
    with_client do |client, _|
      responder(client) { nil }
      rpc     = client.rpc
      waiting = Async do
        rpc.request("x", routing_key: "price")
      rescue Async::RabbitMQ::Error => error
        error
      end
      wait_for { rpc.pending_count == 1 }
      rpc.close

      expect(waiting.wait).to be_a(Async::RabbitMQ::ClosedError)
      expect(rpc).to be_closed
      expect { rpc.request("y", routing_key: "price") }.to raise_error(Async::RabbitMQ::ClosedError)
      rpc.close
    end
  end

  it "is closed with its client, and by the block form" do
    held = nil
    with_client do |client, _|
      responder(client)
      client.rpc { |rpc| expect((held = rpc).request("x", routing_key: "price").body).to eq("reply to x") }
      expect(held).to be_closed
      expect(client.queue?(held.reply_queue)).to be false # its reply queue went with it
      held = client.rpc
    end
    expect { held.request("x", routing_key: "price") }.to raise_error(Async::RabbitMQ::ClosedError)
  end

  it "refuses options it does not have, and properties that are its own to set" do
    with_client do |client, _|
      expect { client.rpc(reply_via: :direct) }.to raise_error(ArgumentError, /reply_via/)
      expect { client.rpc(timeout: 0) }.to raise_error(ArgumentError, /timeout/)
      rpc = client.rpc
      expect { rpc.request("x", reply_to: "mine") }.to raise_error(ArgumentError, /reply_to/)
      expect { rpc.request("x", correlation_id: "mine") }.to raise_error(ArgumentError, /correlation_id/)
      expect { rpc.request("x", timeout: -1) }.to raise_error(ArgumentError, /timeout/)
    end
  end

  describe "Message#reply" do
    it "carries the properties given, and refuses a message with nowhere to reply to" do
      with_client do |client, _|
        responder(client) do |message|
          message.reply("{}", content_type: "application/json", headers: { "status" => 200 })
          nil
        end
        reply = client.rpc.request("x", routing_key: "price")
        expect(reply.content_type).to eq("application/json")
        expect(reply.headers["status"]).to eq(200)

        queue = client.queue("plain")
        client.publisher { |publisher| publisher.publish("no reply_to", routing_key: queue) }
        queue.consumer do |consumer|
          consumer.each do |message|
            expect { message.reply("x") }.to raise_error(Async::RabbitMQ::Error, /no reply_to/)
            expect { message.reply(:x) }.to raise_error(ArgumentError)
            message.ack
            consumer.stop
          end
        end
      end
    end

    it "returns false for a message whose channel has gone" do
      with_client do |client, _|
        seen  = responder(client) { nil }
        first = current_connection(client)
        Async do
          client.rpc.request("x", routing_key: "price", timeout: 2)
        rescue Async::RabbitMQ::Error
          nil
        end
        wait_for { seen.size == 1 }
        sever!(first)
        wait_for { seen.first.stale? }
        expect(seen.first.reply("late")).to be(false)
      end
    end
  end
end
