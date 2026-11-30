# frozen_string_literal: true

require_relative "helper"

RSpec.describe Async::RabbitMQ::TransientConsumer, :integration do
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

  def queue_info(vhost, name)
    http_get("/api/queues/#{URI.encode_www_form_component(vhost)}").find { |q| q["name"] == name }
  end

  def publish(events, *bodies, routing_key: "")
    events.publisher { |publisher| bodies.each { |body| publisher.publish(body, routing_key: routing_key) } }
  end

  it "consumes from an exclusive, auto-delete queue the broker names, and is gone once stopped" do
    with_client do |client, vhost|
      events = client.exchange("events", :topic)
      stream = client.transient_consumer(prefetch: 10).bind(events, routing_key: "user.42.*")
      expect(stream.queue_name).to start_with("amq.gen-")
      expect(stream).to be_exclusive
      expect(stream.prefetch).to eq(10)
      info = nil
      wait_for { info = queue_info(vhost, stream.queue_name) }
      expect(info).to include("exclusive" => true, "auto_delete" => true, "durable" => false)

      publish(events, "a", "b", routing_key: "user.42.update")
      publish(events, "other", routing_key: "user.7.update")
      seen   = []
      result = stream.each do |message|
        seen << message.body
        message.ack
        stream.stop if seen.size == 2
      end

      expect(result).to eq(:stopped)
      expect(seen).to eq(%w[a b])
      expect(stream).to be_closed
      expect(client.queue?(stream.queue_name)).to be false
      expect { stream.each { nil } }.to raise_error(Async::RabbitMQ::ClosedError)
      expect { stream.bind(events) }.to raise_error(Async::RabbitMQ::ClosedError)
    end
  end

  it "is closed, and its queue deleted, by a break" do
    with_client do |client, _|
      events = client.exchange("events", :fanout)
      stream = client.transient_consumer.bind(events)
      publish(events, "a", "b", "c")
      stream.each { |message| break if message.body == "b" }

      expect(stream).to be_closed
      expect(client.queue?(stream.queue_name)).to be false
    end
  end

  it "is closed, and its queue deleted, by an exception from the block, which it raises" do
    with_client do |client, _|
      events = client.exchange("events", :fanout)
      stream = client.transient_consumer.bind(events)
      publish(events, "a")

      expect { stream.each { raise ArgumentError, "bad event" } }.to raise_error(ArgumentError, "bad event")
      expect(stream).to be_closed
      expect(client.queue?(stream.queue_name)).to be false
    end
  end

  it "returns :cancelled when the broker cancels it" do
    with_client do |client, _|
      stream  = client.transient_consumer
      running = Async { stream.each(&:ack) }
      wait_for { stream.consumer_tag }
      # Nobody else can delete an exclusive queue (the management API
      # refuses), so the broker's cancel is played here: cancelled at the
      # broker, which auto-deletes the queue, and the client told.
      consumer = stream.instance_variable_get(:@consumer)
      channel  = consumer.instance_variable_get(:@channel)
      channel.call(AMQ::Protocol::Basic::Cancel.encode(channel.id, stream.consumer_tag, false),
                   AMQ::Protocol::Basic::CancelOk)
      consumer.cancelled(nil)

      expect(running.wait).to eq(:cancelled)
      expect(stream).to be_closed
      expect(client.queue?(stream.queue_name)).to be false
    end
  end

  it "returns :connection_lost when the connection goes, and does not carry on on the next" do
    with_client do |client, _|
      events  = client.exchange("events", :fanout)
      stream  = client.transient_consumer.bind(events)
      name    = stream.queue_name
      first   = current_connection(client)
      running = Async { stream.each(&:ack) }
      wait_for { stream.consumer_tag }
      sever!(first)

      expect(running.wait).to eq(:connection_lost)
      expect(stream).to be_closed
      wait_for { client.connected? && !current_connection(client).equal?(first) }
      expect(client.queue?(name)).to be false
    end
  end

  it "returns :connection_lost at once when the connection went before each began" do
    with_client do |client, _|
      stream = client.transient_consumer
      first  = current_connection(client)
      sever!(first)
      wait_for { client.connected? && !current_connection(client).equal?(first) }

      got = []
      expect(stream.each { |message| got << message }).to eq(:connection_lost)
      expect(got).to be_empty
      expect(stream).to be_closed
    end
  end

  it "deletes its queue when closed without ever running" do
    with_client do |client, _|
      stream = client.transient_consumer.bind(client.exchange("events", :fanout))
      name   = stream.queue_name
      stream.close

      expect(client.queue?(name)).to be false
      expect { stream.each { nil } }.to raise_error(Async::RabbitMQ::ClosedError)
    end
  end

  it "ends a running each with :closed when it or its client is closed" do
    with_client do |client, _|
      stream  = client.transient_consumer
      running = Async { stream.each(&:ack) }
      wait_for { stream.consumer_tag }
      stream.close
      expect(running.wait).to eq(:closed)
      expect(client.queue?(stream.queue_name)).to be false
    end

    held = running = nil
    with_client do |client, _|
      held    = client.transient_consumer
      running = Async { held.each(&:ack) }
      wait_for { held.consumer_tag }
    end
    expect(running.wait).to eq(:closed)
    expect(held).to be_closed
  end

  it "is closed by the block form" do
    with_client do |client, _|
      held = nil
      client.transient_consumer { |stream| held = stream }
      expect(held).to be_closed
      expect(client.queue?(held.queue_name)).to be false
    end
  end

  it "refuses a second each while the first runs, and takes no queue name" do
    with_client do |client, _|
      stream  = client.transient_consumer
      running = Async { stream.each(&:ack) }
      wait_for { stream.consumer_tag }
      expect { stream.each { nil } }.to raise_error(Async::RabbitMQ::Error, /runs once/)
      expect(stream).to be_running
      stream.stop
      expect(running.wait).to eq(:stopped)

      expect { client.transient_consumer("mine") }.to raise_error(ArgumentError)
      expect { client.transient_consumer(on_cancel: :resubscribe) }.to raise_error(ArgumentError)
      expect { client.transient_consumer.each }.to raise_error(ArgumentError, /block/)
    end
  end
end
