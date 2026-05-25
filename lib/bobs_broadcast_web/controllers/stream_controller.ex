defmodule BobsBroadcastWeb.StreamController do
  @moduledoc """
  Streams live radio audio to listeners via chunked HTTP.

  Each request becomes a long-lived process that subscribes to PubSub
  and pipes MP3 chunks into the response as they arrive from the Broadcaster.
  """

  use BobsBroadcastWeb, :controller

  alias Phoenix.PubSub

  @max_queue_depth 20
  @registry BobsBroadcast.Radio.ListenerRegistry

  def stream(conn, _params) do
    conn =
      conn
      |> put_resp_content_type("audio/mpeg")
      |> put_resp_header("cache-control", "no-cache, no-store")
      |> put_resp_header("connection", "keep-alive")
      |> put_resp_header("x-content-type-options", "nosniff")
      |> send_chunked(200)

    Registry.register(@registry, :listener, %{connected_at: System.monotonic_time()})
    :telemetry.execute([:radio, :listener, :connect], %{count: 1}, %{})

    PubSub.subscribe(BobsBroadcast.PubSub, "radio:stream")
    stream_loop(conn)
  end

  defp stream_loop(conn) do
    receive do
      {:radio_chunk, data, _seq} ->
        case chunk(conn, data) do
          {:ok, conn} ->
            check_backpressure!()
            stream_loop(conn)

          {:error, _reason} ->
            :telemetry.execute([:radio, :listener, :disconnect], %{count: 1}, %{reason: :client_gone})
            conn
        end
    after
      30_000 ->
        :telemetry.execute([:radio, :listener, :disconnect], %{count: 1}, %{reason: :timeout})
        conn
    end
  end

  defp check_backpressure! do
    {:message_queue_len, len} = Process.info(self(), :message_queue_len)

    if len > @max_queue_depth do
      :telemetry.execute([:radio, :listener, :disconnect], %{count: 1}, %{reason: :backpressure, queue_depth: len})
      raise "slow client dropped (queue depth: #{len})"
    end
  end
end
