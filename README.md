# Building a Native Audio Streaming Server in Elixir

## What we're doing and why

I wanna build an internet radio station. Not "internet radio" in the Spotify sense, but in the old-school sense: a single stream of audio that everyone tunes into at the same time. You hear what everyone else hears. If you connect mid-song, you jump in wherever the stream currently is.

Most people would reach for Icecast here. It's a C program that's been around since 1999, battle-tested, handles hundreds of thousands of listeners. You connect as a "source client," push MP3 bytes into it, and it fans those bytes out to every browser that connects. It works.

But the BEAM can hold thousands of lightweight processes, each with an open HTTP connection, each receiving the same stream of audio bytes. We don't need Icecast. We can build the whole thing ourselves and end up with something simpler to deploy and reason about.

The reason for this? I am on a 7 hour flight to Madrid and it sounded challenging.

So, let's give it a shot.


## The shape of the problem

At 128kbps, you deliver 16,000 bytes per second to each listener. One 4KB chunk every 256 milliseconds. The broadcaster reads chunks from an MP3 file on disk at that pace and hands them to every connected listener.

Three questions matter:

1. Fan-out. How does one process send the same bytes to N listener processes without becoming a bottleneck?
2. Backpressure. A listener's internet connection can't keep up. Do you buffer forever? Drop them?
3. Late joiners. Someone connects mid-song. What do they hear?

Our answers:

1. Phoenix PubSub. One broadcast call, N subscribers get the message. At 4 messages per second with 4KB payloads, 1000 subscribers won't stress it.
2. We disconnect slow clients. Each listener process monitors its own mailbox depth. If messages pile up past ~5 seconds of audio (20 chunks), the process kills itself. The listener's browser sees a broken connection. We'd rather drop you than feed you stale audio.
3. We send from wherever we are. MP3 is frame-based. Each frame starts with a sync word (`0xFFE0` and friends). The browser's decoder scans forward, finds the next frame boundary, and starts playing. There might be a tiny glitch. It's radio.

## Architecture

```
+------------------+
|  MP3 files       |  priv/audio/*.mp3 (128kbps, on disk)
+--------+---------+
         | File.read
         v
+------------------+
|   Broadcaster    |  GenServer: reads chunks at realtime pace
|                  |  broadcasts {:radio_chunk, data, seq} on PubSub
+--------+---------+
         | PubSub "radio:stream"
         v
+------------------+
|  Listener (xN)  |  One process per HTTP connection
|                  |  subscribes to PubSub, writes chunks into response
+--------+---------+
         | chunked HTTP
         v
+------------------+
|  Browser <audio> |  HTML5 audio element, src="/radio/stream"
+------------------+
```

## Prerequisites

This tutorial assumes you know:
- Elixir GenServers and OTP supervision
- Phoenix routing and Plug
- How `send_chunked` / `chunk` work in Plug, or a willingness to read the docs
- Phoenix PubSub basics

The official guides cover most of this. The docs cover the gaps. We won't rehash them here.

You'll also need Elixir 1.14+ and Phoenix 1.7+ installed. If you can run `mix phx.new`, you're good.

---

## Part 0: Fresh Project

We're building this from scratch. No existing codebase to inherit. Start with a new Phoenix project:

```bash
mix phx.new bobs_broadcast --live
cd bobs_broadcast
mix deps.get
```

The `--live` flag gives us LiveView out of the box. We'll use it for the radio UI later.

Create a directory for audio files:

```bash
mkdir -p priv/audio
```

Drop one or more MP3 files in there. Any MP3 encoded at 128kbps will work. If you have something at a different bitrate it'll still play, just slightly fast or slow (the chunk timing assumes 128kbps). For testing, grab any Creative Commons track off the Internet Archive, or encode something with ffmpeg:

```bash
ffmpeg -i some_video.mp4 -vn -codec:a libmp3lame -b:a 128k -ar 44100 -ac 2 priv/audio/track_01.mp3
```

Add MP3s to your `.gitignore` so you don't commit large binaries:

```bash
echo "/priv/audio/*.mp3" >> .gitignore
```

Keep the directory itself tracked with a `.gitkeep`:

```bash
touch priv/audio/.gitkeep
```

That's our starting point. A stock Phoenix app with some MP3s sitting in `priv/audio/`.

---

## Part 1: The Broadcaster

The Broadcaster is the core of the whole system. It's a GenServer that reads MP3 files from `priv/audio/` at realtime pace and broadcasts chunks on PubSub for anyone listening.

### What the Broadcaster does

1. Loads a playlist of MP3 files from `priv/audio/`
2. Reads the first file into memory
3. Every 256ms, slices off 4096 bytes and broadcasts them on PubSub
4. When the file runs out, advances to the next track in the playlist
5. Loops back to the beginning when the playlist is exhausted
6. Broadcasts track metadata changes so the UI can update

### Why a GenServer?

The Broadcaster owns mutable state that changes over time:
- Which track is playing
- How far into the current file we are (byte offset)
- A timer reference for the next chunk
- A sequence counter for ordering
- The playlist and current position within it

A GenServer fits because the state changes on a timer. The timer fires, we slice bytes, broadcast, schedule the next timer. If the process crashes, the supervisor restarts it and playback resumes from the top of the playlist.

### The code

Create `lib/bobs_broadcast/radio/broadcaster.ex`:

```elixir
defmodule BobsBroadcast.Radio.Broadcaster do
  @moduledoc """
  Reads MP3 audio at realtime pace and broadcasts chunks on PubSub.

  Each chunk is 4096 bytes, sent every 256ms, matching 128kbps MP3 bitrate.
  When a track ends, advances to the next file in the playlist.
  """

  use GenServer

  alias Phoenix.PubSub
  require Logger

  @chunk_size 4096
  @chunk_interval_ms 256

  # -- Client API --

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @spec play() :: :ok
  def play, do: GenServer.cast(__MODULE__, :play)

  @spec stop_playback() :: :ok
  def stop_playback, do: GenServer.cast(__MODULE__, :stop)

  @spec now_playing() :: map() | nil
  def now_playing, do: GenServer.call(__MODULE__, :now_playing)

  # -- Server --

  @impl true
  def init(_opts) do
    state = %{
      playing: false,
      current_track: nil,
      audio_data: nil,
      audio_offset: 0,
      timer_ref: nil,
      chunk_sequence: 0,
      playlist: [],
      playlist_index: 0
    }

    {:ok, state}
  end

  @impl true
  def handle_cast(:play, state) do
    state = stop_timer(state)
    playlist = load_playlist()

    case playlist do
      [] ->
        Logger.warning("[radio] No MP3 files found in priv/audio/")
        {:noreply, state}

      files ->
        state = %{state |
          playing: true,
          playlist: files,
          playlist_index: 0,
          audio_data: nil,
          audio_offset: 0
        }

        {:noreply, start_track(state)}
    end
  end

  @impl true
  def handle_cast(:stop, state) do
    state = stop_timer(state)
    broadcast_now_playing(nil)

    {:noreply,
     %{state | playing: false, current_track: nil, audio_data: nil, audio_offset: 0}}
  end

  @impl true
  def handle_call(:now_playing, _from, state) do
    {:reply, state.current_track, state}
  end

  @impl true
  def handle_info(:send_chunk, %{audio_data: nil} = state) do
    {:noreply, state}
  end

  def handle_info(:send_chunk, state) do
    %{audio_data: data, audio_offset: offset, chunk_sequence: seq} = state
    remaining = byte_size(data) - offset

    if remaining <= 0 do
      next_index = rem(state.playlist_index + 1, length(state.playlist))
      state = %{state | playlist_index: next_index, audio_data: nil, audio_offset: 0}
      {:noreply, start_track(state)}
    else
      chunk_size = min(@chunk_size, remaining)
      chunk = binary_part(data, offset, chunk_size)

      PubSub.broadcast(
        BobsBroadcast.PubSub,
        "radio:stream",
        {:radio_chunk, chunk, seq}
      )

      :telemetry.execute(
        [:radio, :broadcaster, :chunk],
        %{size: chunk_size, sequence: seq},
        %{}
      )

      state = %{state |
        audio_offset: offset + chunk_size,
        chunk_sequence: seq + 1
      }

      {:noreply, schedule_chunk(state)}
    end
  end

  # -- Private --

  defp start_track(%{playing: false} = state), do: state

  defp start_track(state) do
    file_path = Enum.at(state.playlist, state.playlist_index)

    case File.read(file_path) do
      {:ok, data} ->
        track_info = %{
          title: Path.basename(file_path, ".mp3"),
          file: file_path,
          started_at: DateTime.utc_now()
        }

        broadcast_now_playing(track_info)
        Logger.info("[radio] Now playing: #{track_info.title}")

        state = %{state |
          current_track: track_info,
          audio_data: data,
          audio_offset: 0
        }

        schedule_chunk(state)

      {:error, reason} ->
        Logger.error("[radio] Can't read #{file_path}: #{inspect(reason)}")
        %{state | playing: false}
    end
  end

  defp load_playlist do
    audio_dir = Application.app_dir(:bobs_broadcast, "priv/audio")

    audio_dir
    |> File.ls!()
    |> Enum.filter(&String.ends_with?(&1, ".mp3"))
    |> Enum.sort()
    |> Enum.map(&Path.join(audio_dir, &1))
  end

  defp schedule_chunk(state) do
    state = stop_timer(state)
    ref = Process.send_after(self(), :send_chunk, @chunk_interval_ms)
    %{state | timer_ref: ref}
  end

  defp stop_timer(%{timer_ref: nil} = state), do: state

  defp stop_timer(%{timer_ref: ref} = state) do
    Process.cancel_timer(ref)
    %{state | timer_ref: nil}
  end

  defp broadcast_now_playing(track_info) do
    PubSub.broadcast(
      BobsBroadcast.PubSub,
      "radio:now_playing",
      {:now_playing, track_info}
    )
  end
end
```

### Walking through it

The constants encode the physics of the stream:

- 128kbps = 16,000 bytes/second
- 4096 bytes / 16,000 bytes/sec = 0.256 seconds per chunk
- So we send one chunk every 256ms

If you send faster, you buffer audio in the client for no reason. If you send slower, you get stuttering. The chunk interval and chunk size are locked to the bitrate.

### The state

Every GenServer is defined by what it carries. Walk through each field:

- `playing` controls whether the timer loop runs. When false, nothing happens.
- `current_track` holds metadata about what's on (title, file path, start time). Gets broadcast to the UI via PubSub so the LiveView can display "Now Playing."
- `audio_data` is the entire MP3 file loaded as a binary. Yes, the whole thing in memory. A 5-minute track at 128kbps is about 5MB. The BEAM handles binaries larger than 64 bytes on a shared reference-counted heap, so holding one in a GenServer's state doesn't copy it around.
- `audio_offset` tracks how many bytes we've already sent. Next chunk starts here.
- `timer_ref` is the reference to the `Process.send_after` timer. We keep this so we can cancel it on stop.
- `chunk_sequence` is a monotonically increasing integer. Every chunk gets a sequence number. Useful for metrics and debugging.
- `playlist` is the list of file paths loaded from `priv/audio/`.
- `playlist_index` is where we are in the playlist.

### The client API

```elixir
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @spec play() :: :ok
  def play, do: GenServer.cast(__MODULE__, :play)

  @spec stop_playback() :: :ok
  def stop_playback, do: GenServer.cast(__MODULE__, :stop)

  @spec now_playing() :: map() | nil
  def now_playing, do: GenServer.call(__MODULE__, :now_playing)
```

Three operations: play, stop, what's on. That's all the outside world needs from a broadcaster. Everything else is internal.

`play` and `stop_playback` are casts (fire and forget) because the caller doesn't need to wait. `now_playing` is a call (synchronous) because it returns a value.

### The play handler

```elixir
  @impl true
  def handle_cast(:play, state) do
    state = stop_timer(state)
    playlist = load_playlist()

    case playlist do
      [] ->
        Logger.warning("[radio] No MP3 files found in priv/audio/")
        {:noreply, state}

      files ->
        state = %{state |
          playing: true,
          playlist: files,
          playlist_index: 0,
          audio_data: nil,
          audio_offset: 0
        }

        {:noreply, start_track(state)}
    end
  end
```

Cancel any running timer, scan the audio directory for MP3 files, and if we find any, start playing from the beginning. If there are no files, log a warning and do nothing. No crash, no exception, just a note in the logs.

### load_playlist

```elixir
  defp load_playlist do
    audio_dir = Application.app_dir(:bobs_broadcast, "priv/audio")

    audio_dir
    |> File.ls!()
    |> Enum.filter(&String.ends_with?(&1, ".mp3"))
    |> Enum.sort()
    |> Enum.map(&Path.join(audio_dir, &1))
  end
```

`Application.app_dir/2` resolves the path to the application's `priv` directory, which works in both development and releases. We sort the files so the playlist order is deterministic. Alphabetical by filename.

### start_track

```elixir
  defp start_track(%{playing: false} = state), do: state

  defp start_track(state) do
    file_path = Enum.at(state.playlist, state.playlist_index)

    case File.read(file_path) do
      {:ok, data} ->
        track_info = %{
          title: Path.basename(file_path, ".mp3"),
          file: file_path,
          started_at: DateTime.utc_now()
        }

        broadcast_now_playing(track_info)
        Logger.info("[radio] Now playing: #{track_info.title}")

        state = %{state |
          current_track: track_info,
          audio_data: data,
          audio_offset: 0
        }

        schedule_chunk(state)

      {:error, reason} ->
        Logger.error("[radio] Can't read #{file_path}: #{inspect(reason)}")
        %{state | playing: false}
    end
  end
```

The first clause is a guard: if we're not playing, don't start a track.

`File.read(file_path)` loads the entire MP3 into a single binary. A 5-minute track at 128kbps is about 5MB. We want the whole thing in memory because we'll be slicing 4096-byte chunks off it hundreds of times per track. Each slice via `binary_part` is a sub-binary reference (O(1), no copy) rather than a disk read.

We broadcast `track_info` on `"radio:now_playing"` so the LiveView updates. Then we schedule the first chunk.

If the file can't be read (permissions, missing, corrupted), we log the error and stop playing. Don't crash, don't skip to the next track, just stop. The operator can see what went wrong in the logs.

### The chunk loop

The core of the whole thing. Every 256ms:

```elixir
  @impl true
  def handle_info(:send_chunk, %{audio_data: nil} = state) do
    {:noreply, state}
  end

  def handle_info(:send_chunk, state) do
    %{audio_data: data, audio_offset: offset, chunk_sequence: seq} = state
    remaining = byte_size(data) - offset

    if remaining <= 0 do
      next_index = rem(state.playlist_index + 1, length(state.playlist))
      state = %{state | playlist_index: next_index, audio_data: nil, audio_offset: 0}
      {:noreply, start_track(state)}
    else
      chunk_size = min(@chunk_size, remaining)
      chunk = binary_part(data, offset, chunk_size)

      PubSub.broadcast(
        BobsBroadcast.PubSub,
        "radio:stream",
        {:radio_chunk, chunk, seq}
      )

      :telemetry.execute(
        [:radio, :broadcaster, :chunk],
        %{size: chunk_size, sequence: seq},
        %{}
      )

      state = %{state |
        audio_offset: offset + chunk_size,
        chunk_sequence: seq + 1
      }

      {:noreply, schedule_chunk(state)}
    end
  end
```

The first clause handles a stale `:send_chunk` message arriving after we've cleared the audio data. Just ignore it.

The second clause does the work. Calculate how many bytes remain. If zero or less, the track is done: advance the playlist index (wrapping around with `rem`), nil out the audio data, and start the next track. If there are bytes remaining, slice off a chunk.

`binary_part(data, offset, chunk_size)` doesn't copy bytes. Elixir binaries larger than 64 bytes live on a shared heap. `binary_part` returns a "sub-binary" that references the original data with an offset and length. So each chunk we broadcast is a tiny reference, not a 4KB copy. The BEAM does the right thing here without us asking.

After broadcasting, we emit a telemetry event (more on this in Part 3), advance the offset and sequence counter, and schedule the next chunk.

### Track transitions

When a track runs out of bytes, we compute the next index:

```elixir
      next_index = rem(state.playlist_index + 1, length(state.playlist))
```

`rem` wraps around to 0 when we hit the end of the playlist. The radio loops forever. When it reaches the last track, it goes back to the first one.

### Timer helpers

```elixir
  defp schedule_chunk(state) do
    state = stop_timer(state)
    ref = Process.send_after(self(), :send_chunk, @chunk_interval_ms)
    %{state | timer_ref: ref}
  end

  defp stop_timer(%{timer_ref: nil} = state), do: state

  defp stop_timer(%{timer_ref: ref} = state) do
    Process.cancel_timer(ref)
    %{state | timer_ref: nil}
  end
```

`Process.send_after` is the clock. Every 256ms, it fires `:send_chunk`, we slice and broadcast, then schedule the next one. `stop_timer` cancels a pending timer so we don't get stale `:send_chunk` messages after stopping or transitioning tracks.

We always stop the old timer before scheduling a new one. This prevents double-firing if something calls `schedule_chunk` twice.

### broadcast_now_playing

```elixir
  defp broadcast_now_playing(track_info) do
    PubSub.broadcast(
      BobsBroadcast.PubSub,
      "radio:now_playing",
      {:now_playing, track_info}
    )
  end
```

This sends track metadata to anyone subscribed to `"radio:now_playing"`. The RadioLive LiveView listens on that topic and updates the "Now Playing" display. This is separate from the audio stream topic (`"radio:stream"`) because the UI only needs metadata once per track, not 4 times per second.

### What we've built

The Broadcaster is about 160 lines of code. The core loop is:

1. Timer fires every 256ms
2. Slice 4096 bytes from the current MP3 binary
3. Broadcast on PubSub
4. Schedule next timer
5. When the file runs out, advance to next track

No TCP connections to manage. No external process to babysit. No protocol to implement. PubSub handles the fan-out, and the BEAM handles the concurrency.

---

## Part 2: The HTTP Streaming Endpoint

The Broadcaster pushes chunks onto PubSub 4 times per second. Now we need something on the other end: an HTTP endpoint that a browser's `<audio>` element can point at and receive a continuous stream of MP3 data.

In a traditional web framework, this would be awkward. HTTP requests come in, get handled, return a response, done. A streaming endpoint breaks that model because the response never finishes. You open the connection, start sending bytes, and keep going until the listener disconnects or the stream ends.

Bandit (Phoenix's HTTP server) handles this fine. Each request is its own BEAM process. That process can live as long as it wants. There's no thread pool to exhaust, no event loop to block. If you have 1000 listeners, you have 1000 processes, each doing nothing most of the time (sleeping in a `receive` block for 256ms, waking up to write 4KB, sleeping again). The BEAM scheduler is built for this workload.

### The approach

1. Browser hits `GET /radio/stream`
2. We send HTTP headers (`Content-Type: audio/mpeg`, chunked transfer encoding)
3. Register ourselves in a Registry so we can count listeners
4. Subscribe to the `"radio:stream"` PubSub topic
5. Enter a receive loop: get a chunk message, write it to the connection, repeat
6. If the client disconnects, `chunk/2` returns `{:error, _}` and we exit
7. If we fall too far behind (mailbox fills up), we kill ourselves

### The code

Create `lib/bobs_broadcast_web/controllers/stream_controller.ex`:

```elixir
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
```

That's the entire thing. About 50 lines. Let's walk through it.

### send_chunked

```elixir
    conn =
      conn
      |> put_resp_content_type("audio/mpeg")
      |> put_resp_header("cache-control", "no-cache, no-store")
      |> put_resp_header("connection", "keep-alive")
      |> put_resp_header("x-content-type-options", "nosniff")
      |> send_chunked(200)
```

`send_chunked(conn, 200)` sends the HTTP response headers immediately with status 200 and `Transfer-Encoding: chunked`. From this point on, we can call `chunk(conn, data)` as many times as we want to send more bytes. The connection stays open.

The headers:
- `audio/mpeg` tells the browser this is MP3 data. The `<audio>` element knows what to do with it.
- `no-cache, no-store` prevents any caching layer from trying to buffer the whole "response" (it never ends).
- `keep-alive` is the default in HTTP/1.1 but we're explicit about it.
- `x-content-type-options: nosniff` stops browsers from trying to sniff the content type. It's MP3, trust us.

### Registry and telemetry

```elixir
    Registry.register(@registry, :listener, %{connected_at: System.monotonic_time()})
    :telemetry.execute([:radio, :listener, :connect], %{count: 1}, %{})
```

We register ourselves in the ListenerRegistry before entering the receive loop. This gives us a live count of connected listeners at any point via `Registry.count/1`. When this process dies (for any reason), the BEAM automatically removes the registration. No cleanup code needed.

The telemetry event lets metrics reporters track connection rates.

### The receive loop

```elixir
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
```

This is a tail-recursive receive loop. The process sits in `receive`, waiting for the next PubSub message. When `{:radio_chunk, data, seq}` arrives, we write it to the HTTP connection via `chunk/2`.

Two exit conditions:

1. `chunk/2` returns `{:error, _}`. The client disconnected. The TCP connection is gone. We return `conn` and the process exits normally.
2. The `after 30_000` timeout fires. No chunks arrived in 30 seconds. The broadcaster probably isn't running. We close the connection rather than leaving the client hanging forever.

The tail recursion means this process uses constant stack space. It can run for hours, days, whatever. No stack overflow, no growing memory. Each iteration is: receive message, write bytes, loop.

### Backpressure

```elixir
  defp check_backpressure! do
    {:message_queue_len, len} = Process.info(self(), :message_queue_len)

    if len > @max_queue_depth do
      :telemetry.execute([:radio, :listener, :disconnect], %{count: 1}, %{reason: :backpressure, queue_depth: len})
      raise "slow client dropped (queue depth: #{len})"
    end
  end
```

This is the safety valve. After each successful `chunk/2` call, we check our own mailbox. If there are more than 20 messages queued up, the client is too slow. We're writing bytes to TCP slower than the broadcaster is producing them.

20 messages at 4096 bytes each is about 80KB, or ~5 seconds of audio. If a client is 5 seconds behind, they're never going to catch up. We raise, Bandit catches the exception, closes the connection, the process dies. Clean.

Why `raise` instead of a graceful shutdown? Two reasons:
1. It's honest. Something is wrong. Make it visible.
2. Bandit's error handling does the right thing (log, close, clean up). We don't need to duplicate that.

A client whose connection dropped will have their browser's `<audio>` element fire an error event. They can reconnect. The next connection starts fresh from wherever the broadcaster currently is in the stream.

### What about multiple listeners?

Each listener that connects to `/radio/stream` spawns a new Bandit process. That process subscribes to the same `"radio:stream"` PubSub topic. PubSub delivers the same chunk message to all subscribers. Each listener process writes it to its own HTTP connection independently.

10 listeners = 10 processes, all subscribed, all receiving the same broadcasts.
100 listeners = 100 processes.
1000 listeners = 1000 processes.

The BEAM scheduler distributes them across CPU cores. Each process uses about 2KB of memory for its own state (the `conn` struct and the receive loop). The MP3 chunk data in the PubSub message is a shared binary reference, not copied per-process.

At 1000 listeners and 4 broadcasts per second, that's 4000 message deliveries per second. Each delivery is a pointer copy (the chunk binary is shared). The total bandwidth is 1000 * 16KB/sec = 16MB/sec outbound. Whether your network card and upstream can handle that is a different question, but the BEAM won't break a sweat.

---

## Part 3: Wiring It Up

We have the two main pieces. Now we need to connect them into the running application: supervision tree, router, Registry, telemetry, and the LiveView for the UI.

### Application supervisor

In `lib/bobs_broadcast/application.ex`, add the Registry and Broadcaster to the children list:

```elixir
  def start(_type, _args) do
    children = [
      BobsBroadcastWeb.Telemetry,
      BobsBroadcast.Repo,
      {DNSCluster, query: Application.get_env(:bobs_broadcast, :dns_cluster_query) || :ignore},
      {Phoenix.PubSub, name: BobsBroadcast.PubSub},
      {Registry, keys: :duplicate, name: BobsBroadcast.Radio.ListenerRegistry},
      BobsBroadcast.Radio.Broadcaster,
      BobsBroadcastWeb.Endpoint
    ]

    opts = [strategy: :one_for_one, name: BobsBroadcast.Supervisor]
    Supervisor.start_link(children, opts)
  end
```

Two new entries in the children list:

```elixir
{Registry, keys: :duplicate, name: BobsBroadcast.Radio.ListenerRegistry},
BobsBroadcast.Radio.Broadcaster,
```

The Registry starts before the Broadcaster because the Broadcaster might reference it (and the StreamController will). Order matters in a supervision tree: children start top to bottom.

We use `keys: :duplicate` because multiple processes register under the same key (`:listener`). This isn't a name registry (unique keys for process lookup). It's a group registry (many processes, one key, easy counting).

### Router

In `lib/bobs_broadcast_web/router.ex`, add two routes.

The streaming endpoint goes outside the browser pipeline because `<audio>` makes a plain GET request with no CSRF token and no session cookie:

```elixir
  scope "/radio", BobsBroadcastWeb do
    get "/stream", StreamController, :stream
  end
```

The LiveView goes inside the browser pipeline so it gets the full session, CSRF protection, and layout:

```elixir
  scope "/", BobsBroadcastWeb do
    pipe_through :browser

    get "/", PageController, :home
    live "/radio", RadioLive
  end
```

The streaming endpoint lives outside `:browser` because putting it through the browser pipeline would waste cycles on session cookies and CSRF tokens that the `<audio>` element doesn't send.

### Telemetry

In `lib/bobs_broadcast_web/telemetry.ex`, add radio metrics and a periodic measurement for listener count.

In the `metrics/0` function, add:

```elixir
      # Radio Streaming Metrics
      counter("radio.broadcaster.chunk.count"),
      summary("radio.broadcaster.chunk.size", unit: :byte),
      last_value("radio.listener.total"),
      counter("radio.listener.connect.count"),
      counter("radio.listener.disconnect.count")
```

In the `periodic_measurements/0` function, add:

```elixir
      {__MODULE__, :measure_radio_listeners, []}
```

And define the measurement function:

```elixir
  def measure_radio_listeners do
    count = Registry.count(BobsBroadcast.Radio.ListenerRegistry)
    :telemetry.execute([:radio, :listener], %{total: count}, %{})
  end
```

This runs every 10 seconds (the default poller interval) and emits the current listener count. `Registry.count/1` returns the number of registered processes. Since each listener registers on connect and the registration dies with the process, this is always an accurate live count. No bookkeeping, no counter to increment/decrement manually.

### The LiveView

Create `lib/bobs_broadcast_web/live/radio_live.ex`:

```elixir
defmodule BobsBroadcastWeb.RadioLive do
  use BobsBroadcastWeb, :live_view

  alias BobsBroadcast.Radio.Broadcaster

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      Phoenix.PubSub.subscribe(BobsBroadcast.PubSub, "radio:now_playing")
    end

    listener_count = Registry.count(BobsBroadcast.Radio.ListenerRegistry)

    socket =
      socket
      |> assign(:now_playing, Broadcaster.now_playing())
      |> assign(:listener_count, listener_count)
      |> assign(:playing, Broadcaster.now_playing() != nil)

    {:ok, socket}
  end

  @impl true
  def handle_info({:now_playing, track_info}, socket) do
    {:noreply,
     socket
     |> assign(:now_playing, track_info)
     |> assign(:playing, track_info != nil)}
  end

  @impl true
  def handle_event("play", _params, socket) do
    Broadcaster.play()
    {:noreply, assign(socket, :playing, true)}
  end

  @impl true
  def handle_event("stop", _params, socket) do
    Broadcaster.stop_playback()
    {:noreply, assign(socket, :playing, false)}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div style="max-width: 500px; margin: 40px auto; font-family: monospace;">
      <h1>Bob's Broadcast</h1>

      <div style="background: #111; color: #0f0; padding: 20px; border-radius: 8px; margin-bottom: 20px;">
        <div :if={@now_playing} style="font-size: 18px; margin-bottom: 8px;">
          {@now_playing.title}
        </div>
        <div :if={!@now_playing} style="color: #666; font-style: italic;">
          Nothing playing
        </div>
      </div>

      <div style="margin-bottom: 20px;">
        <button :if={!@playing} phx-click="play" style="padding: 10px 20px; font-size: 16px;">
          Play
        </button>
        <button :if={@playing} phx-click="stop" style="padding: 10px 20px; font-size: 16px;">
          Stop
        </button>
      </div>

      <div style="margin-bottom: 20px;">
        <h3>Listen</h3>
        <audio id="radio-player" controls src="/radio/stream" style="width: 100%;"></audio>
      </div>

      <div style="color: #666; font-size: 12px;">
        Listeners: {@listener_count}
      </div>
    </div>
    """
  end
end
```

### How the LiveView works

The LiveView subscribes to `"radio:now_playing"` on mount (only when `connected?/1` is true, meaning the WebSocket is up, not during the initial static render). When the Broadcaster starts a new track, it broadcasts `{:now_playing, track_info}` on that topic. The LiveView receives it via `handle_info` and updates the display. No polling. The UI updates the instant a track changes.

The `<audio>` element has `src="/radio/stream"`. When the page loads, the browser makes a GET request to our StreamController endpoint. The response never finishes. Chunked MP3 data flows in. The browser decodes and plays it. The `controls` attribute gives the user a play/pause button and volume slider.

The Play/Stop buttons call `Broadcaster.play()` and `Broadcaster.stop_playback()` via LiveView events. In a production app you'd put these behind authentication so random visitors can't stop your stream. For a tutorial, direct calls are fine.

`listener_count` is fetched once on mount. In a more polished version you'd update it on a timer or subscribe to a topic for count changes. Good enough for now.

---

## Interlude: Why This Works (And Why Icecast Exists)

We just replaced a battle-tested C program with about 200 lines of Elixir. Icecast has been around since 1999. It handles hundreds of thousands of concurrent listeners in production at radio stations worldwide. So why roll our own?

Icecast is good at what it does. But Erlang/OTP was designed for this kind of problem, and since we're already running on the BEAM, we have access to primitives that make audio fan-out trivial in ways that weren't available to the Icecast authors in 1999.

### What Icecast does under the hood

Icecast is a C program. It manages connections using either threads or an event loop (depending on the platform and configuration). A source client connects and pushes audio. Icecast copies that audio into a buffer. Listener threads wake up, read from the buffer, write to their sockets.

This works, but it has costs:

- You deploy and monitor a separate process. It has its own config file, its own logs, its own failure modes.
- Authentication between your app and Icecast is a shared password over HTTP Basic Auth.
- Metadata updates go through a separate admin HTTP API.
- Buffer management is a global configuration choice. Too small and listeners get dropped. Too large and you waste memory.
- Adding custom logic (skip tracks, adjust bitrate per listener) means modifying C code or building a controller layer around the admin API.

### What the BEAM gives us

**Preemptive scheduling.** The BEAM scheduler switches between processes every 4000 reductions (roughly 4000 function calls). This is preemptive, not cooperative: a process can only be suspended at function calls or receive points, but the scheduler enforces the limit regardless of what the process wants to do. A listener process that blocks on a slow TCP write doesn't starve other listeners. In a threaded C program, you manage this yourself with non-blocking I/O and event loops. The BEAM does it for you, always.

See [The BEAM Book, Chapter: Scheduling](https://github.com/happi/theBeamBook/blob/master/chapters/scheduling.asciidoc) and [Hamidreza Soleimani's scheduler details post](https://hamidreza-s.github.io/erlang/scheduling/real-time/preemptive/migration/2016/02/09/erlang-scheduler-details.html) for the full picture.

**Per-process garbage collection.** Each Erlang process has its own stack and heap, allocated in the same memory block, growing toward each other. When they meet, the garbage collector fires. It uses a generational semi-space copying collector (Cheney's algorithm): live data gets copied to a new heap, dead data is abandoned. Young objects get collected frequently. Objects that survive multiple collections get promoted to an old generation that's collected less often.

The key point for us: this all happens per-process. When one listener process triggers a GC, only that process pauses, for microseconds. Every other listener keeps streaming uninterrupted. In a C program like Icecast, malloc/free contention or a stop-the-world collector can cause all listeners to stutter simultaneously.

See the [official Erlang GC documentation](https://www.erlang.org/doc/apps/erts/garbagecollection.html) and [Erlang Solutions' GC writeup](https://www.erlang-solutions.com/blog/erlang-garbage-collector/) for deeper detail.

**Binary reference counting.** When the Broadcaster broadcasts a 4KB chunk, it doesn't copy 4KB to each of 1000 listener processes. Binaries larger than 64 bytes live on a shared heap. Each process gets a reference (a pointer and a length). The actual bytes exist once in memory. The reference count tracks when it's safe to free. 1000 listeners don't cost 1000x the memory of the audio data.

**Lightweight processes.** Each listener costs about 2KB of memory and a few microseconds to spawn. Icecast pre-allocates a thread pool or uses epoll to multiplex. Both approaches work, but processes are simpler: one listener, one process, done. No connection pooling, no multiplexing, no "max clients" configuration to tune.

**Fault isolation.** If one listener process crashes (slow client, network error, whatever), no other listener is affected. The process dies, its memory is freed, the TCP connection closes. In a threaded program, an unhandled error in one thread can corrupt shared state or crash the whole process.

**PubSub as a primitive.** PubSub is built on top of message passing. The Broadcaster doesn't know or care how many listeners exist. It broadcasts a message. PubSub delivers it. If there are 0 listeners, the message goes nowhere. If there are 10,000, it goes to all of them. The Broadcaster code is identical either way. In Icecast, the source client code and the listener management code are tightly coupled through shared buffer state.

### Things Icecast does that we don't

To be fair about what we're giving up:

- Burst-on-connect. Icecast can send a configurable burst of buffered audio when a new listener connects, so playback starts instantly. We start from the current chunk, which means the listener might wait up to 256ms for the first byte. Not a big deal in practice.
- Multiple mount points. Icecast can serve different streams on different URLs. We could add this (different PubSub topics, different broadcaster instances), but we don't need it.
- Relay/clustering. Icecast can relay streams between servers for geographic distribution. For us, that's a deployment concern. A load balancer in front of multiple BEAM nodes, each running their own Broadcaster, would do the same thing.
- ICY metadata in-band. Icecast injects track titles into the MP3 stream using the Shoutcast/ICY metadata protocol. Some players display this. We deliver track titles through LiveView PubSub instead, which works for our web UI but not for standalone MP3 players like VLC.

### The real win

The biggest advantage is operational simplicity, not performance. The radio is part of the application. One deployment, one set of logs, one supervision tree. When the Broadcaster crashes, the supervisor restarts it. When a listener connects, it's just another Bandit process. When we want to add features (per-listener bitrate adaptation, listening history, authenticated streams), we write Elixir code in the same codebase. No HTTP API calls to an external process. No config file synchronization. No "is Icecast running?" health checks.

We traded a proven external dependency for ~200 lines of code that we fully understand and control. Whether that's a good trade depends on your situation. For a side project on a flight to Madrid? Absolutely.

---

## Running It

Start the Phoenix server:

```bash
mix phx.server
```

Open `http://localhost:4000/radio` in your browser. You should see the radio UI with a Play button.

Click Play. If you have MP3 files in `priv/audio/`, the Broadcaster will load the playlist and start chunking. The "Now Playing" display will update with the track title (derived from the filename). The `<audio>` element will start receiving data and playing it.

Open the same URL in a second browser tab. Both tabs play the same stream, synced to wherever the Broadcaster currently is. The second tab joins mid-stream and the MP3 decoder finds the next frame boundary on its own. You might hear a tiny pop. That's it.

Open your terminal where the server is running. You'll see log lines:

```
[info] [radio] Now playing: track_01
```

And if you have the ConsoleReporter enabled in telemetry, you'll see metrics:

```
[Telemetry.Metrics.ConsoleReporter] Got new event!
Event name: radio.broadcaster.chunk
Measurements: %{sequence: 42, size: 4096}
```

### Testing with multiple listeners

Open 5-10 tabs. Each one creates a new connection to `/radio/stream`, spawning a new process. They all receive the same PubSub messages. The Broadcaster doesn't know or care how many are connected. It broadcasts the same chunk whether one or a thousand processes are listening.

To simulate a slow client, you can throttle a tab's network in browser DevTools. Set the download speed to something below 16KB/s (the stream's bitrate). Within a few seconds, the process's mailbox will fill up past 20 messages, and the backpressure check will kill the connection. You'll see it in the logs:

```
[error] #PID<0.1234.0> running BobsBroadcastWeb.StreamController terminated
** (RuntimeError) slow client dropped (queue depth: 21)
```

The other tabs keep playing. That's the isolation guarantee.

### What to try next

A few things you could add to this project:

- A playlist manager that lets you reorder tracks without restarting
- A skip button that advances to the next track
- Authentication so only you can control playback
- A persistent listener count that updates in the LiveView via PubSub
- ICY metadata injection for VLC compatibility
- Multiple streams on different topics

The foundation is solid. Each of these is an incremental addition to what we've already built.
