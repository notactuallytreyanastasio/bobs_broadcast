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
      # Track done, advance to next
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
