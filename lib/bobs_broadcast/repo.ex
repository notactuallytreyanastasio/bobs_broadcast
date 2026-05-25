defmodule BobsBroadcast.Repo do
  use Ecto.Repo,
    otp_app: :bobs_broadcast,
    adapter: Ecto.Adapters.Postgres
end
