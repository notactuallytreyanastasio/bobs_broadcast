defmodule BobsBroadcastWeb.PageController do
  use BobsBroadcastWeb, :controller

  def home(conn, _params) do
    render(conn, :home)
  end
end
