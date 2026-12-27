defmodule KylixWeb.ErrorJSON do
  @moduledoc """
  JSON error bodies for unmatched dashboard JSON requests.
  """

  def render("404.json", _assigns) do
    %{status: "error", message: "Route not found"}
  end

  def render(template, _assigns) do
    %{status: "error", message: Phoenix.Controller.status_message_from_template(template)}
  end
end
