defmodule KylixWeb.ErrorJSON do
  @moduledoc """
  JSON error bodies for unmatched dashboard JSON requests.
  """

  def render(template, _assigns) do
    %{status: "error", message: Phoenix.Controller.status_message_from_template(template)}
  end
end
