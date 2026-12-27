defmodule KylixWeb.ErrorHTML do
  @moduledoc """
  HTML error pages for the dashboard.
  """

  use KylixWeb, :html

  def render(template, _assigns) do
    Phoenix.Controller.status_message_from_template(template)
  end
end
