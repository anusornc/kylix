defmodule KylixWeb.Layouts do
  @moduledoc """
  Root and app layouts for the LiveView dashboard.
  """

  use KylixWeb, :html

  embed_templates("layouts/root*")

  attr(:flash, :map, required: true)
  attr(:current_page, :atom, default: :overview)
  attr(:inner_content, :any, required: true)

  def app(assigns) do
    ~H"""
    <a class="skip-link" href="#main">Skip to content</a>
    <div class="app-shell">
      <header class="topbar">
        <a class="brand-mark" href={~p"/"} aria-label="Kylix overview">
          <span class="brand-glyph" aria-hidden="true">K</span>
          <span>
            <strong>Kylix</strong>
            <small>Native semantic provenance</small>
          </span>
        </a>

        <nav class="site-nav" aria-label="Dashboard">
          <.nav_link href={~p"/"} page={:overview} current={@current_page}>Overview</.nav_link>
          <.nav_link href={~p"/submit"} page={:submit} current={@current_page}>Submit</.nav_link>
          <.nav_link href={~p"/console"} page={:console} current={@current_page}>Query</.nav_link>
          <.nav_link href={~p"/lineage"} page={:lineage} current={@current_page}>Lineage</.nav_link>
          <.nav_link href={~p"/roster"} page={:roster} current={@current_page}>Validators</.nav_link>
        </nav>

        <button type="button" class="theme-toggle" id="themeToggle" phx-hook="ThemeToggle" aria-pressed="false">
          Theme
          <span data-theme-label>Light</span>
        </button>
      </header>

      <main id="main" class="main">
        <.flash_group flash={@flash} />
        {@inner_content}
      </main>

      <footer class="footer">
        <p>Kylix dashboard · Phoenix LiveView · vendored graph assets, no CDN</p>
      </footer>
    </div>
    """
  end

  attr(:href, :string, required: true)
  attr(:page, :atom, required: true)
  attr(:current, :atom, required: true)
  slot(:inner_block, required: true)

  defp nav_link(assigns) do
    ~H"""
    <a href={@href} aria-current={if @page == @current, do: "page"}>{render_slot(@inner_block)}</a>
    """
  end

  attr(:flash, :map, required: true)

  defp flash_group(assigns) do
    ~H"""
    <div id="flash-group" aria-live="polite">
      <p :if={msg = Phoenix.Flash.get(@flash, :info)} class="status-banner is-ok" id="flash-info">{msg}</p>
      <p :if={msg = Phoenix.Flash.get(@flash, :error)} class="status-banner is-error" id="flash-error">{msg}</p>
    </div>
    """
  end
end
