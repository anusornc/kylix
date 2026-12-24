defmodule Kylix.API.DashboardTest do
  use ExUnit.Case, async: true

  alias Kylix.API.Dashboard

  describe "render/0" do
    test "renders the HTML dashboard containing expected elements" do
      html = Dashboard.render()

      assert is_binary(html)
      assert html =~ "<!DOCTYPE html>"
      assert html =~ "<title>Kylix</title>"
      assert html =~ "Native semantic provenance"
      assert html =~ "Lineage suite"
      assert html =~ "Submit Transaction"
      assert html =~ "id=\"lineageQuery\""
      assert html =~ "id=\"txForm\""
    end
  end
end
