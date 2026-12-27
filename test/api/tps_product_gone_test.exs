defmodule Kylix.API.TpsProductGoneTest do
  use ExUnit.Case, async: true

  test "TPS run module is not loaded" do
    refute Code.ensure_loaded?(Kylix.Benchmark.TransactionSpeed)
  end

  test "TPS visualizer is not loaded" do
    refute Code.ensure_loaded?(Kylix.Benchmark.ResultVisualizer)
  end

  test "legacy EEx dashboard is gone" do
    refute Code.ensure_loaded?(Kylix.API.Dashboard)
    refute File.exists?(Path.expand("priv/templates/dashboard.html.eex"))
  end

  test "AuthFlow HTML is gone" do
    refute File.exists?(Path.expand("lib/frontend/index.html"))
  end
end
