defmodule Kylix.Eval.EpcisSuite do
  @moduledoc """
  EPCIS traceability query files and expected bindings under `eval/epcis/`.
  """

  @queries [
    "trace-item",
    "location-events",
    "transformation-outputs",
    "current-disposition"
  ]

  def names, do: @queries

  def query(name) when is_binary(name) do
    File.read!(path(["eval", "epcis", "queries", "#{name}.sparql"]))
  end

  def expected(name) when is_binary(name) do
    ["eval", "epcis", "expected", "#{name}.json"]
    |> path()
    |> File.read!()
    |> Jason.decode!()
  end

  defp path(segments), do: Path.expand(Path.join(segments))
end
