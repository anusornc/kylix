defmodule Kylix.Query.SparqlPackagingGoneTest do
  use ExUnit.Case, async: true

  test "Mix does not depend on :sparql" do
    refute :sparql in mix_dep_apps()
  end

  test "Mix does not depend on :rdf" do
    refute :rdf in mix_dep_apps()
  end

  test "Relation.puml is gone" do
    refute File.exists?(Path.expand("lib/query/Relation.puml"))
  end

  test "SparqlEngine still exports execute/1" do
    assert Code.ensure_loaded?(Kylix.Query.SparqlEngine)
    assert function_exported?(Kylix.Query.SparqlEngine, :execute, 1)
  end

  defp mix_dep_apps do
    Mix.Project.config()
    |> Keyword.fetch!(:deps)
    |> Enum.map(&dep_app/1)
  end

  defp dep_app({app, _req}), do: app
  defp dep_app({app, _req, _opts}), do: app
end
