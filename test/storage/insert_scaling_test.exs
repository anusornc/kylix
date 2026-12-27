defmodule Kylix.Storage.InsertScalingTest do
  use ExUnit.Case, async: false

  alias Kylix.Storage.DAGEngine
  alias Kylix.Test.App

  setup do
    App.restart()
    :ok
  end

  test "1,500 stores keep sequential ids" do
    ids =
      Enum.map(1..1_500, fn i ->
        {:ok, id} = DAGEngine.store(%{subject: "s#{i}", predicate: "p", object: "o#{i}"})
        id
      end)

    assert List.first(ids) == "1"
    assert List.last(ids) == "1500"
    assert length(Enum.uniq(ids)) == 1_500
  end
end
