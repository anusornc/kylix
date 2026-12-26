defmodule Mix.Tasks.Eval.KylixTest do
  use ExUnit.Case
  import ExUnit.CaptureIO

  alias Kylix.Test.App
  alias Mix.Tasks.Eval.Kylix, as: EvalKylix

  setup do
    App.restart()
  end

  test "mix eval.kylix emits the correctness table" do
    parent = self()

    output =
      capture_io(fn ->
        send(parent, {:run, EvalKylix.run([])})
      end)

    assert_received {:run, :ok}
    assert output =~ "not answerable"
    assert output =~ "activity:plot"
    assert output =~ "Kylix"
  end
end
