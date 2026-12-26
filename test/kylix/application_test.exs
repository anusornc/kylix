defmodule Kylix.ApplicationTest do
  use ExUnit.Case, async: false

  alias Kylix.Test.App

  @validators_dir "config/validators"

  setup do
    App.restart()
    :ok
  end

  test "ignores a directory named like a .pub validator file at boot" do
    pub_dir = Path.join(@validators_dir, "directory_validator.pub")
    File.mkdir_p!(pub_dir)

    on_exit(fn ->
      File.rm_rf!(pub_dir)
      App.restart()
    end)

    App.restart()

    validators = Kylix.get_validators()
    refute "directory_validator" in validators
    assert "integration_validator" in validators
  end
end
