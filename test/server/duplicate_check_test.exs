defmodule Kylix.DuplicateCheckTest do
  use ExUnit.Case, async: false

  alias Kylix.Test.App
  alias Kylix.Test.Attester

  setup do
    App.restart()

    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("dup_check_attester", public_key)

    on_exit(fn ->
      try do
        :meck.unload(Kylix.Storage)
      catch
        :error, {:not_mocked, _} -> :ok
      end
    end)

    {:ok, private_key: private_key, attester: attester}
  end

  test "propagates storage query errors instead of treating them as unique", %{
    private_key: private_key,
    attester: attester
  } do
    :ok = :meck.new(Kylix.Storage, [:passthrough])
    :ok = :meck.expect(Kylix.Storage, :query, fn _pattern -> {:error, :storage_unavailable} end)

    signature = Attester.signature("subject-dup", "predicate", "object", attester, private_key)

    assert {:error, :storage_unavailable} =
             Kylix.add_transaction("subject-dup", "predicate", "object", attester, signature)
  end

  test "rejects empty and oversized fields before accepting a transaction", %{
    private_key: private_key,
    attester: attester
  } do
    empty_sig = Attester.signature("", "predicate", "object", attester, private_key)

    assert {:error, :invalid_subject} =
             Kylix.add_transaction("", "predicate", "object", attester, empty_sig)

    large = String.duplicate("A", 1_000_001)
    large_sig = Attester.signature(large, "predicate", "object", attester, private_key)

    assert {:error, :data_too_large} =
             Kylix.add_transaction(large, "predicate", "object", attester, large_sig)
  end
end
