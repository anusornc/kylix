defmodule Kylix.Eval.Fig1DiskPersistTest do
  use ExUnit.Case, async: false

  alias Kylix.Query.SparqlEngine

  alias Kylix.Eval.Fig1
  alias Kylix.Eval.Suite
  alias Kylix.Test.App
  alias Kylix.Test.Attester

  setup do
    tmp = Path.join(System.tmp_dir!(), "kylix-fig1-disk-#{System.unique_integer([:positive])}")
    original_adapter = Application.get_env(:kylix, :persist_adapter)
    original_db_path = Application.get_env(:kylix, :db_path)

    on_exit(fn ->
      Application.put_env(:kylix, :persist_adapter, original_adapter)
      Application.put_env(:kylix, :db_path, original_db_path)
      Application.stop(:kylix)
      Application.ensure_all_started(:kylix)
      File.rm_rf!(tmp)
    end)

    :ok = Application.stop(:kylix)
    Application.put_env(:kylix, :persist_adapter, :disk)
    Application.put_env(:kylix, :db_path, tmp)
    {:ok, _} = Application.ensure_all_started(:kylix)

    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("fig1_disk_attester", public_key)
    assert {:ok, 15} = Fig1.record(validator_id: attester, private_key: private_key)

    App.restart()
    :ok
  end

  for name <- Suite.names() do
    test "#{name} matches expected bindings after Fig1 disk restart" do
      query = Suite.query(unquote(name))
      expected = Suite.expected(unquote(name))

      assert {:ok, results} = SparqlEngine.execute(query)
      assert results == expected
    end
  end

  test "duplicate Fig1 statement after disk restart is rejected" do
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("fig1_dup_attester", public_key)

    subject = "entity:fig1"
    predicate = "prov:wasGeneratedBy"
    object = "activity:plot"

    signature =
      Attester.signature(subject, predicate, object, attester, private_key)

    assert {:error, :duplicate_transaction} =
             Kylix.add_transaction(subject, predicate, object, attester, signature)
  end

  test "new statement after disk restart does not clobber Fig1" do
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("fig1_new_attester", public_key)

    subject = "entity:fig2"
    predicate = "prov:wasAttributedTo"
    object = "agent:bob"

    signature =
      Attester.signature(subject, predicate, object, attester, private_key)

    assert {:ok, _id} = Kylix.add_transaction(subject, predicate, object, attester, signature)

    for name <- Suite.names() do
      query = Suite.query(name)
      expected = Suite.expected(name)
      assert {:ok, results} = SparqlEngine.execute(query)
      assert results == expected
    end

    query = """
    SELECT ?agent
    WHERE { "entity:fig2" prov:wasAttributedTo ?agent . }
    """

    assert {:ok, [%{"agent" => "agent:bob"}]} = SparqlEngine.execute(query)

    assert {:error, :duplicate_transaction} =
             Kylix.add_transaction(subject, predicate, object, attester, signature)
  end
end
