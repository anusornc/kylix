defmodule Kylix.API.HttpParserErrorsTest do
  use ExUnit.Case, async: false

  alias Kylix.API.Server
  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Test.App

  @port 4012

  setup do
    App.restart()
    stop_server()
    {:ok, _} = Application.ensure_all_started(:inets)
    {:ok, _} = Server.start_link(port: @port)
    _ = :sys.get_state(Server)

    on_exit(fn ->
      stop_server()
    end)

    :ok
  end

  describe "POST body over the JSON parser limit" do
    test "POST /transactions returns 413 JSON" do
      assert_too_large("/transactions")
    end

    test "POST /validators returns 413 JSON" do
      assert_too_large("/validators")
    end
  end

  describe "unsupported content types" do
    test "POST /transactions with text/plain returns 415 JSON" do
      assert_unsupported("/transactions", "text/plain", "hello")
    end

    test "POST /validators with text/plain returns 415 JSON" do
      assert_unsupported("/validators", "text/plain", "hello")
    end

    test "POST /transactions with urlencoded body returns 415 JSON" do
      assert_unsupported("/transactions", "application/x-www-form-urlencoded", "a=1")
    end

    test "POST /validators with urlencoded body returns 415 JSON" do
      assert_unsupported("/validators", "application/x-www-form-urlencoded", "a=1")
    end

    test "POST /transactions with a body and no content-type returns 415 JSON" do
      {status, body} = post_without_content_type("/transactions", ~s({"subject":"s"}))
      assert status == 415
      assert Jason.decode!(body) == %{"status" => "error", "message" => "Unsupported media type"}
    end

    test "POST /validators with a body and no content-type returns 415 JSON" do
      {status, body} = post_without_content_type("/validators", ~s({"validator_id":"v1"}))
      assert status == 415
      assert Jason.decode!(body) == %{"status" => "error", "message" => "Unsupported media type"}
    end
  end

  describe "unrelated exceptions" do
    test "a non-parser exception raised at the parser stage surfaces as 500" do
      :meck.new(Plug.Parsers, [:passthrough])

      on_exit(fn ->
        try do
          :meck.unload(Plug.Parsers)
        rescue
          _ -> :ok
        end
      end)

      :meck.expect(Plug.Parsers, :call, fn _conn, _opts ->
        raise "parser stage boom"
      end)

      payload =
        Jason.encode!(%{
          "subject" => "entity:parser-boom",
          "predicate" => "prov:wasGeneratedBy",
          "object" => "activity:parser-boom",
          "validator_id" => "integration_validator",
          "signature" => "sig"
        })

      {status, body} = post("/transactions", "application/json", payload)

      assert status == 500
      refute status in [400, 413, 415]
      refute body =~ "Malformed JSON"
      refute body =~ "Request body too large"
      refute body =~ "Unsupported media type"
    end

    test "an unrelated exception is not turned into 400/413/415" do
      :meck.new(Kylix, [:passthrough])

      on_exit(fn ->
        try do
          :meck.unload(Kylix)
        rescue
          _ -> :ok
        end
      end)

      :meck.expect(Kylix, :add_transaction, fn _, _, _, _, _ ->
        raise "unrelated boom"
      end)

      payload =
        Jason.encode!(%{
          "subject" => "entity:boom",
          "predicate" => "prov:wasGeneratedBy",
          "object" => "activity:boom",
          "validator_id" => "integration_validator",
          "signature" => "sig"
        })

      {status, body} = post("/transactions", "application/json", payload)

      assert status == 500
      refute status in [400, 413, 415]
      refute body =~ "Malformed JSON"
      refute body =~ "Request body too large"
      refute body =~ "Unsupported media type"
    end
  end

  describe "POST /transactions signed write" do
    test "a correctly signed transaction cannot be posted as JSON because the RSA signature is raw binary" do
      {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()

      {:ok, "http_signer"} =
        Kylix.add_validator("http_signer", public_key, "integration_validator")

      subject = "entity:httpsig"
      predicate = "prov:wasGeneratedBy"
      object = "activity:httpsig"
      hash = SignatureVerifier.hash_transaction(subject, predicate, object, "http_signer")
      signature = SignatureVerifier.sign(hash, private_key)

      assert :ok = SignatureVerifier.verify(hash, signature, public_key)
      refute String.valid?(signature)

      assert_raise Jason.EncodeError, fn ->
        Jason.encode!(%{"signature" => signature})
      end

      for encoded <- [Base.encode64(signature), Base.encode16(signature, case: :lower)] do
        payload =
          Jason.encode!(%{
            "subject" => subject,
            "predicate" => predicate,
            "object" => object,
            "validator_id" => "http_signer",
            "signature" => encoded
          })

        {status, body} = post("/transactions", "application/json", payload)
        assert status == 400
        decoded = Jason.decode!(body)
        assert decoded["status"] == "error"
        assert decoded["message"] == "Transaction failed: invalid_signature"
      end

      # Closest real signed write: the README IEx path, which keeps the raw signature in the BEAM.
      assert {:ok, tx_id} =
               Kylix.add_transaction(subject, predicate, object, "http_signer", signature)

      assert is_binary(tx_id)
    end
  end

  defp assert_too_large(path) do
    # Cowboy may read slightly more than Plug's :length, so send well over 1MB.
    body = ~s({"pad":") <> String.duplicate("a", 2_000_000) <> ~s("})
    assert byte_size(body) > 1_000_000

    {status, resp} = post(path, "application/json", body)
    assert status == 413
    assert Jason.decode!(resp) == %{"status" => "error", "message" => "Request body too large"}
  end

  defp assert_unsupported(path, content_type, body) do
    {status, resp} = post(path, content_type, body)
    assert status == 415
    assert Jason.decode!(resp) == %{"status" => "error", "message" => "Unsupported media type"}
  end

  defp post(path, content_type, body) do
    url = String.to_charlist("http://127.0.0.1:#{@port}#{path}")
    headers = [{~c"content-type", String.to_charlist(content_type)}]
    content_type = String.to_charlist(content_type)

    {:ok, {{_, status, _}, _resp_headers, resp_body}} =
      :httpc.request(:post, {url, headers, content_type, body}, [timeout: 30_000], [])

    {status, to_string(resp_body)}
  end

  defp post_without_content_type(path, body) do
    {:ok, sock} = :gen_tcp.connect(~c"127.0.0.1", @port, [:binary, active: false], 5_000)

    request =
      "POST #{path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: #{byte_size(body)}\r\nConnection: close\r\n\r\n#{body}"

    :ok = :gen_tcp.send(sock, request)
    {:ok, response} = recv_all(sock, "")
    :gen_tcp.close(sock)

    [headers, resp_body] = String.split(response, "\r\n\r\n", parts: 2)
    [status_line | _] = String.split(headers, "\r\n")
    [_, status, _] = String.split(status_line, " ", parts: 3)
    {String.to_integer(status), resp_body}
  end

  defp recv_all(sock, acc) do
    case :gen_tcp.recv(sock, 0, 5_000) do
      {:ok, data} -> recv_all(sock, acc <> data)
      {:error, :closed} -> {:ok, acc}
    end
  end

  defp stop_server do
    if pid = Process.whereis(Kylix.API.Server) do
      try do
        GenServer.stop(pid, :normal, 1000)
      catch
        :exit, _ -> :ok
      end
    end

    if pid = Process.whereis(Kylix.API.Supervisor) do
      try do
        Supervisor.stop(pid, :normal, 1000)
      catch
        :exit, _ -> :ok
      end
    end

    try do
      Server.stop()
    catch
      _, _ -> :ok
    end
  end
end
