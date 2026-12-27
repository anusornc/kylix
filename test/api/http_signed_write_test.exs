defmodule Kylix.API.HttpSignedWriteTest do
  use ExUnit.Case, async: false
  import Plug.Test
  import Plug.Conn

  alias Kylix.API.Router
  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Test.App
  alias Kylix.Test.BootValidator

  @opts Router.init([])

  setup do
    App.restart()
    :ok
  end

  test "POST /validators and POST /transactions succeed with real RSA keys and Base64 signatures" do
    {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)
    endorsement = BootValidator.endorse!("http_e2e", pem)

    add_conn =
      conn(:post, "/validators", %{
        "validator_id" => "http_e2e",
        "pubkey" => pem,
        "known_by" => "integration_validator",
        "signature" => Base.encode64(endorsement)
      })
      |> put_req_header("content-type", "application/json")
      |> Router.call(@opts)

    assert add_conn.status == 201

    assert Jason.decode!(add_conn.resp_body) == %{
             "status" => "success",
             "validator_id" => "http_e2e"
           }

    subject = "entity:http-e2e"
    predicate = "prov:wasGeneratedBy"
    object = "activity:http-e2e"

    payload = SignatureVerifier.transaction_payload(subject, predicate, object, "http_e2e")
    signature = SignatureVerifier.sign(payload, private_key)

    tx_conn =
      conn(:post, "/transactions", %{
        "subject" => subject,
        "predicate" => predicate,
        "object" => object,
        "validator_id" => "http_e2e",
        "signature" => Base.encode64(signature)
      })
      |> put_req_header("content-type", "application/json")
      |> Router.call(@opts)

    assert tx_conn.status == 201
    body = Jason.decode!(tx_conn.resp_body)
    assert body["status"] == "success"
    assert is_binary(body["transaction_id"])
  end

  test "POST /validators without a valid endorsement is rejected" do
    {:ok, {public_key, _private_key}} = SignatureVerifier.generate_test_key_pair()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)

    conn =
      conn(:post, "/validators", %{
        "validator_id" => "http_forged",
        "pubkey" => pem,
        "known_by" => "integration_validator",
        "signature" => Base.encode64(<<1, 2, 3, 4>>)
      })
      |> put_req_header("content-type", "application/json")
      |> Router.call(@opts)

    assert conn.status == 400
    response = Jason.decode!(conn.resp_body)
    assert response["status"] == "error"
    assert response["message"] == "Failed to add validator: invalid_signature"
    refute "http_forged" in Kylix.get_validators()
  end
end
