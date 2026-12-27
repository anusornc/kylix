defmodule Kylix.API.Router do
  use Plug.Router
  require Logger

  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Query.SparqlEngine

  @json_parser_opts Plug.Parsers.init(
                      parsers: [:json],
                      pass: ["application/json"],
                      json_decoder: Jason
                    )

  plug(Plug.Logger, log: :debug)
  plug(:match)
  plug(:parse_json)
  plug(:dispatch)

  # POST /transactions - Submit new transaction
  post "/transactions" do
    Logger.info("Submitting transaction: #{inspect(conn.body_params)}")

    with %{
           "subject" => subject,
           "predicate" => predicate,
           "object" => object,
           "validator_id" => validator_id,
           "signature" => signature
         } <- conn.body_params,
         {:ok, raw_signature} <- decode_http_signature(signature),
         {:ok, tx_id} <-
           Kylix.add_transaction(subject, predicate, object, validator_id, raw_signature) do
      send_json_resp(conn, 201, %{status: "success", transaction_id: tx_id})
    else
      {:error, :invalid_base64} ->
        send_json_resp(conn, 400, %{status: "error", message: "invalid_signature"})

      {:error, reason} ->
        send_json_resp(conn, 400, %{status: "error", message: "Transaction failed: #{reason}"})

      _ ->
        send_json_resp(conn, 400, %{
          status: "error",
          message:
            "Invalid parameters. Required: subject, predicate, object, validator_id, signature"
        })
    end
  end

  # GET /query - Lineage suite questions at execute/1
  get "/query" do
    query_string = conn.params["q"]

    if query_string do
      Logger.info("Executing query: #{query_string}")

      case SparqlEngine.execute(query_string) do
        {:ok, results} ->
          send_json_resp(conn, 200, %{status: "success", data: results})

        {:error, reason} ->
          send_json_resp(conn, 400, %{status: "error", message: "Query failed: #{reason}"})
      end
    else
      send_json_resp(conn, 400, %{status: "error", message: "Missing required parameter 'q'"})
    end
  end

  # GET /validators - List validators
  get "/validators" do
    validators = Kylix.get_validators()
    send_json_resp(conn, 200, %{status: "success", data: validators})
  end

  # POST /validators - Add a new validator
  post "/validators" do
    with %{
           "validator_id" => validator_id,
           "pubkey" => pubkey,
           "known_by" => known_by,
           "signature" => signature
         } <- conn.body_params,
         {:ok, raw_signature} <- decode_http_signature(signature),
         {:ok, new_validator} <-
           Kylix.add_validator(validator_id, pubkey, known_by, raw_signature) do
      send_json_resp(conn, 201, %{status: "success", validator_id: new_validator})
    else
      {:error, :invalid_base64} ->
        send_json_resp(conn, 400, %{status: "error", message: "invalid_signature"})

      {:error, reason} ->
        send_json_resp(conn, 400, %{
          status: "error",
          message: "Failed to add validator: #{reason}"
        })

      _ ->
        send_json_resp(conn, 400, %{
          status: "error",
          message: "Invalid parameters. Required: validator_id, pubkey, known_by, signature"
        })
    end
  end

  # Pattern match for all unmatched routes
  match _ do
    send_json_resp(conn, 404, %{status: "error", message: "Route not found"})
  end

  # Helper to send JSON responses
  defp send_json_resp(conn, status, data) do
    conn
    |> put_resp_content_type("application/json")
    |> send_resp(status, Jason.encode!(data))
  end

  defp decode_http_signature(signature) do
    SignatureVerifier.decode_signature_base64(signature)
  end

  defp parse_json(conn, _opts) do
    if missing_content_type_with_body?(conn) do
      conn
      |> send_json_resp(415, %{status: "error", message: "Unsupported media type"})
      |> halt()
    else
      Plug.Parsers.call(conn, @json_parser_opts)
    end
  rescue
    Plug.Parsers.ParseError ->
      conn
      |> send_json_resp(400, %{status: "error", message: "Malformed JSON"})
      |> halt()

    Plug.Parsers.RequestTooLargeError ->
      conn
      |> send_json_resp(413, %{status: "error", message: "Request body too large"})
      |> halt()

    Plug.Parsers.UnsupportedMediaTypeError ->
      conn
      |> send_json_resp(415, %{status: "error", message: "Unsupported media type"})
      |> halt()
  end

  # Plug.Parsers skips the body when Content-Type is absent instead of raising
  # UnsupportedMediaTypeError. JSON POST routes still need a media type.
  defp missing_content_type_with_body?(conn) do
    conn.method in ["POST", "PUT", "PATCH", "DELETE"] and
      get_req_header(conn, "content-type") == [] and
      request_has_body?(conn)
  end

  defp request_has_body?(conn) do
    case get_req_header(conn, "content-length") do
      [length] ->
        match?({n, ""} when n > 0, Integer.parse(length))

      [] ->
        get_req_header(conn, "transfer-encoding") != []
    end
  end
end
