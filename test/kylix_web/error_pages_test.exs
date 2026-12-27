defmodule KylixWeb.ErrorPagesTest do
  use ExUnit.Case, async: true

  test "HTML errors render the status message" do
    assert KylixWeb.ErrorHTML.render("404.html", %{}) == "Not Found"
  end

  test "JSON errors keep the status/message shape" do
    assert KylixWeb.ErrorJSON.render("404.json", %{}) == %{
             status: "error",
             message: "Route not found"
           }
  end
end
