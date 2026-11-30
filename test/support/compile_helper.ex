defmodule VerifiedPubSub.CompileHelper do
  @moduledoc "Helpers for tests that check whether source compiles."

  import ExUnit.CaptureIO, only: [with_io: 2]

  @source_file "test/compiled_source.ex"

  @doc "The file name that `compile!/1` and `compile_warnings/1` give the source."
  def source_file, do: @source_file

  @doc """
  Compiles `source`, and returns the first module that it defines. Raises on failure, and
  on any warning, so that a test of correct code also shows that nothing warns.
  """
  def compile!(source) do
    case compile_with_warnings(source) do
      {module, []} -> module
      {_module, warnings} -> raise "expected no warnings, got: #{inspect(warnings)}"
    end
  end

  @doc """
  Compiles `source`, and returns its warnings as `%{message: _, line: _}` maps.

  Most checks need the manifest, so they run in `@after_verify` and warn at the call site.
  Each warning must be in `source_file/0`.
  """
  def compile_warnings(source) do
    {_module, warnings} = compile_with_warnings(source)
    warnings
  end

  @doc "Like `compile_warnings/1`, for source that gives exactly one warning. Returns it."
  def compile_warning(source) do
    case compile_warnings(source) do
      [warning] -> warning
      warnings -> raise "expected exactly one warning, got: #{inspect(warnings)}"
    end
  end

  # The compiler prints a warning from @after_verify as well as returning it, so this
  # function captures standard error.
  defp compile_with_warnings(source) do
    {{[{module, _bin} | _], diagnostics}, _stderr} =
      with_io(:stderr, fn ->
        Code.with_diagnostics(fn -> Code.compile_string(source, @source_file) end)
      end)

    warnings =
      for %{severity: :warning} = diagnostic <- diagnostics do
        if Path.relative_to_cwd(diagnostic.file) != @source_file do
          raise "expected a warning in #{@source_file}, got: #{inspect(diagnostic)}"
        end

        %{message: diagnostic.message, line: line(diagnostic.position)}
      end

    {module, warnings}
  end

  defp line({line, _column}), do: line
  defp line(line), do: line

  @doc """
  Compiles `source`, and returns the exception that it raised, or `nil` when it compiled.
  """
  def compile_error(source) do
    Code.compile_string(source)
    nil
  rescue
    exception -> exception
  end

  @doc """
  Like `compile_error/1`, for a manifest that the DSL rejects.

  Spark reports a DSL error twice: as an exception, and as a diagnostic at the declaration
  that caused it. This function drops the diagnostic, so that it stays out of the test
  output.
  """
  def dsl_error(source) do
    {error, _diagnostics} = Code.with_diagnostics(fn -> compile_error(source) end)
    error
  end

  @doc """
  A unique owner id.

  The suite shares one `VerifiedPubSub.TestManifests.Basic` manifest. A concurrent test that
  broadcasts on a wire topic delivers to each test that subscribes to it. So a test that
  subscribes must use a unique param value.
  """
  def unique_owner_id, do: "owner#{System.unique_integer([:positive])}"

  @doc "A unique module name, so that generated test modules never collide."
  def unique_module(prefix) do
    "#{prefix}#{System.unique_integer([:positive])}"
  end
end
