# Benchmarks

Both benchmarks compare VerifiedPubSub with the same work in plain `Phoenix.PubSub`.

    mix run bench/runtime.exs
    elixir bench/compile.exs <out_dir>

`runtime.exs` measures broadcasts, a subscriber round trip, fan-out and message size.

`compile.exs` generates synthetic projects at several manifest sizes. It times a clean
compile of each project, and an incremental compile after an edit to the manifest. It
takes 10-15 minutes. Spark stores the source path of each entity in the manifest, so the
length of `out_dir` changes the results. Pick an `out_dir` about as long as the path of a
real project, or the manifest numbers are too high.

## Results

Apple M2 Max, Elixir 1.20.4 / OTP 29, 2026-11-07.

### Runtime

Spark 2.7.2, 2.7.6, and 2.7.9 gave the same numbers, within noise, because Spark is not
on the broadcast path. Fan-out changes by about ±10% between runs.

| Scenario                                      | Plain   | Verified |
| --------------------------------------------- | ------- | -------- |
| broadcast, no subscribers, 2 fields           | 0.55 µs | 1.06 µs  |
| broadcast, no subscribers, 20 fields          | 0.55 µs | 2.45 µs  |
| round trip: broadcast, receive, handle_info/2 | 0.63 µs | 1.23 µs  |
| broadcast to 100 subscribers                  | 94 µs   | 108 µs   |
| `{:list, :string}` field, 1,000 elements      | 0.56 µs | 7.1 µs   |
| `{:list, :string}` field, 100,000 elements    | 0.53 µs | 606 µs   |

A message is 39 heap words and 182 bytes in external term format. A plain
`{event, payload}` tuple is 17 heap words and 46 bytes.

### Compile

Each topic has 5 events of 5 fields. The number of callers and subscribers grows with the
number of topics. The `out_dir` path was about 150 characters, so the manifest compiles
more slowly than in a typical project.

With the checks in `@after_verify` (Apple M5 Pro, Elixir 1.20.5 / OTP 29, Spark 2.7.9,
2026-11-30):

| Topics | Plain  | Verified | Manifest alone | Manifest .beam | Files recompiled by a manifest edit |
| ------ | ------ | -------- | -------------- | -------------- | ----------------------------------- |
| 20     | 0.11 s | 0.30 s   | 0.22 s         | 300 KB         | 1 (0.26 s)                          |
| 100    | 0.31 s | 3.2 s    | 2.9 s          | 1.4 MB         | 1 (3.0 s)                           |
| 250    | 0.68 s | 17.1 s   | 15.9 s         | 3.6 MB         | 1 (15.9 s)                          |

Callers and subscribers depend on the manifest only at runtime. So an edit to the
manifest compiles only the manifest, and Elixir runs the checks of each caller again. In
a real project, a module that depends at compile time on a caller or a subscriber still
compiles again, because Elixir follows the runtime dependencies of a compile-time
dependency. The generated callers here have no such dependents. The time of an
incremental compile is almost all the compile of the manifest itself.

The tables below are from the M2 Max, before the checks moved to `@after_verify`. Then
every caller and subscriber depended on the manifest at compile time, so any edit to the
manifest, even to a description, compiled all of them again.

Spark 2.7.9:

| Topics | Plain  | Verified | Manifest alone | Manifest .beam | Files recompiled by a manifest edit |
| ------ | ------ | -------- | -------------- | -------------- | ----------------------------------- |
| 20     | 0.11 s | 0.38 s   | 0.26 s         | 299 KB         | 71 (0.36 s)                         |
| 100    | 0.29 s | 4.4 s    | 3.8 s          | 1.4 MB         | 301 (4.4 s)                         |
| 250    | 0.64 s | 23.1 s   | 22.3 s         | 3.6 MB         | 751 (23.5 s)                        |

Spark 2.7.9 compiles in about the same time as 2.7.6. Its manifest .beam is about 10%
larger.

Spark 2.7.6:

| Topics | Plain  | Verified | Manifest alone | Manifest .beam | Files recompiled by a manifest edit |
| ------ | ------ | -------- | -------------- | -------------- | ----------------------------------- |
| 20     | 0.11 s | 0.37 s   | 0.26 s         | 273 KB         | 71 (0.37 s)                         |
| 100    | 0.28 s | 4.5 s    | 4.1 s          | 1.3 MB         | 301 (4.4 s)                         |
| 250    | 0.63 s | 24.2 s   | 23.3 s         | 3.3 MB         | 751 (24.2 s)                        |

Spark 2.7.2:

| Topics | Plain  | Verified | Manifest alone | Manifest .beam | Files recompiled by a manifest edit |
| ------ | ------ | -------- | -------------- | -------------- | ----------------------------------- |
| 20     | 0.11 s | 1.6 s    | 1.5 s          | 1.5 MB         | 71 (1.0 s)                          |
| 100    | 0.32 s | 8.7 s    | 8.9 s          | 7.4 MB         | 301 (8.7 s)                         |
| 250    | 0.63 s | 28.9 s   | 27.9 s         | 18 MB          | 751 (28.9 s)                        |

The manifest causes almost all of the cost.

Spark 2.7.2 compiled the whole DSL as a literal three times: once in `entities/1`, and
twice in `__verify_spark_dsl__/1`. Spark 2.7.4 removed that, and the manifest .beam became
about six times smaller. The remaining cost is the module body of the manifest. Elixir
compiles the body into a temporary module before it runs it. The variable analysis of the
Erlang compiler (`core_lib:vu_expr`) is quadratic in the size of that module. With 100
topics, that compile takes 1.2 s, and the manifest module itself takes 70 ms. With 200
topics, the times are 4.9 s and 140 ms.
