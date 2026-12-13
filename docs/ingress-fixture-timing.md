# Synthetic ingress readiness and transport lifetime

Issue #5 records an independent Mac full-ingress `stalled_steer` failure. That
failure remains a failure; Linux full gates and later diagnostic passes do not
replace it. No production Rust defect or relay causality has been established.

A single instrumented baseline run observed five SQLite `running` rows while
only two native `turn/start` requests had arrived. The old DB-only readiness
predicate could therefore release the next input before all native topics were
ready. The mock also inherited a 20-second receive timeout from socket connect,
although the stalled scenario allowed 30 seconds. Neither timing is a production
policy.

The fixture now waits for the exact five durable starts, their session bindings,
and the same five acknowledged native thread IDs. The readiness phase remains
bounded at 8 seconds; a missing ACK fails before another input is admitted. The
30-second scenario budget is unchanged. Existing polling-during-steer, other-topic
progress, exactly five starts/one steer, distinct native bindings, uncertainty and
no-replay assertions remain mandatory.

The delayed-startup case holds the fifth ACK until the readiness observer sees
it pending. The never-ready case withholds it and checks the bounded failure and
absence of any sixth input/steer. A real SQLite probe covers those preconditions
with an injected clock, without arbitrary startup sleeps.

The owned fake proxy has a separate 5-second connect budget and an absolute
scenario-plus-teardown lifetime (35 seconds for a stalled case). Stdin EOF shuts
down the proxy socket and reaps the child promptly. The owned mock server closes
its active sockets explicitly and waits for request handlers to drain. Teardown
does not assume that peer EOF crosses an instrumented loopback boundary.

`ingress_io.py` runs the SQLite and proxy EOF/teardown probes before its normal
cases, including explicit case selections. They require no account, model,
Telegram token or shared Cargo rebuild. For example:

```sh
python3 -B tests/ingress_io.py QUALIFIED_BINARY stalled_steer stalled_steer_delayed_startup stalled_steer_never_ready
```

RPC metadata reports only synthetic method/request/thread identifiers and elapsed
fixture time. It does not record prompt bodies, credentials or provider state.
All shared-runtime, provider permissions, approval and production timeouts remain
unchanged. Mac and hosted CI outcomes must be recorded separately for each SHA.
