# Local herdr-core backend

Approved scope: independent `herdr-core` Multiplexer, local terminals only,
message sending and provider transcript replies. Existing backends stay intact.
The user also approved registering new files in the existing architecture module.

Use JSON-RPC generation 1 via `herdr-core connect`. Each operation handshakes on
its own connection and verifies the core identity before dispatch. Targets combine
core.id and terminal address. Reject remote addresses, names and wrong-core IDs.
Discovery includes local live shells for reconciliation but only known agents are
eligible/selectable. Input requires a currently recognized agent; no shell fallback.
A guard-to-dispatch race remains; core has no conditional agent-session input.

Use terminal.send once for text+Enter; do not retry uncertain sends. Allow enough
transport time for the native draft delay. Special keys use terminal.keys. Literal
paste without Enter is unsupported in this first version and fails explicitly.

HC_TERMINAL_ID hooks resolve the same target through a local handshake and live
foreground validation. Existing hook adapters, session maps, transcript reader and
Telegram delivery queue own reply synchronization. Recover a missing mapping on
later hooks, so installing hooks does not require a new Telegram topic. Polling
handles native status; no event subscription, remote transcripts, pane splitting,
workspace selection or native topic marking in v1. New agent creation uses
terminal.run, detached from the bot parent and without keep-to-shell recovery.

Tests focus on local isolation, identity across core changes, no shell input,
uncertain sends without retries, hook/transcript binding and complete Multiplexer
contract. Live validation must use only a disposable terminal, never existing ones.

Implementation refinements: native input uses a 90s RPC budget inside a 100s
neutral action budget; other backends retain 10s. Submit-only capability gates
paste and hook-menu response actions before dispatch. Visible incomplete screens
are unavailable for prompt decisions; partial history carries truncated=true.
Core-scoped mappings are retained rather than pruned by a different core listing.
