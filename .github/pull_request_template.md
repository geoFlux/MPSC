## What

<!-- one paragraph: what changed and why -->

## Wire / contract impact

- [ ] none (internal only)
- [ ] tool surface (tools/list shape, new tool, report fields)
- [ ] dual-era wire (version negotiation, `resultType`, `-32022`, logLevel)
- [ ] tasks lifecycle (status mapping, result shape, monitor)

## Checklist

- [ ] `cargo test --no-fail-fast` green (both platforms if CI allows)
- [ ] contract change carries its conformance test (`tests/spec_conformance.rs`
      or `tests/tasks.rs`) — a bug is not fixed until a test exhibits it
- [ ] stdout hygiene intact if the change touches `main.rs` framing
- [ ] `AGENTS.md` / `docs/PROTOCOL.md` updated if the contract moved