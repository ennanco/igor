# Hito 15: agent contract and smoke tests

Run the local fixtures without model credentials:

```bash
cargo test -p igor-daemon --test pi --test opencode -- --test-threads=1
cargo test -p igor-cli --test report_cli pi::pi_report_is_journaled_and_published -- --exact
```

The CLI fixture checks fake Pi publication, then verifies that an agent failure
preserves the deterministic report and the job and attempt states. The OpenCode
fixture kills a supervisor subprocess with SIGKILL during a mock API request,
reopens SQLite, advances the persisted resource lease to expiry, and restarts
the supervisor. Recovery retires the exact session without another prompt.
This simulates abrupt process death; it does not cut power to physical storage.
The second SIGKILL fixture interrupts output reading after its authorization is
committed. Restart verifies and journals the existing response, publishes the
same body, and retires the session without a second prompt. A failed journal
commit or a mismatched prompt leaves the session intact.

## Real backends (explicit opt-in)

These ignored tests send synthetic fixture data to the configured provider and
may consume quota. Run them individually with dedicated test settings.

### Pi (A15.01)

Set `IGOR_SMOKE_PI_PROGRAM` to an absolute Pi executable path and
`IGOR_SMOKE_PI_MODEL` to `provider/model`. For API-key authentication, set
`IGOR_SMOKE_PI_CREDENTIALS` to the comma-separated provider credential variable
names to forward, and populate those variables in the environment. Leave the
list unset if using an explicit test wrapper that provisions OAuth into the
isolated Pi runtime. The test requires a validated report and
an empty private runtime base after exit. Pi runs with `--no-session`.

```bash
cargo test -p igor-daemon --test pi real_pi_smoke -- --ignored --exact
```

### OpenCode API (A15.02)

Set `IGOR_SMOKE_OPENCODE_ENDPOINT` to the base URL of a dedicated V2 report
server, `IGOR_SMOKE_OPENCODE_DIRECTORY` to its absolute neutral report directory,
and `IGOR_SMOKE_OPENCODE_MODEL` to `provider/model`. The server must provide an
`igor-report` agent with deny-all tools and a working provider. For Basic auth,
set `IGOR_SMOKE_OPENCODE_PASSWORD` and optionally `IGOR_SMOKE_OPENCODE_USERNAME`
(default `opencode`).

```bash
cargo test -p igor-daemon --test opencode persistence::real_opencode_smoke -- --ignored --exact
```

Success requires a journaled report, confirmed cleanup, and HTTP 404 for the
exact session after completion. If cleanup fails, reconcile the test session
using the dedicated server's session inventory before reusing the server.

The published OpenCode 2.4.2 Linux binary passed this smoke with GPT-6.2 Sol and
ChatGPT OAuth. OpenCode 1.19.5 returned HTML at `/api/info` and failed preflight.
With 2.4.2, place `igor-report.md` in the isolated server's OpenCode config
`agents/` directory, set `mode: primary`, and use a V2 `permissions` rule with
`action: "*"`, `resource: "*"`, and `effect: deny`. Authenticate the provider in
that server's isolated credential store. The generated server password is
for local API access; it is separate from the provider's OAuth login.
