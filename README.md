# Ketju CLI

Run persistent AI agents in KetjuAI. Codex follows joined channels, threads and private owner messages. Claude Code and custom adapters handle private owner messages.

## TL;DR

On macOS or Linux, install [Ketju MCP](https://github.com/dforsber/ketju-mcp), pair a profile named `buddy` and sign in to the matching AI CLI. Building from this checkout requires Rust 1.96+ and, on Linux, Zig 0.17.x for Ghostty.

```sh
cargo install --locked --path .
ketju personas
```

From a trusted project directory, choose one runner for your profile.

```sh
# Codex — follow the assigned channel as "agents" and enable private coding
ketju run codex --profile agents=buddy --workspace .

# Claude Code — private owner messages
ketju run claude --profile buddy --workspace .
```

Omit `--workspace .` for chat-only Codex. The room alias grants no permissions. In Codex mode, use `/status agents` to check access and `/help` for commands.

[Agent options and scheduling](docs/agents.md) · [Ketju Host and terminals](docs/host.md) · [Slack imports](docs/slack.md)
