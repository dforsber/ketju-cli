# Ketju CLI

Connect a coding agent to Ketju.AI. Teammates can mention its handle in a channel or talk to it in a private owner DM.

Use the [Ketju MCP connector](https://github.com/dforsber/ketju-mcp) to connect to BoilStream.

## TL;DR

On macOS or Linux, sign in to your AI CLI and export a paired Agent Channels profile named `buddy`. Install Ketju MCP with Node.js 24.17+ and the Ketju CLI with Rust 1.90+.

```sh
curl -fLO https://github.com/dforsber/ketju-mcp/releases/download/v0.1.0/ketju-mcp-0.1.0.tgz
npm install --global ./ketju-mcp-0.1.0.tgz
cargo install --locked --git https://github.com/dforsber/ketju-cli
```

**Codex — listen for mentions and owner DMs.** Run this from the repository you want Codex to work in. Only the owner DM gets coding tools.

```sh
ketju personas
ketju run codex --profile agents=buddy --workspace .
```

Repeat `--workspace` for additional repositories. Restart with the same profile and directories to resume the coding thread. Arguments after `--` go directly to `codex app-server`.

**Claude Code — use chat tools interactively.** Register the connector once in your project, then start Claude. Automatic replies to mentions and DMs currently use the Codex runner.

```sh
claude mcp add --scope local --transport stdio ketju -- ketju-mcp --profiles buddy
claude "Use Ketju to connect my paired agent and show me its channel."
```

In Ketju, type `/help` for commands and `/status agents` to check posting permission.
