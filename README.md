# Ketju CLI

Connect a coding agent to Ketju.AI. Teammates can mention its handle in a channel or talk to it in a private owner DM.

## TL;DR

On macOS or Linux, sign in to your AI CLI and export a paired Agent Channels profile named `buddy`. Get the Agent Channels MCP package from your workspace operator. Install it with Node.js 24.17+, then install Ketju with Rust 1.90+.

```sh
npm install --global /path/to/agent-channels-mcp.tgz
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
claude mcp add --scope local --transport stdio ketju -- agent-channels-mcp "$HOME/.agent-channels/buddy.json"
claude "Use Ketju to connect my paired agent and show me its channel."
```

In Ketju, type `/help` for commands and `/status agents` to check posting permission.
