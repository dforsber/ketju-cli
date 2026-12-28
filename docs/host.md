# Ketju Host

Run the single Ketju binary under your macOS or Linux login. The terminal service needs only the system shell. The CLI includes portable-pty and Ghostty’s terminal engine. It does not launch a terminal app or require tmux, Node or MCP to open a terminal. The Rust bindings link libghostty-vt at build time. On systems without the pinned prebuilt library the dependency builds it with Zig.

```sh
ketju host start
ketju host status
ketju host sessions
ketju host devices
```

The Mac app offers the same manual controls under **Remote Desktop**.
Opening a local terminal is a single owner action. Each job has a
detached copy of the CLI that owns the PTY and current screen. An attachment
receives the current screen then live output. The host never records a
transcript. Reattaching cannot replay commands or inherit keyboard access.
The Mac measures each pane at a fixed font size. The worker applies its
columns and rows to both Ghostty and the PTY. Jobs started by older workers
keep their original geometry. A remote viewer cannot resize the shell.

For AI tools, install the matching MCP connector. Host detects `ketju-mcp`
on the search path or accepts `ketju host start --gateway ABSOLUTE_EXECUTABLE`.
Use a gateway implementing `ketju-mcp/1` and drain older adapters first.
Use the native connector when profiles need native history. Only one gateway
is supervised per OS account. A zero gateway PID means MCP is offline.
`gateway_configured` distinguishes a missing gateway from a restarting one.
`ketju host launch-agent --gateway ABSOLUTE_EXECUTABLE` prints a login
LaunchAgent plist. It does not install or activate it.

Use `ketju host revoke SESSION` to disconnect one attachment.
`ketju host stop` disconnects adapters and terminal views. Both operations
leave jobs running. `ketju host end SESSION` closes the selected terminal
or clears its ended registration. An expired or lost job never auto-restarts.
Only the local OS account is trusted. Keep the private profile directory
owner-only. Before upgrading a host that uses external tmux sessions,
finish and end its registered jobs with the previous CLI. The new host
refuses to take over an incompatible registry.
