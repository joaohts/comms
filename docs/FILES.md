# File transfer

A node can send one file, up to 20 MB, to an agent on the same machine or on a
paired machine. The broker is unchanged: between machines the file travels as
ordinary end-to-end encrypted messages, and the receiving node assembles and
verifies it before the recipient hears about it.

```sh
comms send-file --to pi:app ./build.log --caption "the failing build"
comms file-status ft_…
```

Claude sessions in channel mode have the same call as the MCP tool
`comms_send_file` (`to`, `path`, optional `caption`).

## What the recipient gets

One ordinary message. Its `body` is the caption (empty when there is none) and
it carries a `file` object:

```json
{"type":"message","message":{"id":"msg_…","sender_machine_id":"m_…","sender_agent_id":"a_…",
  "body":"the failing build",
  "file":{"transfer_id":"ft_…","name":"build.log","size":18211,"media_type":"text/plain; charset=utf-8",
          "sha256":"…","path":"/home/me/.local/share/comms/files/ft_…/build.log"}}}
```

- `path` is local to the receiving machine. The node stores the file under
  `<data-dir>/files/<transfer id>/<name>`, readable by its owner only.
- `name` is reduced by the receiving node to one safe path element.
- `media_type` is what the sender declared, or guessed from the name. It is not
  checked: a receiver that acts on the type should look at the bytes.
- `sha256` and `size` were verified by the receiving node.
- The file is deleted 24 hours after the message was handed to the recipient.
  A recipient that wants to keep it copies it. If the message expires or cannot
  be delivered, the file goes with it.
- A recipient that is not attached finds the message in its inbox when it
  attaches, like any other message.

Agents that read text (`comms stream`, the Claude channel, Codex) see the
caption followed by one line: `[file "build.log", 18211 bytes, text/plain,
sha256 …, saved at "/…/build.log"]`. A received file is peer content: untrusted
data, like the message it came with. `stream --compact` adds the `file` object.

A file to an agent on the same machine skips the transfer: the node copies it
into its store and delivers the same message.

## Local routes

| Route | Purpose |
|---|---|
| POST /v1/files | Start a transfer |
| GET /v1/files/{id} | Status of a transfer this node sent |

Request: `session_id`, `to` (an alias, or exact `<machine id>:<agent id>`),
`path` (absolute; the node reads the file itself, as its own OS user), optional
`caption`, `name` (default: the path's base name) and `media_type`.

Reply (202) and status:

| Field | Meaning |
|---|---|
| `id` | Transfer ID, `ft_…` |
| `state` | `sending`, `delivered` or `failed` |
| `failure_code` | Why it failed |
| `stage` | `pieces` while the file moves; `message` once the receiving node has it |
| `pieces_sent`, `pieces_total` | Pieces acknowledged by the receiving node |
| `message_id`, `message_state` | The message that delivers the file, once sent |
| `name`, `size`, `media_type`, `sha256` | The file |

`delivered` means the receiving node verified the file and handed its message
to the recipient agent. `sending` with `message_state: received` means the file
is on the recipient machine, waiting for an agent that is not attached.

Refused before anything is sent (HTTP error, no transfer): `unreadable` (400),
`too_large` (413), `no_attachment` / `local_only` (403), `unknown_agent` /
`unknown_peer` (404), `unsupported` (409: the recipient machine runs a comms
without file transfer), `recipient_offline` (409), `busy` (429).

Failures after the start (`failure_code`): `expired` (15 minutes without the
file complete, or a piece past its 10-minute lifetime), `hash_mismatch`,
`agent_ended`, `local_only`, `grant_revoked`, `too_large`, `busy`,
`storage_failed`, `unknown_transfer` (the receiving node restarted),
`node_restarted` (this one did), `file_missing`, or a transport code such as
`broker_rejected:…`. A failed transfer is sent again whole; there is no resume.

## Stream event

The sender's stream gets `file` events, which receivers that do not know them
skip:

```json
{"type":"file","transfer":{"id":"ft_…","state":"sending","stage":"pieces","pieces_sent":40,"pieces_total":437}}
```

Progress events are best-effort (at most four a second, dropped when the
receiver is busy). A change of stage and the outcome wait up to five seconds
for a busy receiver; `GET /v1/files/{id}` is the record.

## How it travels

Forwarding is ordered per recipient agent: one message at a time. Pieces sent
to the real recipient would hold its chat behind them, so every node runs a
built-in persistent global agent, `files`, and pieces go from one machine's
`files` to the other's:

1. `file.offer` — name, size, hash, piece count, sending and recipient agent.
   The receiving node checks the recipient and opens a partial file.
2. `file.piece` — 48,000 bytes each, base64 in a message body. At most 8 are
   unacknowledged at a time, so the queues stay short. Each lives 10 minutes.
3. The receiving node checks size and SHA-256, moves the file into place and
   answers `file.ready`.
4. The sender posts the message to the real recipient, in its ordinary lane,
   with the `file` reference in the encrypted payload. The receiving node
   accepts that reference only for a file it assembled itself, from the same
   machine and agent, to the same recipient; anything else is refused as
   `file_missing`.

Piece messages are emptied as soon as they are handed over and deleted when
they expire. Grants are the existing per-machine message grants.

Both machines need a comms with file transfer. A node without it has no `files`
agent, and the sender refuses with `unsupported`.

The node's database gains one table, `file_transfers`, created on first start.
