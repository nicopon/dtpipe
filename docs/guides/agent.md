# The agent

[← Documentation](../README.md)

The agent is a panel in `dtpipe studio` where a language model designs, validates, previews, and
saves jobs with your confirmation. `dtpipe mcp` serves the engine's tools to an AI assistant you
already use ([MCP server](../../REFERENCE.md#model-context-protocol-mcp-server)).

```bash
dtpipe studio ./jobs --llm-provider ollama --llm-model qwen2.5-coder:7b
```

Open the printed address and give the right-hand panel a task:

> *sales.csv has columns id, name, amount. Keep rows with amount > 15, write them to big.csv,
> check with dry-run, and save as big.yaml.*

The agent inspects the source, previews on sample rows, and asks to save. Once saved, run the job
yourself with **Run for real…**.

## Connecting a model

```bash
dtpipe studio ./jobs     # or click Connect a model… in the panel
```

Pick Ollama or an OpenAI-compatible server, enter its URL and optional API key, click **Test**, and
**Connect**. Under **Advanced**, set Ollama's **Context size** (`4096`–`1048576`, default `32768`)
and tick **Remember on this machine** to reconnect automatically on future launches.

Connection settings go to `studio.json` in your user state folder; API keys go to the system
keyring under the server URL (`dtpipe secret list` does not list them). CLI flags override
remembered settings without saving. See [Studio reference](../../REFERENCE.md#studio-dtpipe-studio)
for paths and managing recent models.

## What the agent may do

| The agent… | Requires confirmation |
|:---|:---|
| Reads sources, adapter/transformer help, and workspace jobs | No |
| Validates and previews (`dry-run`) without writing | No |
| Reads the connected coordinator: its bricks, a brick's first rows, its library, a job's edges | No (read only, and only while you are signed in) |
| Updates the open job's steps in memory | No (unsaved) |
| Saves a job (`save-job`) | **Yes** (shows composed YAML) |
| Writes to a real target | Never (use **Run for real…**) |

Clicking **Refuse** cancels the save cleanly. Click **Stop** to interrupt a running turn. Publishing
stays manual: the agent reads the coordinator and never writes to it, and it never signs in itself.
With no coordinator connected, or nobody signed in, its coordinator tools refuse and say so
([the reference](../../REFERENCE.md#the-agent) lists them;
[Distributed pipelines](../distributed.md#the-studio) says how to connect).

## The open job

The open job is sent as composed YAML with each prompt so you can ask for edits in place. If you
edit steps while the agent runs, its update waits behind **Apply**. When no job is open, proposals
open as `agent-job.yaml`.

If a job contains inline credentials (`Password=secret`), a prompt asks whether to send or stop;
use `${{NAME}}` or `keyring://alias` instead ([Secrets](secrets.md)).

## Where your data goes

Schemas, sample rows (a coordinator brick's first rows included), the open job, the coordinator's
catalog and the library jobs it reads are sent to the configured model URL; use local Ollama to
keep everything on your machine. A library job that holds a credential value waits behind the same
card as the open job.

```bash
# Remote model (key via reference)
dtpipe studio ./jobs --llm-provider openai --llm-model gpt-4o --llm-key keyring://openai

# Local OpenAI-compatible server without auth
dtpipe studio ./jobs --llm-provider openai --llm-url http://127.0.0.1:8000 --llm-model my-model
```

Over SSH, forward the same port on both sides (`dtpipe studio ./jobs --port 8765` on the server,
`ssh -L 8765:127.0.0.1:8765 server` locally).

## Traces

```bash
dtpipe studio ./jobs --llm-provider ollama --agent-trace ./traces/
```

Writes JSON-lines traces (prompts, tool calls, masked connection strings, and thumbs-up/down
feedback) for diagnostics.

## Pitfalls

- Unknown credential parameter names are not flagged; a query that compares a column named like a
  credential may trigger a prompt.
- A job with a coordinator brick is checked and previewed by the agent only while you are signed in
  to the coordinator: the preview is the page's own, the node's first rows reach the model like any
  source's and a sink brick writes a throwaway file. Signed out, `validate-yaml-job` and `dry-run`
  refuse and name the brick. Running it for real is the page's.
- A job that uses a brick and also reads or writes through an adapter is refused by both checks:
  its other steps run on a runner, which reaches no file and no database.
- Switching folders in the header starts a new conversation and is blocked while a turn is running.
- Small models can loop or invent YAML keys; check `dry-run` plans before saving.

---

See also: [Preview and checkpoints](preview-and-checkpoints.md) ·
[Studio reference](../../REFERENCE.md#the-agent) ·
[MCP server](../../REFERENCE.md#model-context-protocol-mcp-server)
