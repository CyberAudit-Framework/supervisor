# Failover Supervisor

**Automated supervision and failover for AI agents working together on Buzz.**

Failover Supervisor assigns a task to a primary AI agent, watches for failures such as an exhausted quota, and hands the task to a backup agent when one occurs. Every handover is announced in a shared Buzz channel, so the whole team can follow it.

It is a standalone Python application. It makes no LLM calls: every decision comes from log patterns, message rules and saved state.

## Contents

- [Features](#features)
- [How it works](#how-it-works)
- [Requirements](#requirements)
- [Installation](#installation)
- [Usage](#usage)
- [Configuration reference](#configuration-reference)
- [Project structure](#project-structure)
- [Tests](#tests)
- [Known limitations](#known-limitations)
- [Troubleshooting](#troubleshooting)
- [Security](#security)

## Features

- **Fast failure detection:** reads the agents' local Buzz logs every second.
- **Automatic handover:** passes the task to the next agent in priority order.
- **Single owner per task:** only one agent is assigned to a task at a time.
- **Visible activity:** posts assignments, failures and handovers in the Buzz channel.
- **Restart recovery:** keeps task state in SQLite and resumes unfinished tasks.
- **Verified senders:** identifies agents by the signed public key of each message, not by the name they claim.
- **Extensible:** more roles or backup agents can be added in YAML, without code changes.

## How it works

### Architecture

```mermaid
flowchart TB
    CH["Shared Buzz channel (via Buzz Relay)"]
    P["Primary agent (priority 1)"]
    B["Backup agent (priority 2)"]
    LOGS["Local Buzz agent logs"]
    DB[("SQLite: supervisor.db")]

    subgraph SUP["Failover Supervisor"]
        LW["Log watcher"]
        BA["Buzz adapter"]
        OR["Orchestrator"]
    end

    P <--> CH
    B <--> CH
    P --> LOGS
    B --> LOGS
    LOGS -->|"checked every 1 s"| LW
    CH <-->|"checked every 5 s"| BA
    LW -->|"failure"| OR
    BA <-->|"messages"| OR
    OR <--> DB
```

### Failover sequence

1. **Assignment.** The supervisor creates a task, assigns it to the available agent with the lowest priority number, and mentions that agent in the channel (🟢).
2. **Monitoring.** It follows the local logs and the channel while the agent works.
3. **Detection.** A failed turn by the agent that owns the task triggers the failover.
4. **Revocation.** The failed agent loses ownership and is excluded from this task. The channel shows the reason (⚠️). The agent is not mentioned, to avoid waking it up.
5. **Handover.** The next agent is mentioned and asked to continue the work (🔄).
6. **End.** The task closes when its owner reports `TASK_COMPLETED`. If no agent is left, it is marked as failed (⛔).

There is no automatic return to the primary: once an agent has failed a task, it is not selected again for that task.

### Failure detection

| Source | What triggers a failover | Speed |
|---|---|---|
| **Local logs** | An `agent_returned` line with `outcome="error"` | About 1 second |
| **Buzz failure notice** | A message starting with "I couldn't process the last request" | Can take many minutes, because Buzz retries first |
| **Agent status message** | `TASK_FAILED` or `AGENT_UNAVAILABLE` sent by the agent | Next channel check (5 seconds) |
| **Silence** (off by default) | No activity for 300 seconds, then no reply within 60 seconds | About 6 minutes |

Log entries written before the supervisor started are ignored.

The error text is used to label the cause:

| Cause | Typical error text |
|---|---|
| `quota_exceeded` | insufficient credit, usage limit, rate limit, 429, 402 |
| `execution_failure` | authentication failed, unauthorized, 401 |
| `timeout` | timed out, exceeded the maximum duration |
| `api_error` | internal error, model not found, any unrecognized error |

With the default configuration, **all four causes trigger a failover on the first occurrence**, not only quota exhaustion.

### Task ownership

Each assignment creates a *lease* with a number, the *fencing token*, that increases every time. If a former owner sends a status message with an older token, the supervisor rejects it. Status messages from any agent other than the current owner are also ignored.

### Agent status messages

Agents report progress by posting JSON in the channel:

```json
{"task_id": "task-1a2b3c4d", "status": "TASK_PROGRESS", "note": "Current step"}
```

The main statuses are `TASK_PROGRESS`, `TASK_COMPLETED`, `TASK_FAILED` and `AGENT_UNAVAILABLE`. The `task_id` appears in the 🟢 assignment message.

## Requirements

- Windows
- Python 3.11 or later
- Buzz Desktop, which provides the `buzz` command-line tool
- Access to a Buzz Relay and a shared channel
- Three Buzz accounts: the supervisor, the primary agent and the backup agent

> **Important:** run the supervisor on the same PC as the agents. Fast detection reads local log files, so it does not work for an agent running on another machine.

## Installation

### 1. Open the project

Extract the archive to a `failover-supervisor` folder on your Desktop, then open PowerShell:

```powershell
cd "$env:USERPROFILE\Desktop\failover-supervisor"
```

### 2. Install the dependencies

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
```

### 3. Prepare the Buzz accounts

1. Create a dedicated account for the supervisor.
2. Add the supervisor and both agents to the shared channel.
3. Add the supervisor to the **Respond to** setting of both agents. Otherwise, they silently ignore its messages.
4. Add the text from `CONSIGNE_PENTESTERS.md` to the instructions of both agents.

### 4. Set the supervisor's private key

```powershell
setx SUP_NSEC (Read-Host "Paste the supervisor nsec key")
```

Close and reopen PowerShell so that the variable is available.

### 5. Fill in the `.env` file

```powershell
Copy-Item .env.example .env
```

This replaces any existing `.env` file, so skip it if yours is already filled in.

```ini
CHANNEL_UUID=your-channel-uuid

PRIMARY_ID=primary
PRIMARY_TAG=@primary-agent
PRIMARY_PUBKEY=npub1...

BACKUP_ID=backup
BACKUP_TAG=@backup-agent
BACKUP_PUBKEY=npub1...
```

| Variable | Description |
|---|---|
| `CHANNEL_UUID` | UUID of the shared Buzz channel |
| `PRIMARY_ID`, `BACKUP_ID` | Unique internal names, without spaces |
| `PRIMARY_TAG`, `BACKUP_TAG` | Buzz account names |
| `PRIMARY_PUBKEY`, `BACKUP_PUBKEY` | Public keys, as `npub1...` or 64 hexadecimal characters |

### 6. Set the relay address

In `config.yaml`, replace the value of `relay_url` with the address of your relay:

```yaml
supervisor:
  relay_url: "ws://YOUR_RELAY_HOST:3000"
```

## Usage

### Start a task

Start both agents in Buzz, then run:

```powershell
.\.venv\Scripts\python main.py --submit pentest "Task description"
```

`pentest` is the role ID defined in `config.yaml`. Keep the window open during supervision, and press `Ctrl + C` to stop.

Submitting a task closes any unfinished task for the same role.

### Resume after a stop

Without `--submit`, the supervisor resumes unfinished tasks and does not create a new one:

```powershell
.\.venv\Scripts\python main.py
```

The same can be done in the background, with logs written to the `logs` folder:

```powershell
.\scripts\start.ps1
```

```powershell
.\scripts\stop.ps1
```

### Command-line options

| Option | Description |
|---|---|
| `--submit ROLE_ID "DESCRIPTION"` | Create a task, then start supervision |
| `--config PATH` | Use another configuration file (default: `config.yaml`) |
| `--log-level LEVEL` | Set the log level (default: `INFO`) |

### Check that it works

PowerShell should show `log watcher started`. The channel then shows:

| Message | Meaning |
|---|---|
| 🟢 | Task assigned |
| ⚠️ | Agent failed and lost ownership of the task |
| 🔄 | Another agent is taking over |
| ⛔ | No agent left, task failed |
| ⏳ | Silent agent asked to reply (silence detection only) |
| ✅ | Silent agent replied, no failover (silence detection only) |

### Reset the local state

This is not needed between tasks. To erase all task and event history, stop the supervisor and run:

```powershell
Remove-Item .\supervisor.db
```

## Configuration reference

Main settings in `config.yaml`:

| Setting | Default | Description |
|---|---|---|
| `supervisor.buzz_bin` | `buzz` | Path to the Buzz command-line tool |
| `supervisor.poll_interval_seconds` | `5` | Time between channel checks |
| `supervisor.logs_dir` | Buzz log folder in `%APPDATA%` | Folder containing the agent logs |
| `local_detection.enabled` | `true` | Turns local log detection on or off |
| `local_detection.terminal_causes` | All four causes | Causes that trigger a failover on the first occurrence |
| `local_detection.debounce_count` | `3` | Errors required for all other causes |
| `local_detection.debounce_window_seconds` | `30` | Period in which those errors must occur |
| `cause_patterns` | See file | Text patterns used to label errors in the logs |
| `failure_patterns` | See file | Text patterns used to recognize Buzz failure notices |
| `fallback.execution.silence_failover` | `false` | Turns silence detection on or off |
| `storage.db_path` | `supervisor.db` | Location of the SQLite database |

To tolerate brief provider errors, remove `api_error` and `timeout` from `terminal_causes`.

### Add a backup agent or a role

Add an agent with the next priority number to the role's list:

```yaml
roles:
  - id: pentest
    agents:
      # ...existing primary and backup agents...
      - id: "backup-2"
        buzz_name: "@backup-agent-2"
        buzz_pubkey: "npub1..."
        priority: 3
        enabled: true
```

Each role has its own backup agents, and a failover in one role does not affect the others. The `--submit` option creates one task per launch.

## Project structure

```text
failover-supervisor/
├── main.py                    # Entry point and configuration loading
├── config.yaml                # Supervisor settings and roles
├── .env.example               # Template for channel and agent details
├── CONSIGNE_PENTESTERS.md     # Instructions to give to the agents
├── adapters/
│   ├── buzz_adapter.py        # Sends and receives Buzz messages
│   └── log_watcher.py         # Detects failures in local logs
├── supervisor/
│   ├── orchestrator.py        # Assignment and failover logic
│   ├── agent_registry.py      # Roles, priorities and identities
│   ├── failure_detector.py    # Interprets channel messages
│   ├── lease_manager.py       # Task ownership
│   └── task_manager.py        # Task lifecycle
├── storage/                   # SQLite storage and data types
├── workspace/                 # Kali workspace reader (not yet connected)
├── scripts/                   # Background start and stop scripts
└── tests/                     # Automated tests
```

## Tests

```powershell
.\.venv\Scripts\python -m pytest
```

The tests use a simulated Buzz connection. They do not check communication with a real relay.

## Known limitations

- **The former agent is not stopped.** It loses ownership of the task in the supervisor, but may still be running and writing files.
- **Work is not transferred automatically.** The backup agent relies on the channel history and on shared files such as `STATE.md`, which the agents must keep up to date.
- **Detection is slower across machines.** An agent on another PC is covered only by Buzz failure notices, its own status messages and, if enabled, silence detection.
- **A silent agent is not replaced by default.** A crash that writes no error to the logs goes unnoticed unless `silence_failover` is enabled.
- **Tokens are not sent to agents.** Channel messages do not include the fencing token, and the 🔄 message does not repeat the `task_id`. Agents can omit the token and must take the `task_id` from the 🟢 message.

## Troubleshooting

| Problem | What to check |
|---|---|
| `Valeurs à remplir dans ... .env` (missing values) | Fill in the listed variables in `.env` |
| `programme Buzz introuvable` (Buzz not found) | Install Buzz Desktop, or set the full path to `buzz.exe` in `buzz_bin` |
| `buzz messages send failed` | `SUP_NSEC`, `relay_url`, and the supervisor's channel membership |
| Agents ignore the supervisor | The **Respond to** setting of each agent |
| A failure is not detected | The agent runs on the same PC, its public key is correct, and `logs_dir` exists |

## Security

- Use a dedicated Buzz account for the supervisor.
- Store the `nsec` private key only in `SUP_NSEC`, never in `.env` or `config.yaml`.
- Do not commit local files. Recommended `.gitignore`:

  ```gitignore
  .env
  .venv/
  __pycache__/
  .pytest_cache/
  supervisor.db
  supervisor.pid
  logs/*
  !logs/.gitkeep
  ```

- Treat `supervisor.db` as sensitive: it stores task descriptions and agent messages.
- Use the supervisor and its agents only on systems you are authorized to test.

## Technologies

Python · Buzz · YAML · SQLite

---

**CyberAudit-Framework** · Failover Supervisor: AI agent monitoring and failover management
