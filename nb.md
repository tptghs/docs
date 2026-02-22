# Nanobot Codebase Documentation

> **Version**: 0.1.4 (v0.1.4.post1)  
> **License**: MIT  
> **Python**: ≥ 3.11  
> **Core Lines of Code**: ~3,800  

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Architecture Overview](#2-architecture-overview)
3. [Directory Structure](#3-directory-structure)
4. [Entry Points & CLI](#4-entry-points--cli)
5. [Core Agent Engine](#5-core-agent-engine)
   - 5.1 [Agent Loop](#51-agent-loop)
   - 5.2 [Context Builder](#52-context-builder)
   - 5.3 [Memory System](#53-memory-system)
   - 5.4 [Skills Loader](#54-skills-loader)
   - 5.5 [Subagent Manager](#55-subagent-manager)
6. [Tool System](#6-tool-system)
   - 6.1 [Tool Base Class](#61-tool-base-class)
   - 6.2 [Tool Registry](#62-tool-registry)
   - 6.3 [Built-in Tools](#63-built-in-tools)
   - 6.4 [MCP Integration](#64-mcp-integration)
7. [Message Bus](#7-message-bus)
8. [Channel System](#8-channel-system)
   - 8.1 [Base Channel](#81-base-channel)
   - 8.2 [Channel Manager](#82-channel-manager)
   - 8.3 [Supported Channels](#83-supported-channels)
9. [LLM Providers](#9-llm-providers)
   - 9.1 [Provider Base](#91-provider-base)
   - 9.2 [Provider Registry](#92-provider-registry)
   - 9.3 [LiteLLM Provider](#93-litellm-provider)
   - 9.4 [Custom & OAuth Providers](#94-custom--oauth-providers)
10. [Configuration System](#10-configuration-system)
11. [Session Management](#11-session-management)
12. [Cron Service](#12-cron-service)
13. [Heartbeat Service](#13-heartbeat-service)
14. [Workspace & Bootstrap Files](#14-workspace--bootstrap-files)
15. [WhatsApp Bridge (Node.js)](#15-whatsapp-bridge-nodejs)
16. [Deployment (Docker)](#16-deployment-docker)
17. [Testing](#17-testing)
18. [Data Flow Walkthrough](#18-data-flow-walkthrough)
19. [Extension Guide](#19-extension-guide)

---

## 1. Project Overview

**Nanobot** is an ultra-lightweight personal AI assistant framework inspired by OpenClaw. While its inspiration — ClawBot — has 430,000+ lines of code, nanobot delivers the same core agent functionality in only **~3,800 lines** of Python, making it 99% smaller.

### Key Design Principles

| Principle | Description |
|-----------|-------------|
| **Ultra-Lightweight** | Minimal code footprint for fast startup and low resource usage |
| **Research-Ready** | Clean, readable code that's easy to understand and modify |
| **Multi-Channel** | Connects to 9+ chat platforms (Telegram, Discord, WhatsApp, Slack, etc.) |
| **Multi-Provider** | Supports 15+ LLM providers (OpenRouter, Anthropic, OpenAI, DeepSeek, etc.) |
| **Tool-Based Agent** | Agentic architecture with tool calling, memory, and background tasks |
| **MCP Compatible** | Supports Model Context Protocol for external tool servers |
| **Extensible via Skills** | Markdown-based skill system for teaching the agent new capabilities |

### Core Dependencies

| Package | Purpose |
|---------|---------|
| `typer` | CLI framework |
| `litellm` | Multi-provider LLM abstraction |
| `pydantic` / `pydantic-settings` | Configuration schema and validation |
| `httpx` | Async HTTP client |
| `loguru` | Logging |
| `rich` | Terminal formatting |
| `croniter` | Cron expression parsing |
| `mcp` | Model Context Protocol client |
| `json-repair` | Repair malformed JSON from LLMs |
| Platform SDKs | `python-telegram-bot`, `slack-sdk`, `lark-oapi`, `dingtalk-stream`, `qq-botpy`, etc. |

---

## 2. Architecture Overview

Nanobot follows a **hub-and-spoke architecture** with the **Message Bus** as the central communication hub:

```
┌──────────────────────────────────────────────────────────────────────┐
│                            CHANNELS                                  │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐  │
│  │ Telegram │ │ Discord  │ │ WhatsApp │ │  Slack   │ │  Email   │  │
│  └────┬─────┘ └────┬─────┘ └────┬─────┘ └────┬─────┘ └────┬─────┘  │
│       │             │            │             │             │        │
│       └──────────┬──┴────────────┴─────────────┴─────────────┘        │
│                  ▼                                                    │
│         ┌──────────────────┐                                         │
│         │   MESSAGE BUS    │  (Async Queue: InboundMessage ↔         │
│         │ (bus/queue.py)   │   OutboundMessage)                      │
│         └────────┬─────────┘                                         │
│                  ▼                                                    │
│         ┌──────────────────┐                                         │
│         │   AGENT LOOP     │  Core processing engine                 │
│         │ (agent/loop.py)  │                                         │
│         └───┬──────┬───────┘                                         │
│             │      │                                                  │
│     ┌───────┘      └────────────┐                                    │
│     ▼                           ▼                                    │
│ ┌──────────────┐    ┌────────────────────┐                           │
│ │CONTEXT BUILDER│    │   TOOL REGISTRY    │                          │
│ │              │    │ ┌────────────────┐ │                           │
│ │- System Prompt│    │ │ exec (shell)   │ │                          │
│ │- Memory      │    │ │ read/write/edit │ │                          │
│ │- Skills      │    │ │ web_search     │ │                          │
│ │- History     │    │ │ web_fetch      │ │                          │
│ └──────────────┘    │ │ message        │ │                          │
│                     │ │ spawn          │ │                          │
│                     │ │ cron           │ │                          │
│                     │ │ mcp_*          │ │                          │
│                     │ └────────────────┘ │                          │
│                     └────────────────────┘                           │
│                              │                                       │
│                     ┌────────┴─────────┐                             │
│                     ▼                  ▼                              │
│              ┌──────────┐      ┌──────────────┐                      │
│              │   LLM    │      │  SESSION MGR  │                     │
│              │ PROVIDER  │      │  + MEMORY     │                     │
│              └──────────┘      └──────────────┘                      │
│                                                                      │
│         ┌──────────────┐    ┌──────────────┐                         │
│         │ CRON SERVICE │    │  HEARTBEAT   │                         │
│         │ (Scheduled)  │    │  (Periodic)  │                         │
│         └──────────────┘    └──────────────┘                         │
└──────────────────────────────────────────────────────────────────────┘
```

### High-Level Data Flow

1. **User** sends a message via a **Channel** (Telegram, Discord, CLI, etc.)
2. The channel forwards the message as an `InboundMessage` into the **Message Bus**
3. The **Agent Loop** consumes the message, builds context (system prompt + history + memory + skills), and calls the **LLM Provider**
4. The LLM responds with text and/or **tool calls**
5. The Agent Loop executes tool calls via the **Tool Registry** and iterates (up to `max_iterations`)
6. The final response is published as an `OutboundMessage` via the Message Bus
7. The **Channel Manager** routes the outbound message to the correct channel
8. Memory consolidation runs in the background to keep context manageable

---

## 3. Directory Structure

```
nanobot-main/
├── nanobot/                    # Main Python package (~3,800 LOC)
│   ├── __init__.py             # Package init, version string
│   ├── __main__.py             # Entry point: python -m nanobot
│   ├── agent/                  # Core agent components
│   │   ├── context.py          # ContextBuilder: assembles prompts
│   │   ├── loop.py             # AgentLoop: core processing engine
│   │   ├── memory.py           # MemoryStore: MEMORY.md + HISTORY.md
│   │   ├── skills.py           # SkillsLoader: loads skill definitions
│   │   ├── subagent.py         # SubagentManager: background tasks
│   │   └── tools/              # Tool implementations
│   │       ├── base.py         # Tool ABC
│   │       ├── registry.py     # ToolRegistry
│   │       ├── shell.py        # ExecTool (shell commands)
│   │       ├── filesystem.py   # ReadFile, WriteFile, EditFile, ListDir
│   │       ├── web.py          # WebSearchTool, WebFetchTool
│   │       ├── message.py      # MessageTool (send to channels)
│   │       ├── spawn.py        # SpawnTool (create subagents)
│   │       ├── cron.py         # CronTool (schedule tasks)
│   │       └── mcp.py          # MCPToolWrapper, connect_mcp_servers
│   ├── bus/                    # Message bus (pub/sub)
│   │   ├── events.py           # InboundMessage, OutboundMessage dataclasses
│   │   └── queue.py            # MessageBus: async queue
│   ├── channels/               # Chat platform integrations
│   │   ├── base.py             # BaseChannel ABC
│   │   ├── manager.py          # ChannelManager: routes messages
│   │   ├── telegram.py         # Telegram channel
│   │   ├── discord.py          # Discord channel
│   │   ├── whatsapp.py         # WhatsApp channel (via bridge)
│   │   ├── slack.py            # Slack channel
│   │   ├── feishu.py           # Feishu/Lark channel
│   │   ├── dingtalk.py         # DingTalk channel
│   │   ├── email.py            # Email channel (IMAP/SMTP)
│   │   ├── mochat.py           # Mochat/Claw IM channel
│   │   └── qq.py               # QQ channel
│   ├── cli/                    # CLI commands
│   │   └── commands.py         # Typer app: onboard, gateway, agent, cron, etc.
│   ├── config/                 # Configuration
│   │   ├── schema.py           # Pydantic models for all config
│   │   └── loader.py           # load_config(), save_config()
│   ├── cron/                   # Scheduled task execution
│   │   ├── service.py          # CronService: manages scheduled jobs
│   │   └── types.py            # CronJob, CronSchedule dataclasses
│   ├── heartbeat/              # Periodic agent wake-up
│   │   └── service.py          # HeartbeatService: reads HEARTBEAT.md
│   ├── providers/              # LLM provider implementations
│   │   ├── base.py             # LLMProvider ABC, LLMResponse, ToolCallRequest
│   │   ├── registry.py         # ProviderSpec, PROVIDERS list
│   │   ├── litellm_provider.py # LiteLLMProvider (main provider)
│   │   ├── custom_provider.py  # CustomProvider (direct OpenAI-compatible)
│   │   ├── openai_codex_provider.py # Codex OAuth provider
│   │   └── transcription.py    # Audio transcription (Groq/Whisper)
│   ├── session/                # Conversation session persistence
│   │   └── manager.py          # Session, SessionManager
│   ├── skills/                 # Built-in skill definitions
│   │   ├── clawhub/SKILL.md    # ClawHub integration skill
│   │   ├── cron/SKILL.md       # Cron scheduling skill
│   │   ├── github/SKILL.md     # GitHub operations skill
│   │   ├── memory/SKILL.md     # Memory management skill
│   │   ├── skill-creator/SKILL.md  # Create new skills
│   │   ├── summarize/SKILL.md  # Summarization skill
│   │   ├── tmux/SKILL.md       # Tmux session skill
│   │   └── weather/SKILL.md    # Weather lookup skill
│   └── utils/                  # Utility functions
│       └── helpers.py          # ensure_dir, safe_filename, etc.
├── bridge/                     # WhatsApp bridge (TypeScript/Node.js)
│   ├── src/
│   │   ├── index.ts            # Entry point
│   │   ├── server.ts           # WebSocket server
│   │   ├── whatsapp.ts         # WhatsApp Web client
│   │   └── types.d.ts          # Type definitions
│   ├── package.json
│   └── tsconfig.json
├── workspace/                  # Default workspace templates
│   ├── AGENTS.md               # Agent behavior instructions
│   ├── SOUL.md                 # Agent personality definition
│   ├── TOOLS.md                # Tool documentation for the agent
│   ├── USER.md                 # User profile template
│   ├── HEARTBEAT.md            # Periodic task definitions
│   └── memory/MEMORY.md        # Long-term memory file
├── tests/                      # Test suite
├── pyproject.toml              # Package configuration
├── Dockerfile                  # Docker build
├── docker-compose.yml          # Docker Compose orchestration
└── SECURITY.md                 # Security documentation
```

---

## 4. Entry Points & CLI

### Package Entry Point

**File**: `nanobot/__main__.py`

```python
from nanobot.cli.commands import app
if __name__ == "__main__":
    app()
```

This allows running nanobot as `python -m nanobot` or via the installed script `nanobot` (defined in `pyproject.toml` as `nanobot = "nanobot.cli.commands:app"`).

### CLI Commands (`nanobot/cli/commands.py`)

The CLI is built with [Typer](https://typer.tiangolo.com/) and provides these commands:

| Command | Description |
|---------|-------------|
| `nanobot onboard` | Initialize configuration and workspace (creates `~/.nanobot/config.json` and workspace files) |
| `nanobot agent [-m "message"]` | Interactive or one-shot chat with the agent (CLI mode) |
| `nanobot gateway [--port N]` | Start the full gateway server with channels, cron, and heartbeat |
| `nanobot status` | Display agent and provider status |
| `nanobot channels status` | Show status of all configured channels |
| `nanobot channels login` | Link WhatsApp device via QR code |
| `nanobot cron list` | List all scheduled jobs |
| `nanobot cron add` | Add a new scheduled job |
| `nanobot cron remove <id>` | Remove a scheduled job |
| `nanobot cron run <id>` | Manually trigger a job |
| `nanobot cron enable/disable <id>` | Toggle job enabled state |
| `nanobot provider login <name>` | OAuth login for providers (Codex, Copilot) |

### Two Primary Operating Modes

#### 1. **Agent Mode** (`nanobot agent`)
- Direct CLI interaction with the agent
- Supports single-message mode (`-m "message"`) or interactive REPL
- Uses `prompt_toolkit` for history, paste handling, and clean display
- Creates a `cli:direct` session for conversation persistence
- Supports Markdown rendering in terminal via `rich`

#### 2. **Gateway Mode** (`nanobot gateway`)
- Full-service mode: starts all enabled channels, cron, and heartbeat
- The `ChannelManager` initializes and starts all configured chat channels
- The agent loop runs and processes messages from the message bus
- An outbound dispatcher routes agent responses to the appropriate channels
- Cron jobs and heartbeat tasks are scheduled and executed

### How `_make_provider()` Works

The `_make_provider(config)` function in `commands.py`:
1. Reads the `model` from `config.agents.defaults.model`
2. Calls `config.get_provider(model)` to match the model to a provider (by keyword matching, explicit prefix, or fallback)
3. Determines the provider name via `config.get_provider_name(model)`
4. If it's an OAuth provider (Codex/Copilot), instantiates the specific provider class
5. If it's a "custom" provider (direct OpenAI-compatible), uses `CustomProvider`
6. Otherwise, instantiates `LiteLLMProvider` with the matched API key, base URL, and model

---

## 5. Core Agent Engine

### 5.1 Agent Loop

**File**: `nanobot/agent/loop.py`  
**Class**: `AgentLoop`

The Agent Loop is the **heart of the system**. It:

1. **Receives messages** from the bus (or directly via `process_direct()`)
2. **Builds context** using `ContextBuilder` (system prompt + history + memory + skills)
3. **Calls the LLM** via the configured provider
4. **Executes tool calls** in a loop (up to `max_iterations`, default 20)
5. **Sends responses** back via the bus or returns them directly

#### Constructor Parameters

```python
AgentLoop(
    bus: MessageBus,
    provider: LLMProvider,
    workspace: Path,
    model: str | None = None,           # LLM model identifier
    max_iterations: int = 20,            # Max tool call rounds
    temperature: float = 0.7,
    max_tokens: int = 4096,
    brave_api_key: str | None = None,    # For web search
    exec_config: ExecToolConfig = None,  # Shell execution settings
    cron_service: CronService = None,
    restrict_to_workspace: bool = False, # Security sandbox
    session_manager: SessionManager = None,
    mcp_servers: dict | None = None,     # MCP server configs
)
```

#### Key Methods

| Method | Description |
|--------|-------------|
| `run()` | Main event loop — consumes messages from bus indefinitely |
| `_process_message(msg)` | Processes a single inbound message end-to-end |
| `_run_agent_loop(messages)` | Iterates LLM calls + tool execution until done |
| `process_direct(content)` | For CLI/cron — bypasses the bus |
| `_register_default_tools()` | Registers all built-in tools |
| `_connect_mcp()` | Lazily connects to MCP servers |
| `_set_tool_context(channel, chat_id)` | Updates tools with current routing info |
| `_consolidate_memory(session)` | Delegates memory consolidation to MemoryStore |
| `stop()` | Graceful shutdown |

#### The Iteration Loop (`_run_agent_loop`)

```
┌──────────────────────────────────────────┐
│ Build initial messages (system + history) │
└─────────────────┬────────────────────────┘
                  │
                  ▼
         ┌────────────────┐
    ┌───→│ Call LLM        │
    │    └────────┬───────┘
    │             │
    │    ┌────────▼───────┐  No tool calls
    │    │ Has tool calls? ├──────────────────→ Return response
    │    └────────┬───────┘
    │             │ Yes
    │    ┌────────▼───────────────────────┐
    │    │ Execute each tool call          │
    │    │ Add results to message history  │
    │    └────────┬───────────────────────┘
    │             │
    │    ┌────────▼───────┐
    │    │ max_iterations? ├──Yes──→ Return response
    │    └────────┬───────┘
    │             │ No
    └─────────────┘
```

#### Message Processing Flow (`_process_message`)

1. **Lock the session** (prevents concurrent processing for the same chat)
2. **Get or create a session** via `SessionManager`
3. **Build messages** using `ContextBuilder.build_messages()` — includes system prompt, memory, skills, history, and the new user message
4. **Connect MCP** servers (lazy, first-time only)
5. **Set tool context** (channel/chat routing info for `message` and `spawn` tools)
6. **Run the agent loop** (LLM ↔ tools iteration)
7. **Add messages to session** (for persistence)
8. **Save session** to disk
9. **Consolidate memory** if enough messages have accumulated
10. **Unlock the session**

### 5.2 Context Builder

**File**: `nanobot/agent/context.py`  
**Class**: `ContextBuilder`

Responsible for assembling the system prompt and message list that gets sent to the LLM.

#### System Prompt Assembly

The system prompt is built by concatenating these sections in order:

1. **Identity** — Core identity info: agent name, current date/time, OS platform, working directory
2. **Bootstrap Files** — Markdown files from the workspace root:
   - `SOUL.md` → Agent personality and values
   - `USER.md` → User profile and preferences
   - `AGENTS.md` → Agent behavior instructions
   - `TOOLS.md` → Tool documentation
   - (any other `.md` files in the workspace)
3. **Memory** — Long-term memory from `MEMORY.md`
4. **Skills Summary** — XML-formatted list of available skills with descriptions
5. **Always-On Skills** — Skills marked with `always: true` in their metadata are fully loaded

#### Message Building (`build_messages`)

```python
def build_messages(
    self, history, current_message, 
    skill_names=None, media=None, 
    channel=None, chat_id=None
) -> list[dict]:
```

1. Creates the `system` message from the assembled prompt
2. Appends conversation `history` from the session
3. Adds the current `user` message (with optional base64-encoded media for multimodal)
4. Returns the complete message list ready for the LLM

#### Multimodal Support

The `_build_user_content()` method handles images and other media:
- Detects MIME types from file extensions
- Reads and base64-encodes image files
- Constructs OpenAI-compatible content blocks with `image_url` type

### 5.3 Memory System

**File**: `nanobot/agent/memory.py`  
**Class**: `MemoryStore`

Implements a **two-layer memory architecture**:

| Layer | File | Purpose |
|-------|------|---------|
| **Long-term Memory** | `memory/MEMORY.md` | Persistent facts about the user, preferences, ongoing projects, etc. Updated via LLM consolidation |
| **History Log** | `memory/HISTORY.md` | Append-only, grep-searchable log of past events with timestamps |

#### Memory Consolidation

When the session exceeds a threshold number of messages (`memory_window`, default 50):

1. Extracts old messages that haven't been consolidated yet
2. Sends them (along with the current `MEMORY.md` content) to the LLM with a special `save_memory` tool
3. The LLM returns:
   - `history_entry`: A timestamped paragraph summarizing key events (appended to `HISTORY.md`)
   - `memory_update`: Full updated long-term memory content (overwrites `MEMORY.md`)
4. Updates the session's `last_consolidated` pointer

**Important**: Messages are **append-only** for LLM cache efficiency. Only the memory files are updated — the session message list is never truncated.

### 5.4 Skills Loader

**File**: `nanobot/agent/skills.py`  
**Class**: `SkillsLoader`

Skills are **markdown-based instructions** that teach the agent how to perform specific tasks (like using GitHub, checking weather, or managing cron jobs).

#### Skill Structure

Each skill is a directory containing:
- `SKILL.md` — Main instruction file with YAML frontmatter and markdown content
- Optional additional files (scripts, templates, resources)

#### Frontmatter Format

```yaml
---
nanobot:
  name: weather
  description: Check weather forecasts
  always: false        # If true, always included in context
  requirements:
    bins: [curl]       # Required binaries
    env: [WEATHER_KEY] # Required environment variables
---
```

#### Skill Discovery

Skills are loaded from two locations:
1. **Built-in skills**: `nanobot/skills/` (shipped with the package)
2. **User skills**: `~/.nanobot/workspace/skills/` (user-installed)

User skills override built-in skills of the same name.

#### Progressive Loading

To minimize token usage, skills use **progressive loading**:
1. Only a **summary** (name + description) of each skill is included in the system prompt
2. Skills marked `always: true` are fully loaded every time
3. The agent can read full skill content via the `read_file` tool when needed

#### Built-in Skills

| Skill | Description |
|-------|-------------|
| `clawhub` | Search and install public agent skills from ClawHub |
| `cron` | Natural language task scheduling |
| `github` | GitHub operations |
| `memory` | Memory management instructions |
| `skill-creator` | Create new custom skills |
| `summarize` | Text summarization |
| `tmux` | Tmux terminal session management |
| `weather` | Weather forecast lookup |

### 5.5 Subagent Manager

**File**: `nanobot/agent/subagent.py`  
**Class**: `SubagentManager`

Manages background subagents — lightweight agent instances that handle specific tasks asynchronously.

#### How Subagents Work

1. The main agent calls the `spawn` tool with a task description
2. `SubagentManager.spawn()` creates a new asyncio task
3. The subagent runs with its own tool set (file ops, shell, web) but **shares the LLM provider**
4. When complete, it announces the result back to the main agent via the message bus as an `InboundMessage`
5. The main agent sees the result and can respond to the user

#### Subagent Characteristics

- **Independent context**: Each subagent gets a focused system prompt built from the task
- **Limited tools**: File operations, shell exec, web search/fetch (no messaging or spawning)
- **Iteration limit**: Hardcoded at 15 iterations
- **Result announcement**: Results are delivered as `[SUBAGENT RESULT]` messages on the bus

---

## 6. Tool System

### 6.1 Tool Base Class

**File**: `nanobot/agent/tools/base.py`  
**Class**: `Tool` (Abstract)

Every tool must implement:

| Property/Method | Type | Description |
|-----------------|------|-------------|
| `name` | `property` | Tool name used in LLM function calls |
| `description` | `property` | Human-readable description |
| `parameters` | `property` | JSON Schema for parameters (OpenAI function calling format) |
| `execute(**kwargs)` | `async method` | Execute the tool and return a string result |

Built-in utilities:
- `validate_params(params)` — Validates parameters against the JSON Schema, returning a list of errors
- `to_schema()` — Converts the tool to OpenAI function calling format
- `_validate(val, schema, path)` — Recursive JSON Schema validation with type checking, enums, min/max, required fields, and array items

### 6.2 Tool Registry

**File**: `nanobot/agent/tools/registry.py`  
**Class**: `ToolRegistry`

A simple dictionary-based registry that stores tools by name:

```python
registry = ToolRegistry()
registry.register(tool)        # Add a tool
registry.get("tool_name")      # Retrieve by name
registry.get_definitions()     # Get all schemas for LLM
await registry.execute("name", params)  # Execute with validation
```

### 6.3 Built-in Tools

#### `exec` — Shell Execution (`tools/shell.py`)

| Feature | Details |
|---------|---------|
| **Timeout** | Configurable (default 60s) |
| **Safety Guard** | Regex-based deny list blocks dangerous commands (`rm -rf`, `dd`, `format`, fork bombs, `shutdown`, etc.) |
| **Allow List** | Optional regex whitelist for extra restrictions |
| **Workspace Sandbox** | When `restrict_to_workspace` is enabled, blocks path traversal and absolute paths outside the workspace |
| **Output Truncation** | Limits output to 10,000 characters |

#### `read_file`, `write_file`, `edit_file`, `list_dir` — File System (`tools/filesystem.py`)

| Tool | Description |
|------|-------------|
| `read_file` | Reads file contents, resolves relative paths against workspace |
| `write_file` | Writes content to a file, creates parent directories, doesn't overwrite by default |
| `edit_file` | Replaces `old_text` with `new_text` in a file. Provides diff-like error messages if old_text isn't found |
| `list_dir` | Lists directory contents with `[DIR]` and `[FILE]` markers |

All file tools support:
- Relative path resolution against the workspace
- Optional `allowed_dir` restriction for security
- Graceful error handling with informative messages

#### `web_search` — Web Search (`tools/web.py`)

Uses the **Brave Search API**:
- Returns titles, URLs, and descriptions
- Configurable result count (1–10)
- Requires `BRAVE_API_KEY` in config

#### `web_fetch` — URL Content Extraction (`tools/web.py`)

- Fetches URLs via `httpx` with redirect following
- Uses **Readability** (`readability-lxml`) to extract main content from HTML
- Supports two extraction modes: `markdown` and `text`
- Handles JSON responses directly
- URL validation (only http/https)
- Configurable max character output (default 50,000)

#### `message` — Send Messages (`tools/message.py`)

Allows the agent to proactively send messages to chat channels:
- Sets channel/chat context automatically from the current conversation
- Supports media attachments (file paths)
- Tracks whether a message was already sent in the current turn

#### `spawn` — Background Subagent (`tools/spawn.py`)

Delegates tasks to a background subagent (see [§5.5](#55-subagent-manager)).

#### `cron` — Task Scheduling (`tools/cron.py`)

Actions: `add`, `list`, `remove`

Supports three schedule types:
- **Interval** (`every_seconds`): Run every N seconds
- **Cron Expression** (`cron_expr`): Standard cron format with optional timezone
- **One-time** (`at`): ISO datetime, auto-deleted after execution

### 6.4 MCP Integration

**File**: `nanobot/agent/tools/mcp.py`

[Model Context Protocol](https://modelcontextprotocol.io/) support allows connecting external tool servers.

#### `MCPToolWrapper`

Wraps each MCP server tool as a native nanobot `Tool`:
- Name is prefixed: `mcp_{server_name}_{tool_name}`
- Parameters come from the tool's `inputSchema`
- Execution calls `session.call_tool()` on the MCP client session

#### `connect_mcp_servers(mcp_servers, registry, stack)`

Supports two transport modes:

| Mode | Config Fields | Description |
|------|---------------|-------------|
| **Stdio** | `command`, `args`, `env` | Launches a local process (e.g. `npx -y @modelcontextprotocol/server-filesystem`) |
| **HTTP** | `url`, `headers` | Connects to a remote streamable HTTP endpoint |

Connection uses `AsyncExitStack` for proper lifecycle management. All discovered tools are automatically registered in the tool registry.

---

## 7. Message Bus

**File**: `nanobot/bus/queue.py`  
**Class**: `MessageBus`

A simple pub/sub system using two `asyncio.Queue` instances:

```
Channels ──publish_inbound()──→ [Inbound Queue] ──consume_inbound()──→ Agent Loop
Agent Loop ──publish_outbound()──→ [Outbound Queue] ──consume_outbound()──→ Channel Manager
```

### Event Types (`bus/events.py`)

#### `InboundMessage`

```python
@dataclass
class InboundMessage:
    channel: str        # telegram, discord, slack, etc.
    sender_id: str      # User identifier
    chat_id: str        # Chat/channel identifier
    content: str        # Message text
    timestamp: datetime
    media: list[str]    # Media URLs/file paths
    metadata: dict      # Channel-specific data
    
    @property
    def session_key(self) -> str:  # "channel:chat_id"
```

#### `OutboundMessage`

```python
@dataclass
class OutboundMessage:
    channel: str
    chat_id: str
    content: str
    reply_to: str | None
    media: list[str]    # File paths to send as attachments
    metadata: dict      # Channel-specific (e.g., message_id for replies)
```

---

## 8. Channel System

### 8.1 Base Channel

**File**: `nanobot/channels/base.py`  
**Class**: `BaseChannel` (Abstract)

Every channel must implement:

| Method | Description |
|--------|-------------|
| `start()` | Connect to the chat platform and listen for messages |
| `stop()` | Disconnect and clean up |
| `send(msg: OutboundMessage)` | Send a message through this channel |

Built-in functionality:
- **Access control**: `is_allowed(sender_id)` checks against the `allowFrom` list
- **Message forwarding**: `_handle_message()` checks permissions, creates an `InboundMessage`, and publishes to the bus

### 8.2 Channel Manager

**File**: `nanobot/channels/manager.py`  
**Class**: `ChannelManager`

Orchestrates all chat channels:

1. **Initialization**: Reads config and instantiates enabled channels
2. **Starting**: Creates asyncio tasks for each channel + outbound dispatcher
3. **Outbound Dispatch**: Consumes `OutboundMessage` from bus and routes to the correct channel by name
4. **Stopping**: Gracefully stops all channels and cancels tasks

### 8.3 Supported Channels

| Channel | File | Transport | Key Features |
|---------|------|-----------|--------------|
| **Telegram** | `telegram.py` | Long polling via `python-telegram-bot` | Text, voice (with Whisper transcription), images, file attachments, proxy support |
| **Discord** | `discord.py` | WebSocket (raw gateway, no `discord.py` library) | Long message splitting, file attachments, mentions |
| **WhatsApp** | `whatsapp.py` | WebSocket to Node.js bridge | QR code auth, media support |
| **Slack** | `slack.py` | Socket Mode via `slack-sdk` | Thread replies, emoji reactions, file uploads, mention/DM policies |
| **Feishu/Lark** | `feishu.py` | WebSocket long connection via `lark-oapi` | Rich text, images, audio, deduplication |
| **DingTalk** | `dingtalk.py` | Stream Mode via `dingtalk-stream` | Markdown messages |
| **Email** | `email.py` | IMAP polling + SMTP sending | Subject extraction, HTML parsing, reply threading, consent gate |
| **Mochat** | `mochat.py` | Socket.IO (with msgpack) | Claw IM integration, mention handling, reply delays, panel/session filtering |
| **QQ** | `qq.py` | WebSocket via `qq-botpy` | Private messages only |

---

## 9. LLM Providers

### 9.1 Provider Base

**File**: `nanobot/providers/base.py`

#### `LLMProvider` (Abstract)

```python
class LLMProvider(ABC):
    async def chat(
        self,
        messages: list[dict],
        tools: list[dict] | None = None,
        model: str | None = None,
        max_tokens: int = 4096,
        temperature: float = 0.7,
    ) -> LLMResponse: ...
    
    def get_default_model(self) -> str: ...
```

#### `LLMResponse`

```python
@dataclass
class LLMResponse:
    content: str | None            # Text response
    tool_calls: list[ToolCallRequest]  # Requested tool calls
    finish_reason: str             # "stop" or "tool_calls"
    usage: dict[str, int]          # Token usage stats
    reasoning_content: str | None  # Chain-of-thought (DeepSeek-R1, Kimi, etc.)
    
    @property
    def has_tool_calls(self) -> bool
```

#### `ToolCallRequest`

```python
@dataclass
class ToolCallRequest:
    id: str                      # Unique call ID
    name: str                    # Tool name
    arguments: dict[str, Any]    # Parsed arguments
```

### 9.2 Provider Registry

**File**: `nanobot/providers/registry.py`

The **single source of truth** for all provider metadata. Adding a provider requires:
1. Adding a `ProviderSpec` to the `PROVIDERS` list
2. Adding a field to `ProvidersConfig` in `config/schema.py`

#### `ProviderSpec` Fields

| Field | Description |
|-------|-------------|
| `name` | Config field name (e.g., `"deepseek"`) |
| `keywords` | Model name keywords for auto-matching |
| `env_key` | Environment variable for LiteLLM |
| `display_name` | Human-readable name |
| `litellm_prefix` | Auto-prefix for model names |
| `skip_prefixes` | Don't double-prefix |
| `is_gateway` | Can route any model (like OpenRouter) |
| `detect_by_key_prefix` | Detect gateway by API key pattern |
| `supports_prompt_caching` | Enable Anthropic-style caching |
| `model_overrides` | Per-model parameter overrides |
| `is_oauth` | OAuth-based (Codex, Copilot) |

#### Provider Matching Logic

1. **Explicit prefix**: If the model name starts with a provider name (e.g., `deepseek/deepseek-chat`), match that provider directly
2. **Keyword match**: Check if any provider keywords appear in the model name
3. **Fallback**: Use the first provider that has an API key configured

### 9.3 LiteLLM Provider

**File**: `nanobot/providers/litellm_provider.py`  
**Class**: `LiteLLMProvider`

The **main provider** — wraps [LiteLLM](https://github.com/BerriAI/litellm) for multi-provider support.

#### Key Features

- **Model name resolution**: Auto-prefixes model names based on detected provider (e.g., `deepseek-chat` → `deepseek/deepseek-chat`)
- **Environment setup**: Sets provider-specific env vars (e.g., `DEEPSEEK_API_KEY`, `GEMINI_API_KEY`)
- **Prompt caching**: Injects `cache_control` on system messages and tools for Anthropic providers
- **Model overrides**: Applies per-model parameter tweaks from the registry
- **Message sanitization**: Strips non-standard keys, ensures assistant messages have content
- **JSON repair**: Uses `json-repair` to fix malformed tool call arguments from LLMs
- **Streaming disabled**: Currently uses non-streaming calls for simplicity

### 9.4 Custom & OAuth Providers

#### `CustomProvider` (`custom_provider.py`)
- Direct OpenAI-compatible endpoint (bypasses LiteLLM)
- Model name is passed as-is
- Useful for LM Studio, llama.cpp, Together AI, Azure, etc.

#### `OpenAICodexProvider` (`openai_codex_provider.py`)
- Uses OAuth authentication (no API key)
- Supports `nanobot provider login openai-codex` for interactive browser-based login
- Token persistence in `~/.nanobot/codex_token.json`

---

## 10. Configuration System

**Files**: `nanobot/config/schema.py`, `nanobot/config/loader.py`

### Config File Location

`~/.nanobot/config.json`

### Config Loading

```python
config = load_config()  # Auto-loads from ~/.nanobot/config.json
```

- Supports both `camelCase` and `snake_case` keys (via Pydantic alias generator)
- Environment variable override: `NANOBOT_` prefix with `__` delimiter (e.g., `NANOBOT_AGENTS__DEFAULTS__MODEL`)
- Automatic migration of old config formats

### Config Schema Hierarchy

```
Config (root)
├── agents: AgentsConfig
│   └── defaults: AgentDefaults
│       ├── workspace: str = "~/.nanobot/workspace"
│       ├── model: str = "anthropic/claude-opus-4-5"
│       ├── max_tokens: int = 8192
│       ├── temperature: float = 0.7
│       ├── max_tool_iterations: int = 20
│       └── memory_window: int = 50
├── channels: ChannelsConfig
│   ├── telegram: TelegramConfig
│   ├── discord: DiscordConfig
│   ├── whatsapp: WhatsAppConfig
│   ├── slack: SlackConfig
│   ├── feishu: FeishuConfig
│   ├── dingtalk: DingTalkConfig
│   ├── email: EmailConfig
│   ├── mochat: MochatConfig
│   └── qq: QQConfig
├── providers: ProvidersConfig
│   ├── custom: ProviderConfig
│   ├── openrouter: ProviderConfig
│   ├── anthropic: ProviderConfig
│   ├── openai: ProviderConfig
│   ├── deepseek: ProviderConfig
│   ├── groq: ProviderConfig
│   ├── gemini: ProviderConfig
│   ├── ... (15+ providers)
│   └── github_copilot: ProviderConfig
├── gateway: GatewayConfig
│   ├── host: str = "0.0.0.0"
│   └── port: int = 18790
└── tools: ToolsConfig
    ├── web: WebToolsConfig
    │   └── search: WebSearchConfig (api_key, max_results)
    ├── exec: ExecToolConfig (timeout)
    ├── restrict_to_workspace: bool = False
    └── mcp_servers: dict[str, MCPServerConfig]
```

### Provider Smart Matching

The `Config._match_provider()` method:
1. Checks explicit model prefix (e.g., `openrouter/anthropic/claude-3`)
2. Matches provider keywords in model name
3. Falls back to first available provider with an API key

---

## 11. Session Management

**File**: `nanobot/session/manager.py`

### `Session`

A conversation session stored as a JSONL file:

```python
@dataclass
class Session:
    key: str                    # "channel:chat_id"
    messages: list[dict]        # Append-only message history
    created_at: datetime
    updated_at: datetime
    metadata: dict
    last_consolidated: int      # Index of last consolidated message
```

**Key design decision**: Messages are **append-only**. They are never trimmed from the session even after memory consolidation. This preserves LLM cache efficiency (the prefix of messages never changes).

### `SessionManager`

- **Storage**: JSONL files in `workspace/sessions/`
- **In-memory cache**: Sessions are cached in `_cache` dict
- **Legacy migration**: Automatically migrates sessions from `~/.nanobot/sessions/` to workspace
- **JSONL format**: First line is metadata, subsequent lines are messages

### JSONL File Format

```jsonl
{"_type": "metadata", "key": "telegram:12345", "created_at": "...", "last_consolidated": 10}
{"role": "user", "content": "Hello", "timestamp": "2026-02-22T10:00:00"}
{"role": "assistant", "content": "Hi!", "timestamp": "2026-02-22T10:00:01"}
```

---

## 12. Cron Service

**File**: `nanobot/cron/service.py`  
**Class**: `CronService`

A persistent scheduled task system:

### Schedule Types

| Type | `CronSchedule.kind` | Description |
|------|---------------------|-------------|
| **Interval** | `every` | Run every N milliseconds |
| **Cron** | `cron` | Standard cron expression with optional timezone |
| **One-time** | `at` | Run at a specific timestamp |

### Job Lifecycle

1. **Add**: Creates a `CronJob` with a `CronSchedule`, computes `next_run_ms`
2. **Persist**: Saves to `~/.nanobot/cron_store.json`
3. **Tick**: Timer fires when the next job is due, executes via callback
4. **Execute**: Sends the job's message through the agent for processing
5. **Reschedule**: Recomputes `next_run_ms` (or marks as done for one-time jobs)
6. **Delete**: One-time jobs with `delete_after_run` flag are removed after execution

### CronJob Data

```python
@dataclass
class CronJob:
    id: str
    name: str
    schedule: CronSchedule
    payload: CronPayload  # message, deliver, channel, to
    state: CronJobState   # enabled, next_run_ms, last_run_ms, run_count
```

---

## 13. Heartbeat Service

**File**: `nanobot/heartbeat/service.py`  
**Class**: `HeartbeatService`

A periodic wake-up service that checks if the agent has tasks to perform:

### How It Works

1. **Timer**: Runs every 30 minutes (configurable)
2. **Check**: Reads `HEARTBEAT.md` from the workspace
3. **Skip**: If the file is empty or only contains headers/empty checkboxes, no action is taken
4. **Execute**: Sends the heartbeat prompt to the agent: "Read HEARTBEAT.md and follow the instructions. If nothing needs attention, reply HEARTBEAT_OK"
5. **Result**: If the agent responds with `HEARTBEAT_OK`, nothing further happens; otherwise, the agent acted on the tasks

### Use Cases

- Periodic email checking
- Daily weather reports
- Calendar reminders
- Any recurring task the user configures in `HEARTBEAT.md`

---

## 14. Workspace & Bootstrap Files

The workspace (`~/.nanobot/workspace/`) contains files that define the agent's behavior:

| File | Purpose |
|------|---------|
| `SOUL.md` | **Personality**: Name, personality traits, values, communication style |
| `USER.md` | **User Profile**: Name, timezone, preferences, work context, topics of interest |
| `AGENTS.md` | **Instructions**: Guidelines for tool usage, memory management, reminders, heartbeat tasks |
| `TOOLS.md` | **Tool Docs**: Detailed documentation of all available tools for the agent's reference |
| `HEARTBEAT.md` | **Periodic Tasks**: Checklist of tasks to execute every 30 minutes |
| `memory/MEMORY.md` | **Long-term Memory**: Persistent facts maintained by automatic consolidation |
| `memory/HISTORY.md` | **Event History**: Append-only log of past conversations and events |
| `sessions/` | **Session Files**: JSONL files for each conversation (auto-created) |
| `skills/` | **Custom Skills**: User-installed skill directories |

All `.md` files in the workspace are automatically loaded into the agent's system prompt as "bootstrap files."

---

## 15. WhatsApp Bridge (Node.js)

**Directory**: `bridge/`

WhatsApp Web doesn't have a web API, so nanobot uses a **Node.js bridge** that runs alongside the Python server.

### Architecture

```
Python nanobot ←──WebSocket──→ Node.js Bridge ←──WhatsApp Web──→ WhatsApp
```

### Components

| File | Description |
|------|-------------|
| `src/index.ts` | Entry point, starts the server |
| `src/server.ts` | WebSocket server that bridges Python ↔ WhatsApp |
| `src/whatsapp.ts` | WhatsApp Web client using whatsapp-web.js |
| `src/types.d.ts` | TypeScript type definitions |

### How It Works

1. The bridge starts a WebSocket server on port 3001
2. The Python `WhatsAppChannel` connects to this WebSocket
3. When a WhatsApp message arrives, the bridge forwards it over WebSocket
4. When the agent responds, the Python channel sends the reply via WebSocket, and the bridge delivers it to WhatsApp

---

## 16. Deployment (Docker)

### Dockerfile

- Base image: `ghcr.io/astral-sh/uv:python3.12-bookworm-slim`
- Installs Node.js 20 (for WhatsApp bridge)
- Two-stage build: dependencies first (cached), then source
- Builds the WhatsApp bridge with `npm install && npm run build`
- Default entrypoint: `nanobot`, default command: `status`

### Docker Compose

Two services defined:

| Service | Command | Description |
|---------|---------|-------------|
| `nanobot-gateway` | `gateway` | Full gateway — always running, auto-restart |
| `nanobot-cli` | `status` | CLI access — on-demand via `cli` profile |

Config volume: `~/.nanobot:/root/.nanobot`

### Usage

```bash
# Start gateway
docker compose up -d nanobot-gateway

# CLI access
docker compose run --rm nanobot-cli agent -m "Hello!"
```

---

## 17. Testing

**Directory**: `tests/`

| Test File | Scope |
|-----------|-------|
| `test_commands.py` | CLI command tests |
| `test_cli_input.py` | CLI input handling |
| `test_tool_validation.py` | Tool parameter validation |
| `test_cron_service.py` | Cron service logic |
| `test_cron_commands.py` | Cron CLI commands |
| `test_consolidate_offset.py` | Memory consolidation offset tracking |
| `test_email_channel.py` | Email channel parsing and sending |
| `test_docker.sh` | Docker build and run tests |

**Test Framework**: `pytest` with `pytest-asyncio` for async tests.

---

## 18. Data Flow Walkthrough

### Example: User sends "What's the weather?" via Telegram

```
1. 📱 User sends "What's the weather?" in Telegram

2. 📨 TelegramChannel receives the update via long polling
   └─ Checks is_allowed(sender_id) → OK
   └─ Calls _handle_message(sender_id, chat_id, content)
   └─ Creates InboundMessage(channel="telegram", chat_id="12345", ...)
   └─ Publishes to bus.inbound queue

3. 🔄 AgentLoop.run() consumes the message from bus.inbound
   └─ Calls _process_message(msg)

4. 📋 Session Management
   └─ session = session_manager.get_or_create("telegram:12345")
   └─ history = session.get_history()

5. 🧠 Context Building
   └─ ContextBuilder.build_messages(history, "What's the weather?")
   └─ System prompt assembled from:
      SOUL.md + USER.md + AGENTS.md + TOOLS.md + MEMORY.md + Skills Summary
   └─ Returns: [system_msg, ...history_msgs, user_msg]

6. 🤖 LLM Call (iteration 1)
   └─ provider.chat(messages, tools, model="anthropic/claude-opus-4-5")
   └─ LLM decides to call: web_search(query="current weather")
   └─ Returns: LLMResponse(tool_calls=[ToolCallRequest("web_search", ...)])

7. 🔧 Tool Execution
   └─ registry.execute("web_search", {"query": "current weather"})
   └─ WebSearchTool calls Brave Search API
   └─ Returns: "Results for: current weather\n1. Weather.com - 72°F Sunny..."
   └─ Tool result appended to messages

8. 🤖 LLM Call (iteration 2)
   └─ LLM sees the search results
   └─ Returns: LLMResponse(content="The current weather is 72°F and sunny! ☀️")
   └─ No more tool calls → loop ends

9. 💾 Session Update
   └─ session.add_message("user", "What's the weather?")
   └─ session.add_message("assistant", "The current weather is 72°F and sunny! ☀️")
   └─ session_manager.save(session)

10. 📤 Response Delivery
    └─ bus.publish_outbound(OutboundMessage(channel="telegram", chat_id="12345", content="..."))

11. 📨 ChannelManager._dispatch_outbound()
    └─ Consumes outbound message
    └─ Finds TelegramChannel by name
    └─ Calls telegram_channel.send(msg)

12. 📱 User sees: "The current weather is 72°F and sunny! ☀️" in Telegram
```

---

## 19. Extension Guide

### Adding a New Tool

1. Create a new file in `nanobot/agent/tools/` (e.g., `my_tool.py`)
2. Implement the `Tool` abstract class:

```python
from nanobot.agent.tools.base import Tool

class MyTool(Tool):
    @property
    def name(self) -> str:
        return "my_tool"
    
    @property
    def description(self) -> str:
        return "Description of what this tool does"
    
    @property
    def parameters(self) -> dict:
        return {
            "type": "object",
            "properties": {
                "param1": {"type": "string", "description": "..."},
            },
            "required": ["param1"]
        }
    
    async def execute(self, param1: str, **kwargs) -> str:
        # Implementation here
        return "result"
```

3. Register it in `AgentLoop._register_default_tools()` in `nanobot/agent/loop.py`

### Adding a New LLM Provider

1. Add a `ProviderSpec` to `PROVIDERS` in `nanobot/providers/registry.py`:

```python
ProviderSpec(
    name="myprovider",
    keywords=("myprovider", "mymodel"),
    env_key="MYPROVIDER_API_KEY",
    display_name="My Provider",
    litellm_prefix="myprovider",
    skip_prefixes=("myprovider/",),
)
```

2. Add a field to `ProvidersConfig` in `nanobot/config/schema.py`:

```python
class ProvidersConfig(Base):
    ...
    myprovider: ProviderConfig = Field(default_factory=ProviderConfig)
```

### Adding a New Channel

1. Create a new file in `nanobot/channels/` (e.g., `my_channel.py`)
2. Implement the `BaseChannel` abstract class:

```python
from nanobot.channels.base import BaseChannel

class MyChannel(BaseChannel):
    name = "mychannel"
    
    async def start(self):
        self._running = True
        # Connect and listen for messages
        # Call self._handle_message(sender_id, chat_id, content) on incoming
    
    async def stop(self):
        self._running = False
    
    async def send(self, msg):
        # Send message through the platform
```

3. Add the channel config to `nanobot/config/schema.py`
4. Register it in `ChannelManager._init_channels()` in `nanobot/channels/manager.py`

### Adding a New Skill

Create a directory in `~/.nanobot/workspace/skills/my-skill/`:

```markdown
<!-- SKILL.md -->
---
nanobot:
  name: my-skill
  description: What this skill teaches the agent to do
  always: false
  requirements:
    bins: []
    env: []
---

# My Skill

Instructions for the agent on how to use this skill...
```

Or use the built-in `skill-creator` skill by asking the agent:
```
Create a new skill for [task description]
```

---

## Appendix: Key Constants and Defaults

| Constant | Value | Location |
|----------|-------|----------|
| Default model | `anthropic/claude-opus-4-5` | `config/schema.py` |
| Max tool iterations | 20 | `config/schema.py` |
| Memory window | 50 messages | `config/schema.py` |
| Heartbeat interval | 30 minutes | `heartbeat/service.py` |
| Shell command timeout | 60 seconds | `config/schema.py` |
| Web fetch max chars | 50,000 | `tools/web.py` |
| Shell output truncation | 10,000 chars | `tools/shell.py` |
| Gateway port | 18790 | `config/schema.py` |
| Config path | `~/.nanobot/config.json` | `config/loader.py` |
| Workspace path | `~/.nanobot/workspace/` | `config/schema.py` |
| Subagent max iterations | 15 | `agent/subagent.py` |
