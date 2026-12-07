---
sidebar_position: 1.5
---

# Agent Skills

Raio Agent Skills give coding assistants instructions for common Raio tasks. The skills use the [Agent Skills format](https://agentskills.io/specification), which is supported by assistants such as Claude Code, Codex, and Cursor.

## Available skills

| Skill                                                                                                         | Workflow                                                                                                 |
| ------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| [`raio-getting-started`](https://github.com/raio-robotics/agent-skills/tree/main/skills/raio-getting-started) | Install Raio and run the sender and listener from the [Quick Start](./quick-start.md) in Python or Rust. |

## Install a skill

With Node.js and npm installed, run this command from the project where you want to use the skill. Select your assistant when prompted.

```bash
npx skills add raio-robotics/agent-skills --skill raio-getting-started
```

Then ask your assistant to use `raio-getting-started` to create and run the Raio Quick Start in Python or Rust. Install the Raio library in your project as described in the [Quick Start](./quick-start.md#install).

Browse the [Raio skills catalog](https://github.com/raio-robotics/agent-skills) or list its skills from the terminal.

```bash
npx skills add raio-robotics/agent-skills --list
```
