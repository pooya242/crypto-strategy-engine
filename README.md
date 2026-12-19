# Crypto Strategy Engine

Strategy research and signal platform for crypto markets: strategy registry, back-testing, spike detection and Telegram notifications.

## Features
- Pluggable strategies with back-testing and signal journal
- Spike / momentum detection for majors
- Telegram front-end with per-user settings
- Single-file service, systemd friendly

## Tech stack
Python, asyncio, Telegram Bot API

## Setup
```bash
pip install -r requirements.txt   # if present
cp .env.example .env              # then fill in your own values
```

> All credentials, user data and session files are intentionally excluded. Configure everything through environment variables.
