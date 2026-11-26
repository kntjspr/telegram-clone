# Telegram Clone

![CI](https://github.com/kntjspr/telegram-clone/actions/workflows/ci.yml/badge.svg)
![Docker](https://github.com/kntjspr/telegram-clone/actions/workflows/docker.yml/badge.svg)

A tool to clone Telegram channels, tracking cloned messages, files and media and providing a web interface.

![Web Interface](assets/screenshot.png)


## Windows Quickstart

No git, no python, no setup -- just paste this into PowerShell and follow the prompts.

**Step 1** -- allow script execution (one-time, safe to run):

```powershell
Set-ExecutionPolicy RemoteSigned -Scope CurrentUser -Force
```

**Step 2** -- download and run the installer:

```powershell
irm https://raw.githubusercontent.com/kntjspr/telegram-clone/main/install.ps1 | iex
```

The script will:
- install git if missing (via winget or direct download)
- install python 3.12+ and uv if missing
- clone this repo to `~/telegram-clone`
- launch the web interface so you can enter credentials and settings in the browser
- install all dependencies and launch the web interface at `http://localhost:5000`


## Manual Installation

`uv` installation docs: https://docs.astral.sh/uv/getting-started/installation/

Using `uv`:
```bash
uv sync
```

Launch the web interface and enter your Telegram API credentials in the Settings panel. Settings are saved locally to `src/telegram_clone/settings.json`; no `.env` file is needed. Keep this file private because it contains your Telegram API hash and other settings.

## Usage

By default, the application runs the web interface.

```bash
uv run src/telegram_clone/main.py
```

Open the web panel at `http://localhost:5000` and enter your Telegram API credentials in Settings. Settings, Telegram login session, downloaded media, and clone tracking data are stored under `src/telegram_clone/` (downloads and JSON tracking data are created as needed).

If you prefer the command-line interface, pass the `--cli` flag.

```bash
uv run src/telegram_clone/main.py --cli
```

## Docker Usage

You can run the application using Docker on Linux, macOS, or Windows. Docker must be installed and running. The web interface stores settings and the Telegram login session under `/app/src/telegram_clone`, so mount that directory to keep them when you remove or recreate the container. No `.env` file is required; enter credentials in the Settings panel.

### 1. Build the image
**Linux / macOS**
```bash
docker build -t telegram-clone .
```

**Windows (PowerShell)**
```powershell
docker build -t telegram-clone .
```

### 2. Run the web interface

**Linux / macOS**
```bash
docker run -it --rm \
  -p 5000:5000 \
  -v telegram-clone-data:/app/src/telegram_clone \
  telegram-clone
```

**Windows (PowerShell)**
```powershell
docker run -it --rm `
  -p 5000:5000 `
  -v telegram-clone-data:/app/src/telegram_clone `
  telegram-clone
```

Open `http://localhost:5000` and enter your Telegram API credentials in Settings. Docker's named volume `telegram-clone-data` preserves settings, the Telegram session, and local tracking data between runs. To use a folder in the current directory instead, replace the volume option with `-v "$(pwd)/telegram-clone-data:/app/src/telegram_clone"` on Linux/macOS or `-v "${PWD}/telegram-clone-data:/app/src/telegram_clone"` in PowerShell.

To run the command-line interface via Docker, use the same volume mount and append `--cli`. The CLI does not need a published web port.

**Linux / macOS**
```bash
docker run -it --rm \
  -v telegram-clone-data:/app/src/telegram_clone \
  telegram-clone --cli
```

**Windows (PowerShell)**
```powershell
docker run -it --rm `
  -v telegram-clone-data:/app/src/telegram_clone `
  telegram-clone --cli
```
