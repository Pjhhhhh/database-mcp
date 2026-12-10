#!/usr/bin/env bash
# @author Pjh
# 这个一次性向导只负责确认变更并调用初始化入口；Python 用 getpass 隐藏读取 DM8 密码并写入仓库外 600 文件，不创建数据库用户。

set -euo pipefail

if [[ -t 1 ]] && command -v tput >/dev/null 2>&1 && [[ "$(tput colors 2>/dev/null || echo 0)" -ge 8 ]]; then
  BOLD=$(tput bold); DIM=$(tput dim); RESET=$(tput sgr0)
  BLUE=$(tput setaf 4); GREEN=$(tput setaf 2); YELLOW=$(tput setaf 3); RED=$(tput setaf 1)
else
  BOLD=""; DIM=""; RESET=""; BLUE=""; GREEN=""; YELLOW=""; RED=""
fi

TOTAL_STAGES=2
_STAGE_INDEX=0
ENV_FILE="${ENV_FILE:-.env}"
WRITTEN_ENV=()
WRITTEN_SECRET=()
SKIPPED=()

_clear() {
  [[ -t 1 ]] || return 0
  if command -v tput >/dev/null 2>&1; then tput clear; else printf '\033[2J\033[3J\033[H'; fi
}

banner() {
  _clear
  printf '\n%s%s  %s%s\n' "$BOLD" "$BLUE" "$1" "$RESET"
  printf '%s  %s stages%s\n\n' "$DIM" "$TOTAL_STAGES" "$RESET"
  pause "Ready to start?"
}

stage() {
  _clear
  _STAGE_INDEX=$((_STAGE_INDEX + 1))
  printf '\n%s%s▸ Stage %s/%s · %s%s\n' \
    "$BOLD" "$BLUE" "$_STAGE_INDEX" "$TOTAL_STAGES" "$1" "$RESET"
}

say()  { printf '  %s\n' "$1"; }
note() { printf '  %s%s%s\n' "$DIM" "$1" "$RESET"; }
warn() { printf '  %s⚠ %s%s\n' "$YELLOW" "$1" "$RESET"; }

pause() {
  printf '  %s%s%s ' "$DIM" "${1:-Press Enter to continue}" "$RESET"
  read -r _ || true
}

confirm() {
  local reply=""
  printf '  %s? %s [y/N] ' "$YELLOW" "$1"
  read -r reply || true
  [[ "$reply" =~ ^[Yy] ]]
}

finish() {
  _clear
  printf '\n%s%s  ✓ Setup complete%s\n' "$BOLD" "$GREEN" "$RESET"
  printf '\n'
}

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if command -v uv >/dev/null 2>&1; then
  UV_BIN="$(command -v uv)"
elif [[ -x "$HOME/.local/bin/uv" ]]; then
  UV_BIN="$HOME/.local/bin/uv"
elif [[ -x "/opt/homebrew/bin/uv" ]]; then
  UV_BIN="/opt/homebrew/bin/uv"
else
  printf '%s未找到 uv，请先安装 uv 后重试。%s\n' "$RED" "$RESET" >&2
  exit 1
fi

banner "达梦 DM8 通用 MCP 初始化"

stage "确认目标和变更"
say "目标：${DM8_HOST:-127.0.0.1}:${DM8_PORT:-25236}，用户：${DM8_USER:-SYSDBA}（可用 DM8_HOST/DM8_PORT/DM8_USER/DM8_PASSWORD_FILE/DM8_JDBC_JAR/DM8_JAVA_HOME 覆盖）。"
say "凭据：密码隐藏输入后写入仓库外 600 文件（默认 ~/.config/blit/dm-mcp/dm8-sysdba.password），不进入命令行参数、日志或代码仓库。"
say "工具：信息查询、模式/表/字段浏览、只读查询、事务写执行；写操作由客户端工具审批把关。"
confirm "确认写入密码文件并执行临时表 CRUD 冒烟？" || exit 0

stage "初始化"
"$UV_BIN" run --directory "$REPO_DIR" dm-mcp-init
say "初始化入口已完成；真实 CRUD 冒烟会自行删除临时表。"

finish
