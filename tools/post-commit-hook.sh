#!/bin/bash
#
# post-commit hook: напоминает занести багу в протокол WhoAmI если коммит
# похож на исправление бага.
#
# Установка: ln -sf ../../tools/post-commit-hook.sh .git/hooks/post-commit
#

COMMIT_MSG=$(git log -1 --format=%B HEAD)
PROTOCOL_FILE="DOIT/octopus/protocol.md"
WHOAMI_DIR="$HOME/Workplace/01-Business/01-SWDev/00-WhoAmI"

# English: целые слова (grep -iw) — нет проблемы словоизменения
KEYWORDS_IW=(
    'fix'
    'bug'
    'race'
    'assert'
    'crash'
    'leak'
    'overflow'
    'deadlock'
    'use-after-free'
    'double-free'
    'corruption'
    'segfault'
)

# Russian: стемы (grep -i без -w) — падежи/роды ломают whole-word match
KEYWORDS_I=(
    'исправ'
    'решен'
    'ошиб'
    'гонк'
    'паден'
    'утечк'
    'баг'
    'проблем'
)

_have_keyword() {
    for kw in "${KEYWORDS_IW[@]}"; do
        if echo "$COMMIT_MSG" | grep -qiw "$kw"; then
            return 0
        fi
    done
    for kw in "${KEYWORDS_I[@]}"; do
        if echo "$COMMIT_MSG" | grep -qi "$kw"; then
            return 0
        fi
    done
    return 1
}

if _have_keyword; then
    YELLOW='\033[1;33m'
    RESET='\033[0m'
    BOX_WIDTH=61

    LINE1="Commit looks like a bugfix."
    LINE2="Add it to ${PROTOCOL_FILE} in WhoAmI"
    LINE3="with who did what for contribution tracking."

    _pad() { printf "%-*s" $((BOX_WIDTH - ${#1})) ""; }

    echo ""
    echo -e "${YELLOW}┌$(printf '─%.0s' $(seq 1 $BOX_WIDTH))┐${RESET}"
    echo -e "${YELLOW}│ ${LINE1}$(_pad "$LINE1")│${RESET}"
    echo -e "${YELLOW}│ ${LINE2}$(_pad "$LINE2")│${RESET}"
    echo -e "${YELLOW}│ ${LINE3}$(_pad "$LINE3")│${RESET}"
    echo -e "${YELLOW}└$(printf '─%.0s' $(seq 1 $BOX_WIDTH))┘${RESET}"
    echo ""
fi
