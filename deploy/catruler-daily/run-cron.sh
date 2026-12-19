#!/bin/sh
set -eu
umask 077

# The local operator may explicitly opt into one date; no automatic enablement.
case "$#" in
    0) ;;
    2) [ "$1" = --owner-confirmed-workers-free ] || exit 2 ;;
    *) exit 2 ;;
esac

# Cron supplies ticks in the host's time zone; only Moscow time decides a slot.
case "$(TZ=Europe/Moscow date +%H:%M)" in
    12:00|16:00|20:00) ;;
    *) exit 0 ;;
esac
repo=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$repo"
exec timeout -k 15s 15m "$repo/.venv/bin/python" -m tools.vk_daily "$@"
