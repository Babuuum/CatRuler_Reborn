#!/usr/bin/env bash
# Sourced only by the owning disposable fixture harness. No command field crosses its pipes.
f6_owner_snapshot() {
  local expected_cid=$1 expected_image=$2 raw cid image state oom restarts pid started exits label extra
  raw=$(timeout --kill-after=.5 1 "${pod[@]}" container inspect "$expected_cid" --format \
    '{{.Id}} {{.Image}} {{.State.Status}} {{.State.OOMKilled}} {{.RestartCount}} {{.State.Pid}} {{.State.StartedAt.UnixNano}} {{.State.ExitCode}} {{index .Config.Labels "io.catruler.test"}}' 2>/dev/null) || return 1
  [[ "$raw" != *$'\n'* ]] || return 1
  read -r cid image state oom restarts pid started exits label extra <<< "$raw"
  [[ "$cid" == "$expected_cid" && "${image#sha256:}" == "${expected_image#sha256:}" &&
      "$state" == running && "$oom" == false && "$restarts" == 0 &&
      "$pid" =~ ^[1-9][0-9]{0,9}$ && "$started" =~ ^[1-9][0-9]{0,18}$ &&
      "$exits" == 0 && "$label" == vk-durable && -z "$extra" ]] || return 1
  printf '%s\n' "$raw"
}

f6_owned_pg_stamp() {
  local cid=$1 expected_marker=$2 raw started ver current session name marker extra
  raw=$(timeout --kill-after=.5 1 "${pod[@]}" exec "$cid" psql -X -w -At -v ON_ERROR_STOP=1 \
    -U vk_owner -d vk_test -c "SELECT pg_postmaster_start_time(), current_setting('server_version_num'), current_user, session_user, current_database(), shobj_description(d.oid, 'pg_database') FROM pg_database d WHERE d.datname=current_database()" 2>/dev/null) || return 1
  [[ "$raw" != *$'\n'* ]] || return 1
  IFS='|' read -r started ver current session name marker extra <<< "$raw"
  [[ "$started" =~ ^[0-9:\ +.-]+$ && "$ver" =~ ^16[0-9]{4}$ &&
      "$current" == vk_owner && "$session" == vk_owner && "$name" == vk_test &&
      "$marker" == "$expected_marker" && -z "$extra" ]] || return 1
  # The protected marker verifies identity but is not returned on the pipe.
  printf '%s\n' "$started"
}

f6_serve_owner_proof() {
  local owned_cid=$1 pinned_image=$2 anchor=$3 boot=$4 expected_marker=$5
  local stage nonce extra wanted
  for wanted in before after; do
    IFS=' ' read -r stage nonce extra || return 0
    [[ "$stage" == "$wanted" && "$nonce" =~ ^[a-f0-9]{32}$ && -z "$extra" ]] || return 0
    if [[ "$(f6_owner_snapshot "$owned_cid" "$pinned_image")" == "$anchor" ]] &&
       [[ "$(f6_owned_pg_stamp "$owned_cid" "$expected_marker")" == "$boot" ]] &&
       [[ "$(f6_owner_snapshot "$owned_cid" "$pinned_image")" == "$anchor" ]]; then
      printf 'ok %s\n' "$nonce"
    else
      return 0
    fi
  done
}

f6_open_proof_fds() {
  local rx=$1 tx=$2 owner=$BASHPID owned_rx owned_tx
  F6_OWNED_RX_LINK=
  F6_OWNED_TX_LINK=
  [[ "$rx" =~ ^[0-9]+$ && "$tx" =~ ^[0-9]+$ && "$rx" != "$tx" ]] || return 1
  owned_rx=$(readlink -- "/proc/$owner/fd/$rx") || return 1
  owned_tx=$(readlink -- "/proc/$owner/fd/$tx") || return 1
  [[ "$owned_rx" =~ ^pipe:\[[1-9][0-9]{0,19}\]$ &&
     "$owned_tx" =~ ^pipe:\[[1-9][0-9]{0,19}\]$ && "$owned_rx" != "$owned_tx" ]] || return 1
  # Bash marks coproc endpoint duplicates close-on-exec. Reopen only this
  # process' already-owned anonymous pipe handles, never a caller path.
  exec 8<"/proc/self/fd/$rx" 9>"/proc/self/fd/$tx" || return 1
  [[ "$(readlink -- "/proc/$owner/fd/8")" == "$owned_rx" &&
     "$(readlink -- "/proc/$owner/fd/9")" == "$owned_tx" ]] || return 1
  F6_OWNED_RX_LINK=$owned_rx
  F6_OWNED_TX_LINK=$owned_tx
}
