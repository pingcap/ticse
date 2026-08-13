#!/bin/bash
# Common helpers shared by the docker-random case scripts
# (all.sh, tidb.sh, cdc.sh, replication.sh, upgrade.sh).
#
# This file is meant to be sourced, not executed. It does not enable or
# disable any shell options so callers keep full control of `set -e` etc.

# Default number of attempts for `git_pull_retry`.
GIT_PULL_RETRY_MAX=${GIT_PULL_RETRY_MAX:-10}
# Base seconds to sleep between attempts; doubled each retry (exponential
# backoff), capped at 60s.
GIT_PULL_RETRY_BASE_INTERVAL=${GIT_PULL_RETRY_BASE_INTERVAL:-5}

# Run `git pull` with retry, intended to absorb transient failures
# (DNS hiccups, short-lived disk pressure, proxy "no healthy upstream",
# index-pack write errors, ...).
#
# Behavior:
#   - Makes GIT_PULL_RETRY_MAX attempts in total (default 10).
#   - Sleeps with exponential backoff between attempts.
#   - On success, returns 0.
#   - If every attempt fails, prints a warning to stderr and returns 1 so
#     the caller can skip downstream steps that depend on a fresh pull
#     (e.g. `git merge`). When invoked from an `if` condition the non-zero
#     status does NOT trigger `set -e`, so the calling script still continues
#     with the current local checkout instead of aborting the whole run.
#
# Globals read (overridable via environment):
#   GIT_PULL_RETRY_MAX           - total number of attempts (default 10)
#   GIT_PULL_RETRY_BASE_INTERVAL - initial sleep seconds (default 5)
git_pull_retry() {
	local max="${GIT_PULL_RETRY_MAX}"
	local interval="${GIT_PULL_RETRY_BASE_INTERVAL}"
	local attempt=1

	while [ "$attempt" -le "$max" ]; do
		if git pull; then
			return 0
		fi
		if [ "$attempt" -lt "$max" ]; then
			echo "[git_pull_retry] attempt $attempt/$max failed; retrying in ${interval}s..." >&2
			sleep "$interval"
			# Exponential backoff, capped at one minute between attempts.
			if [ "$interval" -lt 60 ]; then
				interval=$((interval * 2))
				if [ "$interval" -gt 60 ]; then
					interval=60
				fi
			fi
		fi
		attempt=$((attempt + 1))
	done

	echo "[git_pull_retry] WARNING: git pull failed $max times; continuing with the current checkout." >&2
	return 1
}
