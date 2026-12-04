#!/usr/bin/env bash
# release_ref_guard.sh — first step of the Release workflow.
#
# A Release run publishes only from a pushed v* tag. A manual dispatch is the
# rehearsal (TestPyPI / cargo publish --dry-run) and must run from a branch:
# a dispatch on a tag ref runs the workflow file of that tag, with the tag's
# publish conditions true, so it is refused here before anything is built.
#
# Usage: release_ref_guard.sh              (reads GITHUB_EVENT_NAME, GITHUB_REF)
#        release_ref_guard.sh --self-test
set -uo pipefail

guard() {   # guard EVENT REF -> 0 allow, 1 refuse
    local event="$1" ref="$2"
    case "$event:$ref" in
        workflow_dispatch:refs/tags/*)
            echo "::error::Release dispatched on $ref. A dispatch is the rehearsal and runs from a branch (main); only a pushed v* tag publishes. Nothing was built or uploaded."
            return 1 ;;
        push:refs/tags/v*|workflow_dispatch:refs/heads/*)
            echo "release guard: $event on $ref — allowed"
            return 0 ;;
        *)
            echo "::error::Release run for $event on $ref: expected a pushed v* tag or a dispatch from a branch."
            return 1 ;;
    esac
}

if [ "${1:-}" = "--self-test" ]; then
    fails=0
    check() {   # check WANT EVENT REF
        guard "$2" "$3" > /dev/null; local got=$?
        if [ "$got" -eq "$1" ]; then echo "  ok   $2 $3 -> $got"
        else echo "  FAIL $2 $3 -> $got, want $1"; fails=$((fails+1)); fi
    }
    check 1 workflow_dispatch refs/tags/v0.2.1
    check 1 workflow_dispatch refs/tags/other
    check 0 workflow_dispatch refs/heads/main
    check 0 push              refs/tags/v0.2.2
    check 1 push              refs/heads/main
    check 1 push              refs/tags/x1
    [ "$fails" -eq 0 ] && echo "PASS: release guard self-test (6 cases)" && exit 0
    echo "FAIL: release guard self-test ($fails case(s))"; exit 1
fi

guard "${GITHUB_EVENT_NAME:?}" "${GITHUB_REF:?}"
