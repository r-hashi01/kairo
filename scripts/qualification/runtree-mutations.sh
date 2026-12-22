#!/usr/bin/env bash
# The faults the ADR 0103 reviews found, put back one at a time into the
# engine and checked against RunTree's traces and random sequences: see
# mutations.sh.
#
#   runtree-mutations.sh [name ...]   (default: every patch)
exec "$(dirname "$0")/mutations.sh" runtree "$@"
