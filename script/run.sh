#!/bin/sh
set -e # Exit on failure

exec $(dirname "$0")/build/kafka "$@"
