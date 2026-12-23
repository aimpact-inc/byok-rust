#!/bin/sh
# A test puts a link to this file next to a link to the worker. A script of its own for each test
# would be a new program each time, and macOS checks those before it runs them.
exec "${0%/*}/byok-worker" 2>>"${0%/*}/stderr"
