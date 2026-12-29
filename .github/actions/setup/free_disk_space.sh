#!/bin/bash

# Quickly reclaim ~20GB of disk space on GitHub Actions ubuntu-latest runners
# without spending ~60s running apt-get remove.
set -euo pipefail

sudo rm -rf \
  /usr/share/dotnet \
  /usr/local/lib/android \
  /opt/ghc \
  /opt/hostedtoolcache/CodeQL
df -h
