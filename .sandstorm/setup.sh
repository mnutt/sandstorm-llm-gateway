#!/bin/bash

# When you change this file, you must take manual action. Read this doc:
# - https://docs.sandstorm.io/en/latest/vagrant-spk/customizing/#setupsh

set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
export RUSTUP_HOME=/opt/rustup
export CARGO_HOME=/opt/cargo
export PATH="$CARGO_HOME/bin:$PATH"

apt-get update
apt-get install -qq \
  build-essential \
  capnproto \
  libcapnp-dev \
  curl \
  git-core \
  pkg-config

if [ ! -x "$CARGO_HOME/bin/cargo" ]; then
  curl https://sh.rustup.rs -sSf | sh -s -- -y --profile minimal --default-toolchain stable
fi

chmod -R a+rwX "$RUSTUP_HOME" "$CARGO_HOME"

exit 0
