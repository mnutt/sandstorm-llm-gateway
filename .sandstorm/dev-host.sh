#!/usr/bin/env bash
set -euo pipefail

# Run against a host Sandstorm installation; the spktool VM setup is independent.
# Usage: .sandstorm/dev-host.sh [additional spk dev options]
# Override SANDSTORM_HOME if the server is installed somewhere else.
cd "$(dirname "${BASH_SOURCE[0]}")/.."
server="${SANDSTORM_HOME:-/opt/sandstorm}"
definition=.sandstorm/sandstorm-pkgdef-host.capnp

command -v capnp >/dev/null
command -v spk >/dev/null
test -x "$server/latest/bin/sandstorm-http-bridge"

# Generate shared metadata rather than maintaining a second manifest.
temporary=$(mktemp .sandstorm/host-pkgdef.XXXXXX)
trap 'rm -f "$temporary"' EXIT
{
  printf '@0xbecab8a04ebad5af;\nusing Spk = import "/sandstorm/package.capnp";\n'
  printf 'using Original = import "sandstorm-pkgdef.capnp";\n'
  printf 'const pkgdef :Spk.PackageDefinition = (\n'
  printf '  bridgeConfig = Original.bridgeConfig,\n'
  for field in id manifest alwaysInclude; do
    printf '  %s = ' "$field"
    capnp eval -I "$server/latest/usr/include" \
      .sandstorm/sandstorm-pkgdef.capnp "pkgdef.$field"
    printf ',\n'
  done
  # JSON quoting also produces a valid Cap'n Proto text literal.
  bridge_path=$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' \
    "$server/latest/bin/sandstorm-http-bridge")
  cat <<EOF
  fileList = "sandstorm-files-host.list",
  sourceMap = (searchPath = [
    (packagePath = "opt/app", sourcePath = "..",
     hidePaths = [".git", ".aws", ".agents", ".codex"]),
    (packagePath = "sandstorm-http-bridge", sourcePath = $bridge_path),
    (sourcePath = "/",
     hidePaths = ["home", "proc", "sys", "etc/passwd", "etc/hosts",
                  "etc/host.conf", "etc/nsswitch.conf", "etc/resolv.conf"])
  ])
);
EOF
} > "$temporary"
capnp eval -I "$server/latest/usr/include" "$temporary" pkgdef >/dev/null
mv "$temporary" "$definition"

cargo build --release
exec spk dev -s "$server" -p "$definition:pkgdef" "$@"
