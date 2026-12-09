#!/usr/bin/env bash
# Copyright 2026 The Drasi Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Compares nexmark-generator with the official Java generator.
#
#   crosscheck/run.sh [EVENTS [GENERATORS...]]     (default: 1000000 1 8)
#
# Needs a JDK (javac, java), python3, curl and cargo.
#
# Downloads the upstream generator sources at the pinned commit, applies the
# three edits needed to compile them without Flink (below), builds them with
# CrossCheck.java and a NexmarkUtils stand-in, generates the same events with
# both generators, and runs compare.py. Exits non-zero on any structural
# mismatch.

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CRATE="$(cd "$HERE/.." && pwd)"
COMMIT=6b3646c3baec701f1fa74baf938d235f742e5d3c
UPSTREAM="https://raw.githubusercontent.com/nexmark/nexmark/$COMMIT/nexmark-flink/src/main/java"

EVENTS="${1:-1000000}"
shift || true
GENERATORS=("$@")
[[ ${#GENERATORS[@]} -gt 0 ]] || GENERATORS=(1 8)

# Upstream files the generator needs. NexmarkUtils isn't here: it depends on
# Flink, so java/ has a stand-in.
FILES=(
    com/github/nexmark/flink/NexmarkConfiguration.java
    com/github/nexmark/flink/generator/GeneratorConfig.java
    com/github/nexmark/flink/generator/NexmarkGenerator.java
    com/github/nexmark/flink/generator/model/AuctionGenerator.java
    com/github/nexmark/flink/generator/model/BidGenerator.java
    com/github/nexmark/flink/generator/model/LongGenerator.java
    com/github/nexmark/flink/generator/model/PersonGenerator.java
    com/github/nexmark/flink/generator/model/PriceGenerator.java
    com/github/nexmark/flink/generator/model/StringsGenerator.java
    com/github/nexmark/flink/model/Auction.java
    com/github/nexmark/flink/model/Bid.java
    com/github/nexmark/flink/model/Event.java
    com/github/nexmark/flink/model/Person.java
)

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
mkdir -p "$WORK/src" "$WORK/classes"

echo "Downloading the upstream generator at nexmark/nexmark@${COMMIT:0:7}" >&2
for f in "${FILES[@]}"; do
    mkdir -p "$WORK/src/$(dirname "$f")"
    curl -fsSL "$UPSTREAM/$f" -o "$WORK/src/$f"
done
cp -R "$HERE/java/." "$WORK/src/"

# The only edits to upstream's code; each must apply, or the script stops.
python3 - "$WORK/src/com/github/nexmark/flink" <<'EOF'
import re, sys
from pathlib import Path

root = Path(sys.argv[1])

def edit(name, *subs):
    path = root / name
    text = path.read_text()
    for pattern, replacement in subs:
        text, n = re.subn(pattern, replacement, text, flags=re.MULTILINE | re.DOTALL)
        if n == 0:
            sys.exit(f"edit not applied to {name}: {pattern}")
    path.write_text(text)

# Flink's shaded Jackson: drop the annotations, and the JSON toString.
edit("NexmarkConfiguration.java",
     (r"^import org\.apache\.flink\..*?\n", ""),
     (r"@JsonProperty\s*", ""),
     (r"public String toString\(\) \{.*?\n\t\}", 'public String toString() {\n\t\treturn "NexmarkConfiguration";\n\t}'))
# Flink's Preconditions.checkNotNull -> the JDK's Objects.requireNonNull.
edit("generator/NexmarkGenerator.java",
     (r"import static org\.apache\.flink\.util\.Preconditions\.checkNotNull;",
      "import static java.util.Objects.requireNonNull;"),
     (r"\bcheckNotNull\(", "requireNonNull("))
# javax.annotation.Nullable isn't in the JDK.
edit("model/Event.java",
     (r"^import javax\.annotation\.Nullable;\n", ""),
     (r"@Nullable\s+", ""))
EOF

echo "Compiling" >&2
find "$WORK/src" -name '*.java' > "$WORK/sources.txt"
javac -nowarn -d "$WORK/classes" @"$WORK/sources.txt"
( cd "$CRATE" && cargo build --release --quiet )

status=0
for g in "${GENERATORS[@]}"; do
    echo "Generating $EVENTS events with $g generator(s)" >&2
    "$CRATE/target/release/nexmark-generator" --events "$EVENTS" --generators "$g" > "$WORK/ours.jsonl"
    java -cp "$WORK/classes" CrossCheck "$EVENTS" "$g" > "$WORK/java.jsonl"
    echo
    echo "### $EVENTS events, $g generator(s)"
    echo
    python3 "$HERE/compare.py" "$WORK/ours.jsonl" "$WORK/java.jsonl" || status=1
done
exit "$status"
