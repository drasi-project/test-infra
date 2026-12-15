# Copyright 2026 The Drasi Authors.
# Licensed under the Apache License, Version 2.0.

import os
from pathlib import Path
import subprocess
import tempfile
import tomllib
import unittest


class CorePatchTests(unittest.TestCase):
    def rewrite(self, dependencies):
        runner = Path(__file__).with_name("run_dynamic.sh").read_text()
        function = "relax_server_core_requirements() {" + runner.split(
            "relax_server_core_requirements() {", 1
        )[1].split("\n}\n", 1)[0] + "\n}\n"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "Cargo.toml"
            path.write_text('[package]\nname = "server-fixture"\nversion = "0.1.0"\n' + dependencies)
            result = subprocess.run(
                ["bash", "-c", "set -euo pipefail\n"
                 "CORE_DIRECT_CRATES=(drasi-lib)\nCORE_PATCH_CRATES=(drasi-lib)\n"
                 + function + "\nrelax_server_core_requirements\n"
                 'printf "direct=%s\\n" "${CORE_DIRECT_CRATES[*]}"\n'
                 'printf "patch=%s\\n" "${CORE_PATCH_CRATES[*]}"\n'],
                env={**os.environ, "SRC_BUILD_DIR": directory},
                text=True, capture_output=True, check=True,
            )
            return tomllib.loads(path.read_text()), result.stdout

    def test_sibling_paths_become_patched_requirements_with_features_preserved(self):
        manifest, output = self.rewrite('''
[dependencies]
drasi-lib = { path = "../drasi-core/lib", features = ["otel-context"] }
serde = { version = "1", features = ["derive"] }
[dev-dependencies]
drasi-continuous-model-query = { path = "../drasi-core/components/continuous-models/query" }
[target.'cfg(unix)'.dependencies]
drasi-state-store-rocksdb = { version = "0.6.4", path = "../drasi-core/components/state-stores/rocksdb" }
''')
        self.assertEqual(manifest["dependencies"]["drasi-lib"], {
            "version": "*", "features": ["otel-context"],
        })
        self.assertEqual(manifest["dependencies"]["serde"]["version"], "1")
        self.assertEqual(manifest["dev-dependencies"]["drasi-continuous-model-query"], {
            "version": "*",
        })
        self.assertEqual(manifest["target"]["cfg(unix)"]["dependencies"]["drasi-state-store-rocksdb"], {
            "version": "*",
        })
        for line in output.splitlines():
            if line.startswith(("direct=", "patch=")):
                self.assertIn("drasi-continuous-model-query", line)
                self.assertIn("drasi-state-store-rocksdb", line)

    def test_versioned_requirements_still_resolve_through_the_core_patch(self):
        manifest, _ = self.rewrite('[dependencies]\ndrasi-lib = "0.11.3"\n')
        self.assertEqual(manifest["dependencies"]["drasi-lib"], "*")


if __name__ == "__main__":
    unittest.main()
