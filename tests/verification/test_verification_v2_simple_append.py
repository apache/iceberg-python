# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import json
import os
from datetime import datetime
from pathlib import Path, PurePosixPath
from urllib.parse import urlparse

import pytest

from pyiceberg.io.pyarrow import PyArrowFile, PyArrowFileIO
from pyiceberg.table import StaticTable

pytestmark = pytest.mark.skipif("ICEBERG_VERIFICATION_DIR" not in os.environ, reason="ICEBERG_VERIFICATION_DIR is not set")


class _ReferenceTableFileIO(PyArrowFileIO):
    def __init__(self, fixture_dir: Path, table_location: str) -> None:
        super().__init__()
        self.fixture_dir = fixture_dir
        self.table_path = PurePosixPath(urlparse(table_location).path)

    def new_input(self, location: str) -> PyArrowFile:
        # Resolve the fixture's absolute URIs relative to the checked-out reference table.
        relative_path = PurePosixPath(urlparse(location).path).relative_to(self.table_path)
        return super().new_input(str(self.fixture_dir.joinpath(*relative_path.parts)))


def test_v2_simple_append_parquet_data() -> None:
    fixture_dir = Path(os.environ["ICEBERG_VERIFICATION_DIR"]) / "reference-tables" / "v2" / "simple-append-parquet-data"
    table = StaticTable.from_metadata(str(fixture_dir / "metadata" / "v3.metadata.json"))
    table.io = _ReferenceTableFileIO(fixture_dir, table.location())
    snapshots = json.loads((fixture_dir / "expected" / "scan.json").read_text(encoding="utf-8"))["snapshots"]

    assert {int(snapshot["snapshot-id"]) for snapshot in snapshots} == {snapshot.snapshot_id for snapshot in table.snapshots()}
    for snapshot in snapshots:
        snapshot_id = int(snapshot["snapshot-id"])
        expected_rows = [
            {"id": int(row["1"]), "data": row["2"], "event_ts": datetime.fromisoformat(row["3"])} for row in snapshot["rows"]
        ]
        actual_rows = table.scan(snapshot_id=snapshot_id).to_arrow().sort_by("id").to_pylist()
        assert actual_rows == sorted(expected_rows, key=lambda row: row["id"]), f"Snapshot {snapshot_id}"
