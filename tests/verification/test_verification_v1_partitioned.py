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
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from urllib.parse import urlparse

import pytest

from pyiceberg.expressions import And, EqualTo, GreaterThanOrEqual, LessThan
from pyiceberg.io.pyarrow import PyArrowFile, PyArrowFileIO
from pyiceberg.table import StaticTable

pytestmark = pytest.mark.skipif("ICEBERG_VERIFICATION_DIR" not in os.environ, reason="ICEBERG_VERIFICATION_DIR is not set")


class _ReferenceTableFileIO(PyArrowFileIO):
    def __init__(self, fixture_dir: Path, table_location: str) -> None:
        super().__init__()
        self.fixture_dir = fixture_dir
        self.table_path = PurePosixPath(urlparse(table_location).path)

    def new_input(self, location: str) -> PyArrowFile:
        # Resolve the fixture's absolute paths inside the pinned checkout.
        relative_path = PurePosixPath(urlparse(location).path).relative_to(self.table_path)
        return super().new_input(str(self.fixture_dir.joinpath(*relative_path.parts)))


def test_v1_partitioned_parquet_data() -> None:
    fixture_dir = Path(os.environ["ICEBERG_VERIFICATION_DIR"]) / "reference-tables" / "v1" / "partitioned-parquet-data"
    table = StaticTable.from_metadata(str(fixture_dir / "metadata" / "v3.metadata.json"))
    table.io = _ReferenceTableFileIO(fixture_dir, table.location())
    snapshots = json.loads((fixture_dir / "expected" / "scan.json").read_text(encoding="utf-8"))["snapshots"]

    day_start = datetime(2026, 1, 2, tzinfo=UTC)
    day_end = datetime(2026, 1, 3, tzinfo=UTC)
    category_filter = EqualTo("category", "books")
    day_filter = And(GreaterThanOrEqual("event_ts", day_start.isoformat()), LessThan("event_ts", day_end.isoformat()))

    assert {int(snapshot["snapshot-id"]) for snapshot in snapshots} == {snapshot.snapshot_id for snapshot in table.snapshots()}
    for snapshot in snapshots:
        snapshot_id = int(snapshot["snapshot-id"])
        expected_rows = sorted(
            [
                {"id": int(row["1"]), "category": row["2"], "event_ts": datetime.fromisoformat(row["3"])}
                for row in snapshot["rows"]
            ],
            key=lambda row: row["id"],
        )
        assert table.scan(snapshot_id=snapshot_id).to_arrow().sort_by("id").to_pylist() == expected_rows, (
            f"Snapshot {snapshot_id}"
        )

        books = [row for row in expected_rows if row["category"] == "books"]
        day = [row for row in expected_rows if day_start <= row["event_ts"] < day_end]
        for row_filter, expected_matches in ((category_filter, books), (day_filter, day)):
            scan = table.scan(snapshot_id=snapshot_id, row_filter=row_filter)
            context = f"Snapshot {snapshot_id}, filter {row_filter}"
            assert len(list(scan.plan_files())) == (1 if expected_matches else 0), context
            assert scan.to_arrow().sort_by("id").to_pylist() == expected_matches, context
