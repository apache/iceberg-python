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
from __future__ import annotations

import logging
import uuid
from typing import TYPE_CHECKING

from pyiceberg.table.statistics import StatisticsFile
from pyiceberg.types import PrimitiveType

logger = logging.getLogger(__name__)


if TYPE_CHECKING:
    import pyarrow as pa

    from pyiceberg.table import Table
    from pyiceberg.table.theta_sketch import ThetaSketchBuilder
    from pyiceberg.table.update.snapshot import ExpireSnapshots


class MaintenanceTable:
    tbl: Table

    def __init__(self, tbl: Table) -> None:
        self.tbl = tbl

    def compute_table_stats(self, snapshot_id: int | None = None, columns: list[str] | None = None) -> StatisticsFile | None:
        """Compute NDV statistics of a snapshot, write them to a Puffin file and register the file in the table metadata.

        Each column gets an `apache-datasketches-theta-v1` blob whose `ndv` property holds the estimated
        number of distinct values.

        Args:
            snapshot_id: The ID of the snapshot to compute the statistics for. Defaults to the current snapshot.
            columns: The columns to compute the statistics for. Defaults to all top-level primitive columns.

        Returns:
            The registered statistics file, or None if the table has no snapshot.

        Raises:
            ValueError: If the snapshot does not exist, no columns are selected, or a column is missing or not primitive.
            ImportError: If no Zstandard backend is installed.
        """
        import pyarrow as pa

        from pyiceberg.table.puffin import PuffinBlob, PuffinBlobMetadata, PuffinWriter
        from pyiceberg.table.snapshots import INITIAL_SEQUENCE_NUMBER
        from pyiceberg.table.statistics import BlobMetadata
        from pyiceberg.table.theta_sketch import BLOB_TYPE_APACHE_DATASKETCHES_THETA_V1, NDV_PROPERTY, ThetaSketchBuilder
        from pyiceberg.utils import _zstd

        if snapshot_id is None:
            if (current_snapshot := self.tbl.current_snapshot()) is None:
                return None
            snapshot_id = current_snapshot.snapshot_id

        if (snapshot := self.tbl.snapshot_by_id(snapshot_id)) is None:
            raise ValueError(f"Snapshot not found: {snapshot_id}")

        schema = self.tbl.schemas()[snapshot.schema_id] if snapshot.schema_id is not None else self.tbl.schema()
        if columns is None:
            columns = [field.name for field in schema.fields if field.field_type.is_primitive]
            if not columns:
                raise ValueError("No columns found to compute stats")
        elif not columns:
            raise ValueError("Columns cannot be empty")
        else:
            columns = list(dict.fromkeys(columns))

        column_types: list[tuple[str, int, PrimitiveType]] = []
        for column in columns:
            try:
                field = schema.find_field(column)
            except ValueError as exc:
                raise ValueError(f"Can't find column {column} in {schema}") from exc
            if not isinstance(field.field_type, PrimitiveType):
                raise ValueError(f"Can't compute stats on non-primitive type column: {column} ({field.field_type})")
            try:
                schema.accessor_for_field(field.field_id)
            except ValueError as exc:
                raise ValueError(f"Can't compute stats on column nested in a list or map: {column}") from exc
            column_types.append((column, field.field_id, field.field_type))

        sketches = {field_id: ThetaSketchBuilder() for _, field_id, _ in column_types}
        scan = self.tbl.scan(snapshot_id=snapshot_id, selected_fields=tuple(columns))
        for batch in scan.to_arrow_batch_reader():
            # Struct children become columns named by their dotted path
            flattened = pa.Table.from_batches([batch]).flatten()
            while any(pa.types.is_struct(arrow_field.type) for arrow_field in flattened.schema):
                flattened = flattened.flatten()
            for column, field_id, field_type in column_types:
                _update_sketch(sketches[field_id], field_type, flattened.column(column))

        blobs = [
            PuffinBlob(
                metadata=PuffinBlobMetadata(
                    type=BLOB_TYPE_APACHE_DATASKETCHES_THETA_V1,
                    fields=[field_id],
                    snapshot_id=snapshot.snapshot_id,
                    sequence_number=snapshot.sequence_number or INITIAL_SEQUENCE_NUMBER,
                    offset=0,
                    length=0,
                    compression_codec="zstd",
                    properties={NDV_PROPERTY: str(int(sketch.estimate()))},
                ),
                payload=_zstd.compress(sketch.serialize()),
            )
            for field_id, sketch in sketches.items()
        ]

        path = f"{self.tbl.location_provider().metadata_path}/{snapshot_id}-{uuid.uuid4()}.stats"
        with PuffinWriter(self.tbl.io.new_output(path)) as writer:
            for blob in blobs:
                writer.add_blob(blob)
        assert writer.file_size is not None and writer.footer_size is not None

        statistics_file = StatisticsFile(
            snapshot_id=snapshot_id,
            statistics_path=path,
            file_size_in_bytes=writer.file_size,
            file_footer_size_in_bytes=writer.footer_size,
            blob_metadata=[
                BlobMetadata(
                    type=BLOB_TYPE_APACHE_DATASKETCHES_THETA_V1,
                    snapshot_id=blob.snapshot_id,
                    sequence_number=blob.sequence_number,
                    fields=blob.fields,
                    properties=blob.properties,
                )
                for blob in writer.written_blobs_metadata
            ],
        )
        self.tbl.update_statistics().set_statistics(statistics_file).commit()
        return statistics_file

    def expire_snapshots(self) -> ExpireSnapshots:
        """Return an ExpireSnapshots builder for snapshot expiration operations.

        Returns:
            ExpireSnapshots builder for configuring and executing snapshot expiration.
        """
        from pyiceberg.table import Transaction
        from pyiceberg.table.update.snapshot import ExpireSnapshots

        return ExpireSnapshots(transaction=Transaction(self.tbl, autocommit=True))


def _update_sketch(sketch: ThetaSketchBuilder, field_type: PrimitiveType, values: pa.ChunkedArray) -> None:
    import pyarrow as pa

    from pyiceberg.conversions import to_bytes

    # Temporal values are serialized from their integer representation to keep nanosecond precision
    if pa.types.is_date32(values.type):
        values = values.cast(pa.int32())
    elif pa.types.is_temporal(values.type):
        values = values.cast(pa.int64())

    for value in values.to_pylist():
        if value is not None and (serialized := to_bytes(field_type, value)) is not None:
            sketch.update(serialized)
