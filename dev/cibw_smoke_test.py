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
"""Smoke test for the wheel test environment, without the dev dependency group.

Run from a cibuildwheel test environment for CPython versions that the locked
dev group cannot install on yet.
"""

import tempfile
from pathlib import Path

import pyiceberg.avro.decoder_fast  # noqa: F401
from pyiceberg.avro.file import AvroFile, AvroOutputFile
from pyiceberg.io.fsspec import FsspecFileIO
from pyiceberg.schema import Schema
from pyiceberg.typedef import Record
from pyiceberg.types import LongType, NestedField, StringType

schema = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=True),
    NestedField(field_id=2, name="data", field_type=StringType(), required=True),
    schema_id=1,
)
records = [Record(index, f"value-{index}") for index in range(16)]

with tempfile.TemporaryDirectory() as tmpdir:
    avro_file = str(Path(tmpdir) / "zstd.avro")
    io = FsspecFileIO({})

    with AvroOutputFile[Record](io.new_output(avro_file), schema, "zstd", metadata={"avro.codec": "zstd"}) as output:
        output.write_block(records)

    with AvroFile[Record](io.new_input(avro_file), schema, {-1: Record}) as reader:
        assert list(reader) == records
