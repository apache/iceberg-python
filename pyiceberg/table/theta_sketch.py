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

from typing import TYPE_CHECKING

from pyiceberg.exceptions import NotInstalledError
from pyiceberg.table.puffin import PuffinBlobMetadata, PuffinFile

if TYPE_CHECKING:
    from datasketches import compact_theta_sketch  # ty: ignore[missing-module-member]

BLOB_TYPE_APACHE_DATASKETCHES_THETA_V1 = "apache-datasketches-theta-v1"


def _theta_sketch_from_blob(blob: PuffinBlobMetadata, payload: bytes) -> compact_theta_sketch:
    try:
        from datasketches import compact_theta_sketch  # ty: ignore[missing-module-member]
    except ImportError as exc:
        raise NotInstalledError("Theta sketch support not installed: pip install 'pyiceberg[datasketches]'") from exc

    try:
        return compact_theta_sketch.deserialize(payload)
    except IndexError as exc:
        raise ValueError(f"Invalid Theta sketch payload for fields {blob.fields}: {exc}") from exc


def theta_sketches_from_puffin_file(puffin_file: PuffinFile) -> dict[int, compact_theta_sketch]:
    """Read all Theta sketch blobs from a Puffin file.

    Args:
        puffin_file: The Puffin file to read.

    Returns:
        The sketch of each single-field `apache-datasketches-theta-v1` blob, keyed by field ID.
        Blobs referencing multiple fields are skipped.

    Raises:
        NotInstalledError: If the `datasketches` extra is not installed.
        ValueError: If a payload is truncated or malformed, or two blobs reference the same field.
    """
    sketches: dict[int, compact_theta_sketch] = {}
    for blob in puffin_file.footer.blobs:
        if blob.type != BLOB_TYPE_APACHE_DATASKETCHES_THETA_V1 or len(blob.fields) != 1:
            continue
        sketch = _theta_sketch_from_blob(blob, puffin_file.get_blob_payload(blob))
        field_id = blob.fields[0]
        if field_id in sketches:
            raise ValueError(f"Multiple Theta sketch blobs for field: {field_id}")
        sketches[field_id] = sketch
    return sketches
