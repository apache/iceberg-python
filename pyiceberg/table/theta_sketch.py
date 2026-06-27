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

from dataclasses import dataclass
from typing import TYPE_CHECKING

from pyiceberg.exceptions import NotInstalledError
from pyiceberg.table.puffin import PuffinBlobMetadata, PuffinFile

if TYPE_CHECKING:
    from datasketches import compact_theta_sketch

BLOB_TYPE_APACHE_DATASKETCHES_THETA_V1 = "apache-datasketches-theta-v1"


@dataclass(frozen=True)
class ThetaSketch:
    """Theta sketch of a single column, read from a Puffin blob."""

    field_id: int
    sketch: compact_theta_sketch

    def get_estimate(self) -> float:
        """Return the estimated number of distinct values."""
        return self.sketch.get_estimate()

    def get_lower_bound(self, num_std_devs: int = 1) -> float:
        """Return the lower bound of the estimate at the given number of standard deviations."""
        return self.sketch.get_lower_bound(num_std_devs)

    def get_upper_bound(self, num_std_devs: int = 1) -> float:
        """Return the upper bound of the estimate at the given number of standard deviations."""
        return self.sketch.get_upper_bound(num_std_devs)

    def is_empty(self) -> bool:
        """Return whether the sketch has seen no values."""
        return self.sketch.is_empty()

    def is_estimation_mode(self) -> bool:
        """Return whether the estimate is approximate rather than exact."""
        return self.sketch.is_estimation_mode()


def _theta_sketch_from_blob(blob: PuffinBlobMetadata, payload: bytes) -> ThetaSketch:
    try:
        from datasketches import compact_theta_sketch
    except ImportError as exc:
        raise NotInstalledError("Theta sketch support not installed: pip install 'pyiceberg[datasketches]'") from exc

    if len(blob.fields) != 1:
        raise ValueError(f"Theta sketch blob must reference exactly one field, got: {blob.fields}")
    return ThetaSketch(field_id=blob.fields[0], sketch=compact_theta_sketch.deserialize(payload))


def theta_sketches_from_puffin_file(puffin_file: PuffinFile) -> list[ThetaSketch]:
    """Read all Theta sketch blobs from a Puffin file.

    Args:
        puffin_file: The Puffin file to read.

    Returns:
        One sketch per `apache-datasketches-theta-v1` blob, in footer order.

    Raises:
        NotInstalledError: If the `datasketches` extra is not installed.
        ValueError: If a blob does not reference exactly one field.
    """
    return [
        _theta_sketch_from_blob(blob, puffin_file.get_blob_payload(blob))
        for blob in puffin_file.footer.blobs
        if blob.type == BLOB_TYPE_APACHE_DATASKETCHES_THETA_V1
    ]
