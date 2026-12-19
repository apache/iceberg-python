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
from typing import TYPE_CHECKING

logger = logging.getLogger(__name__)


if TYPE_CHECKING:
    from pyiceberg.table import Table
    from pyiceberg.table.rewrite_table_path import RewriteTablePathResult
    from pyiceberg.table.update.snapshot import ExpireSnapshots


class MaintenanceTable:
    tbl: Table

    def __init__(self, tbl: Table) -> None:
        self.tbl = tbl

    def expire_snapshots(self) -> ExpireSnapshots:
        """Return an ExpireSnapshots builder for snapshot expiration operations.

        Returns:
            ExpireSnapshots builder for configuring and executing snapshot expiration.
        """
        from pyiceberg.table import Transaction
        from pyiceberg.table.update.snapshot import ExpireSnapshots

        return ExpireSnapshots(transaction=Transaction(self.tbl, autocommit=True))

    def rewrite_table_path(
        self,
        source_prefix: str,
        target_prefix: str,
        start_version: str | None = None,
        end_version: str | None = None,
        staging_location: str | None = None,
        create_file_list: bool = True,
    ) -> RewriteTablePathResult:
        """Rewrite the table metadata with the source prefix replaced by the target prefix, to copy the table elsewhere.

        The rewritten metadata.json, manifest list, manifest and position delete files are written to the staging
        location. Data files are not copied and the catalog is not changed. Copy each `source,target` pair of the
        file list, then register the latest metadata.json under the target prefix.

        Args:
            source_prefix: The prefix to replace.
            target_prefix: The prefix that replaces it.
            start_version: File name of a metadata.json in the metadata log, such as
                "00001-8893aa9e-f92e-4443-80e7-cfa42238a654.metadata.json". Only files added after it are rewritten.
            end_version: File name of the last metadata.json to rewrite. Defaults to the current one.
            staging_location: Where to write the rewritten files. Defaults to a new directory next to the
                current metadata.json.
            create_file_list: Whether to write the list of files to copy.

        Returns:
            RewriteTablePathResult with the staging location and the file list location.
        """
        from pyiceberg.table.rewrite_table_path import _RewriteTablePath

        return _RewriteTablePath(
            io=self.tbl.io,
            metadata=self.tbl.metadata,
            metadata_location=self.tbl.metadata_location,
            source_prefix=source_prefix,
            target_prefix=target_prefix,
            start_version=start_version,
            end_version=end_version,
            staging_location=staging_location,
            create_file_list=create_file_list,
        ).execute()
