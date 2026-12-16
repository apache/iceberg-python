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
from pyiceberg.conversions import to_bytes
from pyiceberg.types import StringType
from pyiceberg.utils.truncate import truncate_upper_bound_binary_string, truncate_upper_bound_text_string


def test_upper_bound_string_truncation() -> None:
    assert truncate_upper_bound_text_string("aaaa", 2) == "ab"
    assert truncate_upper_bound_text_string("".join([chr(0x10FFFF), chr(0x10FFFF), chr(0x0)]), 2) is None


def test_upper_bound_binary_truncation() -> None:
    assert truncate_upper_bound_binary_string(b"\x01\x02\x03", 2) == b"\x01\x03"
    assert truncate_upper_bound_binary_string(b"\xff\xff\x00", 2) is None


def test_upper_bound_string_truncation_increments_whole_code_point() -> None:
    # U+1F7FF is a single code point; the increment must advance it as a whole to U+1F800,
    # mirroring Java's truncateStringUpperBoundIncrementsSurrogatePair
    value = "ab" + chr(0x1F7FF) + "x"
    assert truncate_upper_bound_text_string(value, 3) == "ab" + chr(0x1F800)


def test_upper_bound_string_truncation_skips_lone_surrogate_range() -> None:
    # the successor of U+D7FF is the lone surrogate U+D800, which is not a Unicode scalar
    # value and cannot be encoded as UTF-8; the next scalar, U+E000, is the tightest bound
    value = "ab" + chr(0xD7FF) + "x"
    bound = truncate_upper_bound_text_string(value, 3)
    assert bound == "ab" + chr(0xE000)
    # the bound must survive the manifest serialization path that crashed
    to_bytes(StringType(), bound)


def test_upper_bound_string_truncation_walks_back_past_max_code_point() -> None:
    # the last code point has no successor (U+10FFFF), so the previous position is
    # incremented and the code points after it are dropped, like Java's setLength
    value = chr(0xD7FF) + chr(0x10FFFF) + "x"
    assert truncate_upper_bound_text_string(value, 2) == chr(0xE000)


def test_upper_bound_binary_truncation_walks_back_past_max_byte() -> None:
    # trailing 0xFF bytes overflow when incremented, so the preceding byte is incremented
    # and the bytes after it are dropped, like Java's BinaryUtil.truncateBinaryMax
    assert truncate_upper_bound_binary_string(b"\x01\xff\x02", 2) == b"\x02"
    assert truncate_upper_bound_binary_string(b"\x01\x02\xff\xff\x00", 4) == b"\x01\x03"
    assert truncate_upper_bound_binary_string(b"\xff\x01\xff\x00", 3) == b"\xff\x02"
    assert truncate_upper_bound_binary_string(b"\xfe\xff\x00", 2) == b"\xff"


def test_upper_bound_binary_truncation_boundary_lengths() -> None:
    assert truncate_upper_bound_binary_string(b"\x01\x02", 2) == b"\x01\x02"
    assert truncate_upper_bound_binary_string(b"\x01\x02", 5) == b"\x01\x02"
    assert truncate_upper_bound_binary_string(b"\x01\x02", None) == b"\x01\x02"
    assert truncate_upper_bound_binary_string(b"", 2) == b""
    assert truncate_upper_bound_binary_string(b"\x01\x02", 0) is None
