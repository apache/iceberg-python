#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.


def truncate_upper_bound_text_string(value: str, trunc_length: int | None) -> str | None:
    result = value[:trunc_length]
    if result != value:
        chars = [*result]

        for i in range(-1, -len(result) - 1, -1):
            to_inc = ord(chars[i])
            if to_inc == 0x10FFFF:
                # no code point above this exists, try incrementing the previous one
                continue
            if to_inc == 0xD7FF:
                # the successor is the lone surrogate U+D800, which is not a Unicode scalar
                # value; the next scalar is U+E000, like Java's UnicodeUtil
                chars[i] = "\ue000"
            else:
                chars[i] = chr(to_inc + 1)
            # drop the code points after the incremented position, like Java's setLength
            return "".join(chars[: len(chars) + i + 1])
        return None  # didn't find a valid upper bound
    return result


def truncate_upper_bound_binary_string(value: bytes, trunc_length: int | None) -> bytes | None:
    result = value[:trunc_length]
    if result != value:
        _bytes = bytearray(result)
        for i in range(len(_bytes) - 1, -1, -1):
            if _bytes[i] < 255:
                _bytes[i] += 1
                # drop the bytes after the incremented position, like Java's BinaryUtil.truncateBinaryMax
                return bytes(_bytes[: i + 1])
        return None

    return result
