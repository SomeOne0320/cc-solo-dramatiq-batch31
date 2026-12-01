# This file is a part of Dramatiq.
#
# Copyright (C) 2017,2018 CLEARTYPE SRL <bogdan@cleartype.io>
#
# Dramatiq is free software; you can redistribute it and/or modify it
# under the terms of the GNU Lesser General Public License as published by
# the Free Software Foundation, either version 3 of the License, or (at
# your option) any later version.
#
# Dramatiq is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE. See the GNU Lesser General Public
# License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

from __future__ import annotations

import time
from typing import Any, Optional

from ..backend import Missing, ResultBackend


class StubBackend(ResultBackend):
    """An in-memory result backend.  For use in unit tests.

    Parameters:
      namespace(str): A string with which to prefix result keys.
      encoder(Encoder): The encoder to use when storing and retrieving
        result data.  Defaults to :class:`.JSONEncoder`.
      use_namespace_prefix_keys(bool): When True, the keys used to store results
        use the format ``<namespace>:<queue>:<actor>:<message_id>`` so that the
        keys are human-readable and can be scanned or expired by namespace in the backend.
        When False (the default) the keys are MD5 hashes of the format described above,
        so the namespace is not visible in the stored keys.
    """

    supports_store_attempts = True

    results: dict[str, tuple[Optional[str], Optional[float]]] = {}
    attempts: dict[str, tuple[dict[int, Any], Optional[float]]] = {}

    def _get(self, message_key):
        data, expiration = self.results.get(message_key, (None, None))
        if data is not None and time.monotonic() < expiration:
            return self.encoder.decode(data)
        return Missing

    def _store(self, message_key, result, ttl):
        result_data = self.encoder.encode(result)
        expiration = time.monotonic() + int(ttl / 1000)
        self.results[message_key] = (result_data, expiration)

    def _get_attempts(self, attempt_key):
        stored, expiration = self.attempts.get(attempt_key, ({}, None))
        if expiration is None or time.monotonic() >= expiration:
            return Missing
        return sorted(stored.items())

    def _store_attempt(self, attempt_key, attempt_number, record, ttl):
        stored, expiration = self.attempts.get(attempt_key, ({}, None))
        if expiration is None or time.monotonic() >= expiration:
            stored = {}

        # Round-trip the record through the encoder so that in-memory
        # storage behaves like the network backends and only
        # serializable data can ever be read back.
        stored[attempt_number] = self.encoder.decode(self.encoder.encode(record))
        expiration = time.monotonic() + int(ttl / 1000)
        self.attempts[attempt_key] = (stored, expiration)
