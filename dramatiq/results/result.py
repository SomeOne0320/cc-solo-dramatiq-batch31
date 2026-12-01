# This file is a part of Dramatiq.
#
# Copyright (C) 2020 CLEARTYPE SRL <bogdan@cleartype.io>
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

from ..errors import DecodeError
from .errors import ResultFailure

# We need to deal with backwards-compatibility here in case the user
# is migrating between dramatiq versions so the canary is used to
# detect exception results.
_CANARY = "dramatiq.results.Result"

#: Canary used to mark a serialized attempt record.  Keeping this
#: separate from the result canary means attempt keys can never be
#: confused with terminal result keys even if they ever collide.
_ATTEMPT_CANARY = "dramatiq.results.Attempt"

#: The status recorded for an attempt whose actor ran without raising.
ATTEMPT_STATUS_SUCCESS = "success"

#: The status recorded for an attempt whose actor raised an exception.
ATTEMPT_STATUS_FAILURE = "failure"


def wrap_result(res):
    # This is a no-op for forwards-compatibility.  If the user deploys
    # a new version of dramatiq and then is forced to roll back, then
    # this will minimize the fallout.
    return res


def wrap_exception(e):
    return {
        "__t": _CANARY,
        "exn": {
            "type": type(e).__name__,
            "msg": str(e),
        },
    }


def unwrap_result(res):
    if isinstance(res, dict) and res.get("__t") == _CANARY:
        message = "actor raised %s: %s" % (res["exn"]["type"], res["exn"]["msg"])
        raise ResultFailure(message, res["exn"]["type"], res["exn"]["msg"])
    return res


def wrap_attempt(status, *, exception=None):
    """Serialize a single attempt into a backend-storable record.

    Only a serializable summary (type name and message) of the
    exception is ever recorded; the exception itself is not.

    Parameters:
      status(str): One of :data:`ATTEMPT_STATUS_SUCCESS` or
        :data:`ATTEMPT_STATUS_FAILURE`.
      exception(Exception): The exception raised by the attempt, if
        any.  Only its type name and string representation are kept.

    Returns:
      dict: The serialized attempt record.
    """
    exn = None
    if exception is not None:
        exn = {
            "type": type(exception).__name__,
            "msg": str(exception),
        }
    return {
        "__t": _ATTEMPT_CANARY,
        "status": status,
        "exn": exn,
    }


def unwrap_attempt(record):
    """Deserialize a single attempt record.

    Raises:
      DecodeError: If the data is not a valid attempt record.

    Returns:
      dict: A fresh mapping with ``status`` and ``exn`` keys.
    """
    if not isinstance(record, dict) or record.get("__t") != _ATTEMPT_CANARY:
        raise DecodeError("failed to decode attempt record", record, None)
    return {
        "status": record["status"],
        "exn": dict(record["exn"]) if record.get("exn") is not None else None,
    }
