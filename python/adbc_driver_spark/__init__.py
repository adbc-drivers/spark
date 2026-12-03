# Copyright (c) 2026 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""ADBC driver for Apache Spark.

This package bundles the native driver and loads it with
:mod:`adbc_driver_manager`. For a DBAPI 2.0 (PEP 249) interface, use
:mod:`adbc_driver_spark.dbapi`.
"""

import importlib.metadata
import sys
from pathlib import Path

import adbc_driver_manager

__all__ = ["__version__", "connect"]

__version__ = importlib.metadata.version("adbc-driver-spark")


def connect(
    uri: str,
    db_kwargs: dict[str, str] | None = None,
) -> adbc_driver_manager.AdbcDatabase:
    """Create a low-level ADBC database handle with the bundled driver.

    Parameters
    ----------
    uri : str
        The driver URI, such as
        ``spark://localhost:15002?api=connect&auth_type=none&tls=false``.
    db_kwargs : dict[str, str], optional
        Additional database options.
    """
    options = {**(db_kwargs or {}), "driver": _driver_path(), "uri": uri}
    return adbc_driver_manager.AdbcDatabase(**options)


def _driver_path() -> str:
    """Return the path of the driver library bundled in this package."""
    if sys.platform == "win32":
        name = "libadbc_driver_spark.dll"
    elif sys.platform == "darwin":
        name = "libadbc_driver_spark.dylib"
    else:
        name = "libadbc_driver_spark.so"
    path = Path(__file__).resolve().parent / name
    if not path.is_file():
        raise RuntimeError(
            f"The bundled driver {path} is missing; install adbc-driver-spark "
            "from a wheel that includes it"
        )
    return str(path)
