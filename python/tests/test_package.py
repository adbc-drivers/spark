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

"""Tests for an installed adbc-driver-spark wheel.

Run them from outside the source tree, so that they import the installed
package. Set ADBC_SPARK_TEST_URI to also query a Spark server.
"""

import importlib.metadata
import os
from pathlib import Path

import adbc_driver_manager
import adbc_driver_spark
import adbc_driver_spark.dbapi
import pytest

DIST = importlib.metadata.distribution("adbc-driver-spark")


def test_public_api() -> None:
    assert adbc_driver_spark.__version__ == DIST.version
    assert adbc_driver_spark.dbapi.paramstyle == "qmark"
    for module in (adbc_driver_spark, adbc_driver_spark.dbapi):
        for name in module.__all__:
            assert hasattr(module, name), name


def test_bundled_driver() -> None:
    path = Path(adbc_driver_spark._driver_path())
    assert path.is_file()
    assert path.parent == Path(adbc_driver_spark.__file__).resolve().parent


def test_wheel_contents() -> None:
    wheel = DIST.read_text("WHEEL").splitlines()
    assert "Root-Is-Purelib: false" in wheel
    tags = [line.removeprefix("Tag: ") for line in wheel if line.startswith("Tag:")]
    assert len(tags) == 1
    assert tags[0].startswith("py3-none-")
    assert tags[0] != "py3-none-any"

    assert "adbc_driver_spark/py.typed" in [str(path) for path in DIST.files]
    assert sorted(DIST.metadata.get_all("License-File")) == [
        "LICENSE.txt",
        "NOTICE.txt",
    ]
    license_text = DIST.read_text("licenses/LICENSE.txt")
    assert "END OF TERMS AND CONDITIONS" in license_text
    # The third-party notices generated for the driver package
    assert "3rdparty dependency github.com/apache/arrow-go/v18" in license_text
    assert "Apache Software Foundation" in DIST.read_text("licenses/NOTICE.txt")


def test_connect_loads_bundled_driver() -> None:
    # The bundled driver accepts the database options; nothing listens on
    # the port, so opening a connection fails in the driver.
    with (
        adbc_driver_spark.connect("spark://localhost:20000?auth_type=plain") as db,
        pytest.raises(
            adbc_driver_manager.OperationalError,
            match="Could not open binary thrift client",
        ),
    ):
        adbc_driver_manager.AdbcConnection(db)


def test_dbapi_connect_error() -> None:
    with pytest.raises(
        adbc_driver_manager.OperationalError,
        match="Could not open binary thrift client",
    ):
        adbc_driver_spark.dbapi.connect("spark://localhost:20000?auth_type=plain")


@pytest.mark.skipif(
    "ADBC_SPARK_TEST_URI" not in os.environ, reason="ADBC_SPARK_TEST_URI is not set"
)
def test_select_one() -> None:
    uri = os.environ["ADBC_SPARK_TEST_URI"]
    with adbc_driver_spark.dbapi.connect(uri) as conn, conn.cursor() as cursor:
        cursor.execute("SELECT 1 AS x")
        assert cursor.fetch_arrow_table().to_pylist() == [{"x": 1}]
