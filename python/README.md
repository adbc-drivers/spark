<!--
  Copyright (c) 2026 ADBC Drivers Contributors

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

          http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# adbc-driver-spark

This project is not affiliated with the Apache Software Foundation.

A Python package for the ADBC driver for Apache Spark. The wheel bundles the
driver's shared library and loads it with
[adbc-driver-manager](https://pypi.org/project/adbc-driver-manager/);
`adbc_driver_spark.dbapi` provides a DBAPI 2.0 (PEP 249) interface.

Installing the driver with `dbc install spark` and loading it with plain
adbc-driver-manager (`driver="spark"`) is unchanged and remains the
documented way to use the driver. This package is not published yet, so it
has a static development version (`0.5.0.dev0`); release versions will come
with publishing.

## Example

Fetching results needs PyArrow, which the `dbapi` extra installs, e.g.
`pip install "$(ls dist/*.whl)[dbapi]"` after [building](#building) the
wheel. Without PyArrow, `adbc_driver_spark.dbapi` still imports and runs
queries, and `cursor.fetch_arrow()` returns an Arrow PyCapsule stream, but
the other fetch methods raise.

```python
import adbc_driver_spark.dbapi

uri = "spark://localhost:15002?api=connect&auth_type=none&tls=false"
with adbc_driver_spark.dbapi.connect(uri) as conn, conn.cursor() as cursor:
    cursor.execute("SELECT 1")
    print(cursor.fetch_arrow_table())
```

This URI connects to a local Spark Connect server without TLS or
authentication. See the [driver
documentation](https://adbc-drivers.org/drivers/spark/) for other options.

## Building

The wheel needs the shared library from the native build, and the LICENSE
and NOTICE files of the driver package, which include the licenses of the
statically linked dependencies. You need Go, [pixi](https://pixi.sh/) and
go-licenses (`go install github.com/lidavidm/go-licenses@master`). These
are the steps CI runs, from `go/` on Linux x86_64:

```shell
pixi run make
rm -rf build/wheel
mkdir -p build/wheel/drivers-linux-amd64
cp build/libadbc_driver_spark.so build/wheel/drivers-linux-amd64/
pixi run adbc-gen-package --name spark \
    --root "$(pwd)" --manifest-template "$(pwd)/manifest.toml" \
    -o build/wheel build/wheel/drivers-linux-amd64
tar -xzOf build/wheel/spark/*/*.tar.gz LICENSE > ../python/LICENSE.txt
tar -xzOf build/wheel/spark/*/*.tar.gz NOTICE > ../python/NOTICE.txt
cp build/libadbc_driver_spark.so ../python/adbc_driver_spark/
cd ../python
python -m build --wheel
```

The staged files are ignored by git. On macOS, use `drivers-macos-arm64` and the
`.dylib`, and give the wheel an explicit platform tag, because the library
supports only one architecture:
`python -m build --wheel -C--build-option=--plat-name=macosx_13_0_arm64`.

## Testing

Install the wheel with the `test` extra, and run `pytest` on a copy of
`tests/test_package.py` outside this directory, so that it imports the
installed package. Set `ADBC_SPARK_TEST_URI` to a URI like the one above to
also query a server.
