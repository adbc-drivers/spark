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

# The wheel bundles libadbc_driver_spark, a C-ABI library that
# adbc_driver_manager loads at runtime. It is platform-specific but is not a
# CPython extension, so the wheel is tagged py3-none-<platform>.

from pathlib import Path

from setuptools import setup
from setuptools.command.bdist_wheel import bdist_wheel
from setuptools.dist import Distribution
from setuptools.errors import SetupError

PROJECT_DIR = Path(__file__).resolve().parent
PACKAGE_DIR = PROJECT_DIR / "adbc_driver_spark"


class BinaryDistribution(Distribution):
    """Install into platlib, with a platform tag."""

    def has_ext_modules(self) -> bool:
        return True


class PlatformWheel(bdist_wheel):
    """Tag the wheel py3-none-<platform> and require the staged files."""

    def get_tag(self) -> tuple[str, str, str]:
        _, _, platform = super().get_tag()
        if platform.endswith("universal2"):
            raise SetupError(
                "libadbc_driver_spark is built for one architecture; "
                "pass an explicit --plat-name, e.g. macosx_13_0_arm64"
            )
        return "py3", "none", platform

    def run(self) -> None:
        platform = self.get_tag()[2]
        if platform.startswith("win"):
            library = PACKAGE_DIR / "libadbc_driver_spark.dll"
        elif platform.startswith("macosx"):
            library = PACKAGE_DIR / "libadbc_driver_spark.dylib"
        else:
            library = PACKAGE_DIR / "libadbc_driver_spark.so"
        for path in (library, PROJECT_DIR / "LICENSE.txt", PROJECT_DIR / "NOTICE.txt"):
            if not path.is_file():
                raise SetupError(f"Stage {path} before building (see README.md)")
        for path in PACKAGE_DIR.glob("libadbc_driver_spark.*"):
            if path != library:
                raise SetupError(f"Remove {path}: it is not for {platform}")
        super().run()


setup(distclass=BinaryDistribution, cmdclass={"bdist_wheel": PlatformWheel})
