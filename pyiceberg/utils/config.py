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
import logging
import os
import threading
from functools import lru_cache

import yaml

try:
    from yaml import CBaseLoader as _YamlLoader
except ImportError:
    from yaml import BaseLoader as _YamlLoader  # type: ignore[assignment]

from pyiceberg.typedef import UTF8, FrozenDict, RecursiveDict
from pyiceberg.types import strtobool

PYICEBERG = "pyiceberg_"
DEFAULT = "default"
CATALOG = "catalog"
DEFAULT_CATALOG = f"{DEFAULT}-{CATALOG}"
PYICEBERG_HOME = "PYICEBERG_HOME"
PYICEBERG_YML = ".pyiceberg.yaml"

logger = logging.getLogger(__name__)


def merge_config(lhs: RecursiveDict, rhs: RecursiveDict) -> RecursiveDict:
    """Merge right-hand side into the left-hand side."""
    new_config = lhs.copy()
    for rhs_key, rhs_value in rhs.items():
        if rhs_key in new_config:
            lhs_value = new_config[rhs_key]
            if isinstance(lhs_value, dict) and isinstance(rhs_value, dict):
                # If they are both dicts, then we have to go deeper
                new_config[rhs_key] = merge_config(lhs_value, rhs_value)
            else:
                # Take the non-null value, with precedence on rhs. `None` means "not set",
                # while a falsy value such as `False` or `0` is an explicit setting and wins.
                new_config[rhs_key] = rhs_value if rhs_value is not None else lhs_value
        else:
            # New key
            new_config[rhs_key] = rhs_value

    return new_config


def _lowercase_dictionary_keys(input_dict: RecursiveDict) -> RecursiveDict:
    """Lowers all the keys of a dictionary in a recursive manner, to make the lookup case-insensitive."""
    return {k.lower(): _lowercase_dictionary_keys(v) if isinstance(v, dict) else v for k, v in input_dict.items()}


def _catalog_names(config: RecursiveDict) -> frozenset[str]:
    """Return the names of the catalogs in the configuration."""
    catalogs = config.get(CATALOG)
    return frozenset(catalogs) if isinstance(catalogs, dict) else frozenset()


def _resolve_catalog_name(name: str, catalogs: frozenset[str]) -> str:
    """Return the only catalog whose name equals `name` when `_` and `-` are treated alike, or `name` when none or several do."""
    matches = [catalog for catalog in catalogs if catalog.replace("_", "-") == name.replace("_", "-")]
    return matches[0] if len(matches) == 1 else name


class Config:
    _config: RecursiveDict | None
    _env_catalogs: frozenset[str]
    _lock: threading.Lock

    def __init__(self) -> None:
        self._config = None
        self._env_catalogs = frozenset()
        self._lock = threading.Lock()

    def _ensure_loaded(self) -> None:
        if self._config is None:
            with self._lock:
                if self._config is None:
                    config = self._from_configuration_files() or {}
                    file_catalogs = _catalog_names(config)
                    config = merge_config(config, self._from_environment_variables(config))
                    # Catalogs that only environment variables define, stored under the dashed spelling of their name
                    self._env_catalogs = _catalog_names(config) - file_catalogs
                    self._config = FrozenDict(**config)

    @property
    def config(self) -> RecursiveDict:
        """Return the resolved configuration dictionary, loading it on first access."""
        self._ensure_loaded()
        assert self._config is not None
        return self._config

    @staticmethod
    def _from_configuration_files() -> RecursiveDict | None:
        """Load the first configuration file that its finds.

        Will first look in the PYICEBERG_HOME env variable,
        and then in the home directory.
        """

        def _load_yaml(directory: str | None) -> RecursiveDict | None:
            if directory:
                path = os.path.join(directory, PYICEBERG_YML)
                if os.path.isfile(path):
                    with open(path, encoding=UTF8) as f:
                        yml_str = f.read()
                    file_config = yaml.load(yml_str, Loader=_YamlLoader)
                    if not isinstance(file_config, dict):
                        # An empty or comment-only document parses as None
                        return None
                    file_config_lowercase = _lowercase_dictionary_keys(file_config)
                    return file_config_lowercase
            return None

        # Directories to search for the configuration file
        # The current search order is: PYICEBERG_HOME, home directory, then current directory
        search_dirs = [os.environ.get(PYICEBERG_HOME), os.path.expanduser("~"), os.getcwd()]

        for directory in search_dirs:
            if config := _load_yaml(directory):
                return config

        # Didn't find a config
        return None

    @staticmethod
    def _from_environment_variables(config: RecursiveDict) -> RecursiveDict:
        """Read the environment variables, to check if there are any prepended by PYICEBERG_.

        Args:
            config: Existing configuration that's being amended with configuration from environment variables.

        Returns:
            Amended configuration.
        """

        def set_property(_config: RecursiveDict, path: list[str], config_value: str) -> None:
            while len(path) > 0:
                element = path.pop(0)
                if len(path) == 0:
                    # We're at the end
                    _config[element] = config_value
                else:
                    # We have to go deeper
                    if element not in _config:
                        _config[element] = {}
                    if isinstance(_config[element], dict):
                        _config = _config[element]  # type: ignore
                    else:
                        raise ValueError(
                            f"Incompatible configurations, merging dict with a value: {'.'.join(path)}, value: {config_value}"
                        )

        file_catalogs = _catalog_names(config)
        for env_var, config_value in os.environ.items():
            # Make it lowercase to make it case-insensitive
            env_var_lower = env_var.lower()
            if env_var_lower.startswith(PYICEBERG.lower()):
                key = env_var_lower[len(PYICEBERG) :]
                parts = key.split("__", maxsplit=2)
                parts_normalized = [part.replace("__", ".").replace("_", "-") for part in parts]
                if len(parts_normalized) > 1 and parts_normalized[0] == CATALOG:
                    # A variable cannot spell an underscore in a catalog name, so match it against the file's catalogs
                    parts_normalized[1] = _resolve_catalog_name(parts_normalized[1], file_catalogs)
                set_property(config, parts_normalized, config_value)

        return config

    def get_default_catalog_name(self) -> str:
        """Return the default catalog name.

        Returns: The name of the default catalog in `default-catalog`.
                 Returns `default` when the key cannot be found in the config file.
        """
        if default_catalog_name := self.config.get(DEFAULT_CATALOG):
            if not isinstance(default_catalog_name, str):
                raise ValueError(f"Default catalog name should be a str: {default_catalog_name}")
            return default_catalog_name
        return DEFAULT

    def get_catalog_config(self, catalog_name: str) -> RecursiveDict | None:
        if CATALOG in self.config:
            catalog_name_lower = catalog_name.lower()
            catalogs = self.config[CATALOG]
            if not isinstance(catalogs, dict):
                raise ValueError(f"Catalog configurations needs to be an object: {catalog_name}")
            if catalog_name_lower not in catalogs:
                # Environment variables alone store `my_catalog` as `my-catalog`
                dashed_name = catalog_name_lower.replace("_", "-")
                if dashed_name in self._env_catalogs:
                    catalog_name_lower = dashed_name
            if catalog_name_lower in catalogs:
                catalog_conf = catalogs[catalog_name_lower]
                if not isinstance(catalog_conf, dict):
                    raise ValueError(f"Configuration path catalogs.{catalog_name_lower} needs to be an object")
                return catalog_conf
        return None

    def get_known_catalogs(self) -> list[str]:
        catalogs = self.config.get(CATALOG, {})
        if not isinstance(catalogs, dict):
            raise ValueError("Catalog configurations needs to be an object")
        return list(catalogs.keys())

    def get_int(self, key: str) -> int | None:
        if (val := self.config.get(key)) is not None:
            try:
                return int(val)  # type: ignore
            except ValueError as err:
                raise ValueError(f"{key} should be an integer or left unset. Current value: {val}") from err
        return None

    def get_bool(self, key: str) -> bool | None:
        if (val := self.config.get(key)) is not None:
            try:
                return strtobool(val)  # type: ignore
            except ValueError as err:
                raise ValueError(f"{key} should be a boolean or left unset. Current value: {val}") from err
        return None


@lru_cache(maxsize=1)
def get_env_config() -> Config:
    """Return a cached Config instance loaded from files and environment variables."""
    return Config()
