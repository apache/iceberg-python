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
import os
from pathlib import Path
from typing import Any, cast
from unittest import mock

import pytest
import yaml

import pyiceberg.catalog
from pyiceberg.catalog import list_catalogs
from pyiceberg.typedef import UTF8, FrozenDict, RecursiveDict
from pyiceberg.utils.config import Config, _lowercase_dictionary_keys, get_env_config, merge_config

EXAMPLE_ENV = {"PYICEBERG_CATALOG__PRODUCTION__URI": "https://service.io/api"}


def test_config() -> None:
    """To check if all the file lookups go well without any mocking"""
    assert Config().config is not None


@mock.patch.dict(os.environ, EXAMPLE_ENV)
def test_from_environment_variables() -> None:
    assert Config().get_catalog_config("production") == {"uri": "https://service.io/api"}


@mock.patch.dict(os.environ, EXAMPLE_ENV)
def test_from_environment_variables_uppercase() -> None:
    assert Config().get_catalog_config("PRODUCTION") == {"uri": "https://service.io/api"}


@mock.patch.dict(
    os.environ,
    {
        "PYICEBERG_CATALOG__PRODUCTION__S3__REGION": "eu-north-1",
        "PYICEBERG_CATALOG__PRODUCTION__S3__ACCESS_KEY_ID": "username",
    },
)
def test_fix_nested_objects_from_environment_variables() -> None:
    assert Config().get_catalog_config("PRODUCTION") == {
        "s3.region": "eu-north-1",
        "s3.access-key-id": "username",
    }


@mock.patch.dict(os.environ, EXAMPLE_ENV)
@mock.patch.dict(os.environ, {"PYICEBERG_CATALOG__DEVELOPMENT__URI": "https://dev.service.io/api"})
def test_list_all_known_catalogs() -> None:
    catalogs = Config().get_known_catalogs()
    assert "production" in catalogs
    assert "development" in catalogs


@mock.patch.dict(
    os.environ,
    {"PYICEBERG_DEFAULT_CATALOG": "Lake_House_Prod", "PYICEBERG_CATALOG__LAKE_HOUSE_PROD__URI": "https://service.io/api"},
)
def test_from_environment_variables_catalog_name_with_underscores() -> None:
    with mock.patch.object(Config, "_from_configuration_files", return_value=None):
        config = Config()
        assert config.get_catalog_config(config.get_default_catalog_name()) == {"uri": "https://service.io/api"}
        assert config.get_catalog_config("lake-house-prod") == {"uri": "https://service.io/api"}


def test_from_environment_variables_override_catalog_name_with_underscores(
    monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> None:
    config_path = str(tmp_path_factory.mktemp("config"))
    with open(f"{config_path}/.pyiceberg.yaml", "w", encoding=UTF8) as file:
        yaml_str = yaml.safe_dump({"catalog": {"Lake_House_Prod": {"uri": "https://service.io/api", "s3.access-key-id": "file"}}})
        file.write(yaml_str)

    monkeypatch.setenv("PYICEBERG_HOME", config_path)
    monkeypatch.setenv("PYICEBERG_CATALOG__Lake_House_Prod__S3__ACCESS_KEY_ID", "env")
    config = Config()
    assert config.get_catalog_config("lake_house_prod") == {"uri": "https://service.io/api", "s3.access-key-id": "env"}
    assert config.get_catalog_config("lake-house-prod") is None
    assert "lake-house-prod" not in config.get_known_catalogs()


def test_from_environment_variables_keeps_catalogs_that_differ_in_dash_and_underscore(
    monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> None:
    config_path = str(tmp_path_factory.mktemp("config"))
    names = ["lake_house", "lake-house", "a_b-c", "a-b_c", "my-catalog"]
    with open(f"{config_path}/.pyiceberg.yaml", "w", encoding=UTF8) as file:
        file.write(yaml.safe_dump({"catalog": {name: {"uri": f"https://{name}.io"} for name in names}}))

    monkeypatch.setenv("PYICEBERG_HOME", config_path)
    monkeypatch.setenv("PYICEBERG_CATALOG__LAKE_HOUSE__TOKEN", "lake-house")
    monkeypatch.setenv("PYICEBERG_CATALOG__A_B_C__TOKEN", "a-b-c")
    config = Config()
    # The catalog with the dashed name takes the variable
    assert config.get_catalog_config("lake_house") == {"uri": "https://lake_house.io"}
    assert config.get_catalog_config("lake-house") == {"uri": "https://lake-house.io", "token": "lake-house"}
    # Two catalogs match and neither has the dashed name, so the variable configures a catalog of its own
    assert config.get_catalog_config("a_b-c") == {"uri": "https://a_b-c.io"}
    assert config.get_catalog_config("a-b_c") == {"uri": "https://a-b_c.io"}
    assert config.get_catalog_config("a-b-c") == {"token": "a-b-c"}
    # A lookup does not fall back to a catalog of the file with the other spelling
    assert config.get_catalog_config("my_catalog") is None


def test_from_configuration_files(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> None:
    config_path = str(tmp_path_factory.mktemp("config"))
    with open(f"{config_path}/.pyiceberg.yaml", "w", encoding=UTF8) as file:
        yaml_str = yaml.safe_dump({"catalog": {"production": {"uri": "https://service.io/api"}}})
        file.write(yaml_str)

    monkeypatch.setenv("PYICEBERG_HOME", config_path)
    assert Config().get_catalog_config("production") == {"uri": "https://service.io/api"}


def test_lowercase_dictionary_keys() -> None:
    uppercase_keys = {"UPPER": {"NESTED_UPPER": {"YES"}}}
    expected = {"upper": {"nested_upper": {"YES"}}}
    assert _lowercase_dictionary_keys(uppercase_keys) == expected  # type: ignore


def test_merge_config() -> None:
    lhs: RecursiveDict = {"common_key": "abc123"}
    rhs: RecursiveDict = {"common_key": "xyz789"}
    result = merge_config(lhs, rhs)
    assert result["common_key"] == rhs["common_key"]


@pytest.mark.parametrize("falsy_value", [False, "", 0])
def test_merge_config_rhs_wins_for_falsy_values(falsy_value: Any) -> None:
    """A value set explicitly on the right-hand side wins even when it is falsy.

    `load_catalog(name, **properties)` merges the configuration file into the properties
    passed by the caller, so turning an option off explicitly must not fall back to the
    value coming from the file.
    """
    lhs: RecursiveDict = {"s3.path-style-access": "true"}
    rhs: RecursiveDict = {"s3.path-style-access": falsy_value}
    result = merge_config(lhs, rhs)
    assert result["s3.path-style-access"] == falsy_value


def test_merge_config_lhs_wins_when_rhs_is_none() -> None:
    """`None` on the right-hand side means "not set", so the left-hand side survives."""
    lhs: RecursiveDict = {"uri": "https://example.com"}
    rhs = cast(RecursiveDict, {"uri": None})
    result = merge_config(lhs, rhs)
    assert result["uri"] == "https://example.com"


def test_from_configuration_files_get_typed_value(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    config_path = str(tmp_path_factory.mktemp("config"))
    with open(f"{config_path}/.pyiceberg.yaml", "w", encoding=UTF8) as file:
        yaml_str = yaml.safe_dump({"max-workers": "4", "legacy-current-snapshot-id": "True"})
        file.write(yaml_str)

    monkeypatch.setenv("PYICEBERG_HOME", config_path)
    with pytest.raises(ValueError):
        Config().get_bool("max-workers")

    with pytest.raises(ValueError):
        Config().get_int("legacy-current-snapshot-id")

    assert Config().get_bool("legacy-current-snapshot-id")
    assert Config().get_int("max-workers") == 4


def test_from_configuration_files_keeps_scalars_as_strings(
    monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> None:
    config_path = str(tmp_path_factory.mktemp("config"))
    with open(f"{config_path}/.pyiceberg.yaml", "w", encoding=UTF8) as file:
        file.write(
            "max-workers: 4\n"
            "legacy-current-snapshot-id: yes\n"
            "sample-rate: 1.0\n"
            "country: NO\n"
            "null-val: null\n"
            "tilde-val: ~\n"
            "empty-val:\n"
            "date-val: 2024-01-01\n"
        )

    monkeypatch.setenv("PYICEBERG_HOME", config_path)
    config = Config()
    assert config.config["max-workers"] == "4"
    assert config.config["legacy-current-snapshot-id"] == "yes"
    assert config.config["sample-rate"] == "1.0"
    assert config.config["country"] == "NO"
    assert config.config["null-val"] == "null"
    assert config.config["tilde-val"] == "~"
    assert config.config["empty-val"] == ""
    assert config.config["date-val"] == "2024-01-01"
    assert config.get_int("max-workers") == 4
    assert config.get_bool("legacy-current-snapshot-id")


@pytest.mark.parametrize(
    "config_setup, expected_result",
    [
        # PYICEBERG_HOME takes precedence
        (
            {
                "pyiceberg_home_content": "https://service.io/pyiceberg_home",
                "home_content": "https://service.io/user-home",
                "cwd_content": "https://service.io/cwd",
            },
            "https://service.io/pyiceberg_home",
        ),
        # Home directory (~) is checked after PYICEBERG_HOME
        (
            {
                "pyiceberg_home_content": None,
                "home_content": "https://service.io/user-home",
                "cwd_content": "https://service.io/cwd",
            },
            "https://service.io/user-home",
        ),
        # Current working directory (.) is the last fallback
        (
            {
                "pyiceberg_home_content": None,
                "home_content": None,
                "cwd_content": "https://service.io/cwd",
            },
            "https://service.io/cwd",
        ),
        # No configuration files found
        (
            {
                "pyiceberg_home_content": None,
                "home_content": None,
                "cwd_content": None,
            },
            None,
        ),
    ],
)
def test_config_lookup_order(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path_factory: pytest.TempPathFactory,
    config_setup: dict[str, Any],
    expected_result: str | None,
) -> None:
    """
    Test that the configuration lookup prioritizes PYICEBERG_HOME, then home (~), then cwd.
    """

    def create_config_file(path: str, uri: str | None) -> None:
        if uri:
            config_file_path = os.path.join(path, ".pyiceberg.yaml")
            content = {"catalog": {"default": {"uri": uri}}}
            with open(config_file_path, "w", encoding="utf-8") as file:
                yaml_str = yaml.safe_dump(content)
                file.write(yaml_str)

    # Create temporary directories for PYICEBERG_HOME, home (~), and cwd
    pyiceberg_home = str(tmp_path_factory.mktemp("pyiceberg_home"))
    home_dir = str(tmp_path_factory.mktemp("home"))
    cwd_dir = str(tmp_path_factory.mktemp("cwd"))

    # Create configuration files in the respective directories
    create_config_file(pyiceberg_home, config_setup.get("pyiceberg_home_content"))
    create_config_file(home_dir, config_setup.get("home_content"))
    create_config_file(cwd_dir, config_setup.get("cwd_content"))

    # Mock environment and paths
    monkeypatch.setenv("PYICEBERG_HOME", pyiceberg_home)
    monkeypatch.setattr(os.path, "expanduser", lambda _: home_dir)
    monkeypatch.chdir(cwd_dir)

    # Perform the lookup and validate the result
    result = Config()._from_configuration_files()
    assert (
        result["catalog"]["default"]["uri"] if result else None  # type: ignore
    ) == expected_result, f"Unexpected configuration result. Expected: {expected_result}, Actual: {result}"


@pytest.mark.parametrize("content", ["", "\n", "# only a comment\n"])
def test_from_configuration_files_without_a_mapping(
    monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory, content: str
) -> None:
    """A file that holds no mapping should be treated as absent."""
    pyiceberg_home = str(tmp_path_factory.mktemp("pyiceberg_home"))
    empty_dir = str(tmp_path_factory.mktemp("empty"))
    with open(os.path.join(pyiceberg_home, ".pyiceberg.yaml"), "w", encoding=UTF8) as file:
        file.write(content)

    monkeypatch.setenv("PYICEBERG_HOME", pyiceberg_home)
    monkeypatch.setattr(os.path, "expanduser", lambda _: empty_dir)
    monkeypatch.chdir(empty_dir)

    assert Config()._from_configuration_files() is None


def test_config_loads_lazily_and_caches_per_instance(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config_file = tmp_path / ".pyiceberg.yaml"
    config_file.write_text(yaml.safe_dump({"catalog": {"production": {"uri": "https://service.io/api"}}}), encoding=UTF8)
    monkeypatch.setenv("PYICEBERG_HOME", str(tmp_path))

    with mock.patch.object(Config, "_from_configuration_files", wraps=Config._from_configuration_files) as spy_load:
        config = Config()
        assert spy_load.call_count == 0

        assert config.get_catalog_config("production") == {"uri": "https://service.io/api"}
        assert spy_load.call_count == 1

        config_file.unlink()
        cached_config = config.config
        assert isinstance(cached_config, FrozenDict)
        assert config.config is cached_config
        assert config.get_catalog_config("production") == {"uri": "https://service.io/api"}
        assert spy_load.call_count == 1


def test_get_env_config_cached_and_clearable(monkeypatch: pytest.MonkeyPatch) -> None:
    assert not hasattr(pyiceberg.catalog, "_ENV_CONFIG")

    with mock.patch.object(Config, "_from_configuration_files", return_value=None):
        try:
            get_env_config.cache_clear()
            monkeypatch.setenv("PYICEBERG_CATALOG__FIRST__URI", "https://first.io/api")
            first = get_env_config()
            assert first is get_env_config()
            assert first.get_catalog_config("first") == {"uri": "https://first.io/api"}

            monkeypatch.setenv("PYICEBERG_CATALOG__SECOND__URI", "https://second.io/api")
            assert get_env_config().get_catalog_config("second") is None

            get_env_config.cache_clear()
            second = get_env_config()
            assert second is not first
            assert second.get_catalog_config("second") == {"uri": "https://second.io/api"}
        finally:
            monkeypatch.undo()
            get_env_config.cache_clear()
            _ = get_env_config().config


def test_call_sites_use_cached_env_config(monkeypatch: pytest.MonkeyPatch) -> None:
    from pyiceberg.utils.concurrent import ExecutorFactory

    with mock.patch.object(Config, "_from_configuration_files", wraps=Config._from_configuration_files) as spy_load:
        get_env_config.cache_clear()
        monkeypatch.setenv("PYICEBERG_MAX_WORKERS", "4")
        assert ExecutorFactory.max_workers() == 4
        assert spy_load.call_count == 1

        monkeypatch.setenv("PYICEBERG_MAX_WORKERS", "7")
        assert ExecutorFactory.max_workers() == 4
        assert spy_load.call_count == 1

        get_env_config.cache_clear()
        assert ExecutorFactory.max_workers() == 7
        assert spy_load.call_count == 2


def test_list_catalogs_uses_get_env_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PYICEBERG_CATALOG__LISTED__URI", "https://listed.io/api")
    with mock.patch.object(Config, "_from_configuration_files", return_value=None):
        config = Config()
        _ = config.config
    monkeypatch.setattr("pyiceberg.catalog.get_env_config", lambda: config)
    assert "listed" in list_catalogs()
