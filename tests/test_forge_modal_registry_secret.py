"""Private registry composition uses lazy named secrets, never YAML credentials."""

from __future__ import annotations

import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType

import pytest
from pydantic import ValidationError
from test_forge_modal_application import profile_document

from mivern_forge.execution import modal_application
from mivern_forge.execution._modal_sdk import ModalLiveExecutionDisabled, ModalSdkTransport
from mivern_forge.execution.modal_entrypoint import run_profiled_pipeline
from mivern_forge.execution.modal_profile import ModalProfile
from mivern_forge.pipeline.artifacts import canonical_bytes


def _with_secret(profile: ModalProfile, value: object) -> ModalProfile:
    data = profile.model_dump(mode="python")
    data["registry_secret"] = value
    return ModalProfile.model_validate(data, strict=True)


def _fake_sdk(monkeypatch: pytest.MonkeyPatch) -> tuple[list[tuple[str, object]], object]:
    events: list[tuple[str, object]] = []
    secret = object()
    image = object()

    class Secret:
        @staticmethod
        def from_name(name: str, *, environment_name: str) -> object:
            events.append(("secret", (name, environment_name)))
            return secret

    class Image:
        @staticmethod
        def from_registry(tag: str, **kwargs: object) -> object:
            events.append(("image", (tag, kwargs)))
            return image

    module = ModuleType("modal")
    monkeypatch.setattr(module, "Image", Image, raising=False)
    monkeypatch.setattr(module, "Secret", Secret, raising=False)
    monkeypatch.setitem(sys.modules, "modal", module)
    return events, secret


@pytest.mark.parametrize(
    "value",
    [
        "",
        "a" * 65,
        "registry secret",
        "registry/secret",
        "secret\n",
        "secret\x00",
        "${REGISTRY_PASSWORD}",
        "https://registry.example/token",
        "ap-" + "a" * 22,
        {"REGISTRY_USERNAME": "user", "REGISTRY_PASSWORD": "password"},
        ["registry-secret"],
        123,
    ],
)
def test_registry_secret_accepts_only_a_bounded_named_reference(
    value: object, tmp_path: Path
) -> None:
    profile, _ = profile_document(tmp_path)
    with pytest.raises(ValidationError):
        _with_secret(profile, value)


@pytest.mark.parametrize("name", ["registry-secret", "Private.Registry_1", ".registry", "a" * 64])
def test_registry_secret_is_roundtripped_and_bound_to_profile_identity(
    name: str, tmp_path: Path
) -> None:
    profile, _ = profile_document(tmp_path)
    private = _with_secret(profile, name)
    restored = ModalProfile.model_validate_json(private.model_dump_json())
    assert restored.registry_secret == name
    assert restored.key == private.key != profile.key
    assert restored.binding != profile.binding
    assert _with_secret(profile, None) == profile


def test_default_registry_image_call_keeps_its_original_shape(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile, _ = profile_document(tmp_path)
    events, _ = _fake_sdk(monkeypatch)
    modal_application._image(profile)
    assert events == [("image", (profile.image, {}))]


def test_private_registry_image_uses_named_secret_in_the_exact_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile, _ = profile_document(tmp_path)
    private = _with_secret(profile, "registry-secret")
    events, secret = _fake_sdk(monkeypatch)
    modal_application._image(private)
    assert events == [
        ("secret", ("registry-secret", private.volume.environment)),
        ("image", (private.image, {"secret": secret})),
    ]


def test_secret_composition_stays_behind_existing_launch_admission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile, document = profile_document(tmp_path)
    private = _with_secret(profile, "registry-secret")
    executor = document["executor"]
    assert isinstance(executor, dict)
    executor["profile"] = private.model_dump(mode="json")
    now = datetime(2026, 10, 29, 12, tzinfo=UTC)
    events, _ = _fake_sdk(monkeypatch)
    assert ModalProfile.model_validate_json(canonical_bytes(private.model_dump(mode="json")))
    with pytest.raises(ModalLiveExecutionDisabled):
        modal_application.open_profiled_executor(
            private,
            document=document,
            deadline=now + timedelta(minutes=10),
            workspace=tmp_path / "denied",
            clock=lambda: now,
        )
    modal_application.open_profiled_executor(
        private,
        document=document,
        deadline=now + timedelta(minutes=10),
        workspace=tmp_path / "admitted",
        allow_launch=True,
        clock=lambda: now,
    )
    transport = ModalSdkTransport(
        private.binding,
        image_factory=lambda: modal_application._image(private),
        entrypoint=run_profiled_pipeline,
    )
    with pytest.raises(ModalLiveExecutionDisabled):
        transport.submit("{}", app_started=lambda app: None, call_submitted=lambda call: None)
    assert events == []


def test_actual_sdk_composes_private_registry_without_secret_hydration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    modal = pytest.importorskip("modal")
    from modal._image import _Image, _ImageRegistryConfig
    from modal._object import _Object
    from modal.client import _Client
    from modal.secret import _Secret

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("Offline image composition must not hydrate or read secret values")

    monkeypatch.setattr(_Object, "hydrate", forbidden)
    monkeypatch.setattr(_Client, "from_env", forbidden)
    monkeypatch.setattr(_Secret, "from_dict", forbidden)
    original: Callable[..., object] = _Image._from_args
    captured: list[_ImageRegistryConfig] = []

    def capture(*args: object, **kwargs: object) -> _Image:
        config = kwargs.get("image_registry_config")
        assert isinstance(config, _ImageRegistryConfig)
        captured.append(config)
        image = original(*args, **kwargs)
        assert isinstance(image, _Image)
        return image

    monkeypatch.setattr(_Image, "_from_args", staticmethod(capture))
    profile, _ = profile_document(tmp_path)
    image = modal_application._image(_with_secret(profile, "registry-secret"))
    assert isinstance(image, modal.Image)
    with pytest.raises(AttributeError, match="unhydrated"):
        _ = image.object_id
    assert len(captured) == 1
    secret = captured[0].secret
    assert isinstance(secret, _Secret)
    with pytest.raises(AttributeError, match="unhydrated"):
        _ = secret.object_id
    assert secret._name == "registry-secret"
    assert secret._load_context_overrides.environment_name == profile.volume.environment
