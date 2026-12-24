"""仅验证 HDU 内存回放自身，独立于 512 项业务验收台账。"""

import re

import pytest

from adapters import AimDKRpcClient
from tests.scenarios.helpers import SITE_1F_RAMP
from tests.scenarios.test_offline_admission import (
    DOCS,
    PUBLICITY,
    REQUEST_ID,
    MemoryAssets,
    SiteRPC,
    _site,
)


@pytest.mark.parametrize("name", [PUBLICITY, "legacy.pcm", DOCS["DOC_A"]])
def test_media_inventory_does_not_require_an_adapter_manifest(tmp_path, name):
    inventory = dict(DOCS)
    assets = MemoryAssets(tmp_path, doc_audio=inventory)
    inventory.clear()
    # 素材是否存在与调用方是否获授权分开验证。禁止借用适配器的内部清单。
    vars(assets).pop("hall", None)
    assert assets.media_ready(name) is True
    assert assets.media_ready("unknown.pcm") is False
    assets.unavailable.add(name)
    assert assets.media_ready(name) is False
    assert not list(tmp_path.iterdir())


def test_legacy_publish_cannot_manufacture_a_request_echo(tmp_path):
    assets = MemoryAssets(tmp_path, doc_audio=DOCS)
    legacy = assets._publish(bytes(8))
    assert re.fullmatch(r"queue/call_[0-9a-f]{32}\.wav", legacy)
    expected = f"queue/call_{REQUEST_ID}.wav"
    assert legacy != expected and not assets.media_ready(expected)
    assert assets._publish(bytes(8), REQUEST_ID) == expected
    assert assets.media_ready(expected)
    assert not list(tmp_path.iterdir())


def test_transport_error_is_visible_even_when_client_rejects(monkeypatch):
    rpc = SiteRPC(_site(SITE_1F_RAMP))

    def fail(route, payload):
        raise AttributeError("回放故障")

    monkeypatch.setattr(rpc, "post", fail)
    response = AimDKRpcClient(transport=rpc).post_json("http://127.0.0.1/ready", {})
    assert not response.ok
    assert rpc.replay_errors == [("ready", "AttributeError")]
