import asyncio

import pytest
from prometheus_client import REGISTRY

from routers import predict
from services.bulkhead import SyncPredictor
from services.moderation import ModelError

pytestmark = pytest.mark.anyio
AD = {
    "seller_id": 1, "is_verified_seller": False, "item_id": 42, "name": "Bike",
    "description": "Used", "category": 1, "images_qty": 0,
}


@pytest.fixture
def predictor(monkeypatch):
    limited = SyncPredictor(1, .01)
    monkeypatch.setattr(predict, "sync_predict", limited)
    return limited


async def test_busy_slot_rejects_without_calling_model(client, predictor, model_sleep):
    started = asyncio.Event()
    release = asyncio.Event()

    async def hold_slot(_delay):
        started.set()
        await release.wait()

    model_sleep.side_effect = hold_slot
    active = REGISTRY.get_sample_value("model_in_flight")
    rejected = REGISTRY.get_sample_value("model_rejected_total")
    async with asyncio.timeout(2), asyncio.TaskGroup() as group:
        first = group.create_task(client.post("/predict", json=AD))
        await started.wait()
        assert REGISTRY.get_sample_value("model_in_flight") == active + 1
        response = await client.post("/predict", json=AD)
        assert response.status_code == 503
        assert response.headers["Retry-After"] == "1"
        assert REGISTRY.get_sample_value("model_rejected_total") - rejected == 1
        model_sleep.assert_awaited_once()
        release.set()

    assert first.result().status_code == 200
    assert REGISTRY.get_sample_value("model_in_flight") == active
    assert (await client.post("/predict", json=AD)).status_code == 200


@pytest.mark.parametrize("error", [ModelError, asyncio.CancelledError])
async def test_slot_released_after_exception(predictor, model_sleep, error):
    active = REGISTRY.get_sample_value("model_in_flight")
    model_sleep.side_effect = error
    with pytest.raises(error):
        await predictor(False, 0)
    assert REGISTRY.get_sample_value("model_in_flight") == active
    model_sleep.side_effect = None
    assert await predictor(False, 0) is True


@pytest.mark.integration
async def test_simple_predict_uses_same_limit_only_on_miss(
    client, predictor, stored_ad, item_id, model_sleep
):
    params = {"item_id": item_id}
    async with predictor.slots:
        response = await client.post("/simple_predict", params=params)
        assert response.status_code == 503
        assert response.headers["Retry-After"] == "1"
        model_sleep.assert_not_awaited()

    assert (await client.post("/simple_predict", params=params)).status_code == 200
    async with predictor.slots:
        assert (await client.post("/simple_predict", params=params)).status_code == 200
    model_sleep.assert_awaited_once()
