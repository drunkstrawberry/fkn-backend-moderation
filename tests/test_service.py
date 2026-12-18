from unittest.mock import Mock

import pytest

from repositories.moderation import ModerationRulesRepository
from services.moderation import ModerationService, moderation

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize(("images_qty", "expected"), [(1, True), (2, False)])
async def test_unverified_seller_uses_repository_threshold(images_qty, expected):
    rules = Mock(spec=ModerationRulesRepository)
    rules.minimum_images_for_unverified_seller.return_value = 2

    assert await ModerationService(rules).has_violation(False, images_qty) is expected


async def test_verified_seller_does_not_need_image_rule():
    rules = Mock(spec=ModerationRulesRepository)

    assert await ModerationService(rules).has_violation(True, 0) is False
    rules.minimum_images_for_unverified_seller.assert_not_called()


async def test_prediction_waits_for_random_delay(monkeypatch, model_sleep):
    uniform = Mock(return_value=1.5)
    monkeypatch.setattr("services.moderation.uniform", uniform)

    await moderation.has_violation(True, 0)

    uniform.assert_called_once_with(0.1, 6.0)
    model_sleep.assert_awaited_once_with(1.5)
