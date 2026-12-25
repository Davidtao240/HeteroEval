import asyncio
from unittest.mock import Mock

import pytest

from app.main import create_app


@pytest.mark.parametrize("endpoint,requested,expected", [
    ("qwen38-27b-p40-lab02-lab", 4, 4),
    ("qwen38-27b-p40-lab02-lab", 16, 8),
    ("qwen38-27b-p40-lab02", 4, 2),
])
def test_endpoint_limit(tmp_path, endpoint, requested, expected):
    runner = create_app(tmp_path / "limits.db").state.runner
    runner.db = Mock()
    runner.db.get_job.return_value = {
        "endpoint_id": endpoint, "prompt_template": "math_cot_boxed",
        "sampling_params": {"concurrency": requested}, "failed_samples": 0,
    }
    runner.db.get_endpoint.return_value = {"id": endpoint}
    runner.db.get_pending_or_failed_samples.return_value = [{} for _ in range(16)]
    runner.resolve_api_key = Mock(return_value="test")
    active = peak = 0

    async def sample(*args):
        nonlocal active, peak
        active += 1
        peak = max(active, peak)
        await asyncio.sleep(0)
        active -= 1

    runner._eval_single_sample = sample
    asyncio.get_event_loop().run_until_complete(runner.run_job("test"))
    assert peak == expected
