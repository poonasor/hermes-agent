"""New deliveries follow Bot Chat resets. Already-discovered pins do not move."""
import asyncio

import pytest

from bots import live_delivery
from cron.scheduler_delivery import _deliver_to_bot_chat
from gateway.session_bot import deliver
from persistence.core.errors import AuthorityRefusal
from tests.bots.test_bot_live_owner_delivery import _ready
from tests.gateway.test_session_bot_retry import _admissions, _settle_quietly

pytest_plugins = ['tests.gateway.test_session_bot_retry']


def _reset(bot):
    route = bot.authority.sessions[bot.chat].route
    return bot.authority.runner.session_store.reset_session(route).session_id


@pytest.mark.asyncio
async def test_discovery_tracks_the_latest_reset_but_an_old_pin_is_still_refused(bot):
    original = live_delivery._bot_chat_tip(bot.home)
    assert original == bot.chat
    previous = _reset(bot)
    current = _reset(bot)
    assert current != previous
    assert live_delivery._bot_chat_tip(bot.home) == current
    with pytest.raises(AuthorityRefusal, match='admission_conflict'):
        await deliver(bot.connection, dict(id='a' * 32, profile='default', message='stale', session_id=original))
    assert not _admissions(bot)


@pytest.mark.asyncio
async def test_cron_after_reset_settles_once_on_the_same_logical_chat(bot, monkeypatch):
    # Replace endpoint discovery and the socket, not the sender, gateway, FIFO or receipt store.
    monkeypatch.setattr('hermes_cli.gateway_runtime.discover_gateway_endpoint', _ready('fixture'))
    loop = asyncio.get_running_loop()

    def relay(home, params):
        return asyncio.run_coroutine_threadsafe(deliver(bot.connection, params), loop).result(timeout=10)

    monkeypatch.setattr(live_delivery, 'authority_delivery', relay)
    _reset(bot)
    job: dict = dict(id='digest', name='Digest', execution_id='scheduled-run')
    first = await asyncio.to_thread(_deliver_to_bot_chat, job, 'report', '')
    await _settle_quietly(bot)
    assert len(_admissions(bot)) == 1, first
    assert await asyncio.to_thread(_deliver_to_bot_chat, job, 'report', '') is None
    assert job['_bot_chat_delivery_receipts']['bot-chat:(own)']['status'] == 'settled'
    assert len(_admissions(bot)) == 1
