"""Command delivery tests for the MQTT (Econiq) coordinator.

They run the real coordinator and paho against a small broker that, like the
unit, never acknowledges a QoS 1 publish.
"""

import asyncio
import socket
import threading
import time
from unittest.mock import patch

import paho.mqtt.client as paho
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.ventaxia_ha import mqtt_coordinator as mc
from custom_components.ventaxia_ha.const import (
    CONF_HOST,
    CONF_IDENTITY,
    CONF_PORT,
    CONF_PSK_KEY,
    CONF_WIFI_DEVICE_ID,
    DOMAIN,
)

DEVICE = "TEST-1"


class NoAckBroker:
    """Accepts connections and records publishes, but never sends a PUBACK."""

    def __init__(self) -> None:
        self.server = socket.create_server(("127.0.0.1", 0))
        self.port = self.server.getsockname()[1]
        self.refuse = False
        self.conns: list[socket.socket] = []
        self.received: list[tuple[str, str]] = []
        self.threads: list[threading.Thread] = []
        self._spawn(self._accept)

    def _spawn(self, target, *args) -> None:
        thread = threading.Thread(target=target, args=args, daemon=True)
        self.threads.append(thread)
        thread.start()

    def _accept(self) -> None:
        while True:
            try:
                conn, _ = self.server.accept()
            except OSError:
                return
            if self.refuse:
                conn.close()
                continue
            self._spawn(self._serve, conn)

    def _serve(self, conn: socket.socket) -> None:
        stream = conn.makefile("rb")
        try:
            while head := stream.read(1):
                length = shift = 0
                while True:
                    byte = stream.read(1)[0]
                    length |= (byte & 127) << shift
                    shift += 7
                    if byte < 128:
                        break
                body = stream.read(length)
                kind = head[0] >> 4
                if kind == 1:
                    conn.sendall(b"\x20\x02\x00\x00")
                    self.conns.append(conn)
                elif kind == 12:
                    conn.sendall(b"\xd0\x00")
                elif kind == 3:
                    end = 2 + int.from_bytes(body[:2])
                    start = end + (2 if head[0] & 6 else 0)
                    topic = body[2:end].decode().removeprefix(f"{DEVICE}/")
                    self.received.append((topic, body[start:].decode()))
        except (OSError, IndexError):
            pass

    def drop(self) -> None:
        self.conns[-1].shutdown(socket.SHUT_RDWR)

    def close(self) -> None:
        # shutdown() wakes the threads blocked in accept() and read().
        for sock in (self.server, *self.conns):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()
        for thread in self.threads:
            thread.join(2)


async def wait_for(condition, timeout=6.0) -> None:
    end = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < end, "timed out"
        await asyncio.sleep(0.02)


@pytest.fixture
def broker(socket_enabled):
    broker = NoAckBroker()
    yield broker
    broker.close()


@pytest.fixture
async def coordinator(hass, broker):
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={
            CONF_HOST: "127.0.0.1",
            CONF_PORT: broker.port,
            CONF_IDENTITY: "x",
            CONF_PSK_KEY: "x",
            CONF_WIFI_DEVICE_ID: DEVICE,
        },
    )
    coord = mc.VentAxiaMqttCoordinator(hass, entry)
    with patch.object(paho.Client, "tls_set_context"):
        await coord.async_start()
    await wait_for(lambda: coord._connected)
    yield coord
    broker.close()  # frees a network thread that is stuck in loop_stop()
    await coord.async_stop()


async def test_commands_are_not_replayed_on_reconnect(coordinator, broker):
    coordinator.set_override(3, "01:00:00")
    coordinator.set_override(0, "00:00:00")
    await wait_for(lambda: len(broker.received) == 2)
    broker.received.clear()
    broker.drop()
    await wait_for(lambda: len(broker.conns) == 2)
    await asyncio.sleep(0.5)
    assert broker.received == []


async def test_offline_sends_only_the_latest_command_once(coordinator, broker):
    broker.refuse = True
    broker.drop()
    await wait_for(lambda: not coordinator._connected)
    coordinator.set_override(3, "00:15:00")
    coordinator.set_override(2, "00:15:00")
    coordinator.set_default_airflow("Low")
    broker.refuse = False
    await wait_for(lambda: len(broker.received) >= 2)
    await asyncio.sleep(0.3)
    expected = [("vent/daf/wr", "1"), ("vent/uo", '{"gtm": 2, "treq": "00:15:00"}')]
    assert sorted(broker.received) == expected
    broker.drop()
    await wait_for(lambda: len(broker.conns) == 3)
    await asyncio.sleep(0.3)
    assert len(broker.received) == 2


async def test_stale_offline_command_is_dropped(coordinator, broker, hass):
    broker.refuse = True
    broker.drop()
    await wait_for(lambda: not coordinator._connected)
    coordinator.set_override(3, "00:15:00")
    assert coordinator.override_ends_at is not None
    with patch.object(mc, "PENDING_COMMAND_TTL", -1):
        broker.refuse = False
        await wait_for(lambda: len(broker.conns) == 2)
        await asyncio.sleep(0.3)
    assert broker.received == []
    assert coordinator._local_override_end is None


async def test_many_commands_all_arrive(coordinator, broker):
    for i in range(30):
        coordinator.set_override(3, f"00:{i:02}:00")
    await wait_for(lambda: len(broker.received) == 30, 3)


async def test_stop_does_not_block_the_event_loop(coordinator, broker):
    coordinator.set_override(0, "00:00:00")
    await wait_for(lambda: broker.received)
    # Safety net so a regression fails instead of hanging the test run.
    timer = threading.Timer(4, broker.close)
    timer.start()
    start = time.monotonic()
    await coordinator.async_stop()
    timer.cancel()
    assert time.monotonic() - start < 3
