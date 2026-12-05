"""How the gRPC channel chooses a gateway, and measures one."""

from __future__ import annotations

import asyncio
import random
import unittest
from collections import Counter
from unittest import mock

try:
    from thunder_sandbox.channels import grpc_channel as direct
except ImportError:  # grpcio and protobuf, dependencies of the package
    direct = None  # type: ignore[assignment]

MIB = 1 << 20


def probe(name: str, total_sec: float, load: int = 0, *, serving: bool = True) -> object:
    assert direct is not None
    return direct._Probe(mock.Mock(address=name), total_sec, load, serving)


def chosen(probes: list[object], seed: int = 0) -> str | None:
    assert direct is not None
    result = direct._choose(probes, random.Random(seed))  # type: ignore[arg-type]
    return None if result is None else result.connection.address


def tally(probes: list[object], draws: int = 4000) -> Counter[str | None]:
    assert direct is not None
    rng = random.Random(1)
    picks: Counter[str | None] = Counter()
    for _ in range(draws):
        result = direct._choose(probes, rng)  # type: ignore[arg-type]
        picks[None if result is None else result.connection.address] += 1
    return picks


@unittest.skipIf(direct is None, "needs grpcio and protobuf installed")
class ChooseTest(unittest.TestCase):
    def test_none_serving_chooses_nothing(self) -> None:
        self.assertIsNone(chosen([probe("a", 0.01, serving=False)]))
        self.assertIsNone(chosen([]))

    def test_a_nearer_gateway_beyond_the_band_wins_despite_its_load(self) -> None:
        # 10 ms vs 20 ms: the band is 2 ms, so only the nearer is a candidate.
        # Its load is far higher, but under the 64 MiB ceiling.
        probes = [probe("near", 0.010, load=60 * MIB), probe("far", 0.020, load=0)]
        self.assertEqual(tally(probes), Counter({"near": 4000}))

    def test_the_band_is_relative_to_the_nearest(self) -> None:
        # 100 ms: the band is 20 ms, so 115 ms is a candidate and 125 ms isn't.
        probes = [
            probe("near", 0.100, load=50 * MIB),
            probe("inside", 0.115, load=0),
            probe("outside", 0.125, load=0),
        ]
        picks = tally(probes)
        self.assertEqual(picks["outside"], 0)
        self.assertGreater(picks["inside"], picks["near"])

    def test_within_the_band_the_less_loaded_wins_three_times_in_four(self) -> None:
        probes = [probe("busy", 0.010, load=10 * MIB), probe("idle", 0.011, load=MIB)]
        picks = tally(probes)
        self.assertAlmostEqual(picks["idle"] / 4000, 0.75, delta=0.03)

    def test_equal_loads_are_chosen_about_equally(self) -> None:
        probes = [probe(name, 0.010) for name in "abc"]
        picks = tally(probes)
        for name in "abc":
            self.assertAlmostEqual(picks[name] / 4000, 1 / 3, delta=0.04)

    def test_an_overloaded_gateway_is_never_chosen_even_if_nearest(self) -> None:
        # Ceiling: 4 × 10 MiB + 64 MiB = 104 MiB.
        probes = [probe("swamped", 0.001, load=105 * MIB), probe("ok", 0.050, load=10 * MIB)]
        self.assertEqual(tally(probes), Counter({"ok": 4000}))
        probes = [probe("busy", 0.001, load=104 * MIB), probe("ok", 0.050, load=10 * MIB)]
        self.assertEqual(tally(probes), Counter({"busy": 4000}))

    def test_a_lone_candidate_uses_no_randomness(self) -> None:
        rng = mock.Mock(spec=random.Random)
        assert direct is not None
        result = direct._choose([probe("a", 0.01), probe("b", 0.5)], rng)  # type: ignore[list-item]
        assert result is not None
        self.assertEqual(result.connection.address, "a")
        rng.choice.assert_not_called()


@unittest.skipIf(direct is None, "needs grpcio and protobuf installed")
class ProbeTest(unittest.IsolatedAsyncioTestCase):
    def channel(self) -> object:
        assert direct is not None
        channel = object.__new__(direct.GRPCChannel)
        channel._info = lambda: mock.Mock(id="sbx-1")  # type: ignore[attr-defined]
        return channel

    async def test_the_handshake_is_left_out_of_the_round_trip(self) -> None:
        assert direct is not None
        connection = mock.Mock()
        connection.channel.channel_ready = mock.AsyncMock()
        connection.channel.close = mock.AsyncMock()
        connection.gateway.Probe = mock.AsyncMock(
            return_value=mock.Mock(server_time_sec=0.01, backend_rtt_sec=0.004, load=7, serving=True)
        )
        # Deadline at 0, connected at 3 s (the handshake), answered at 3.05 s.
        clock = mock.Mock(monotonic=mock.Mock(side_effect=[0.0, 3.0, 3.05]))
        with mock.patch.object(direct, "time", clock):
            result = await self.channel()._probe(connection, ())  # type: ignore[attr-defined]
        assert result is not None
        self.assertAlmostEqual(result.total_sec, 0.05 - 0.01 + 0.004)
        self.assertEqual(result.load, 7)
        # The Probe gets what is left of the 5 s.
        self.assertAlmostEqual(connection.gateway.Probe.await_args.kwargs["timeout"], 2.0)

    async def test_a_gateway_that_never_connects_is_unreachable(self) -> None:
        assert direct is not None
        connection = mock.Mock()
        connection.channel.channel_ready = mock.AsyncMock(side_effect=asyncio.TimeoutError)
        connection.channel.close = mock.AsyncMock()
        result = await self.channel()._probe(connection, ())  # type: ignore[attr-defined]
        self.assertIsNone(result)
        # Left open: other calls may be using it; the caller decides.
        connection.channel.close.assert_not_awaited()
        connection.gateway.Probe.assert_not_called()


if __name__ == "__main__":
    unittest.main()
