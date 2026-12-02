"""``sandbox.network``: a sandbox's outbound network policy."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING

from ._common.types import NetworkPolicy
from ._sync import bridge, on_bridge

if TYPE_CHECKING:
    from .sandbox import Sandbox


class Network:
    """A sandbox's network, as ``sandbox.network``: which outbound traffic it
    lets through."""

    def __init__(self, sandbox: Sandbox) -> None:
        self._sandbox = sandbox

    @property
    def policy(self) -> NetworkPolicy:
        """The policy last observed; ``Sandbox.refresh`` updates it."""
        return self._sandbox.info.network_policy

    @on_bridge
    async def update_policy_async(
        self,
        *,
        block_network: bool = False,
        outbound_cidr_allowlist: Sequence[str] | None = None,
        outbound_domain_allowlist: Sequence[str] | None = None,
        timeout_sec: float | None = 300,
    ) -> None:
        """Awaitable form of ``update_policy``."""
        # The sandbox does it, since it reads and replaces the sandbox's state:
        # PATCH the policy, wait for the API to report it enforced, then give
        # the channel its internal hook (after_network_policy_change).
        await self._sandbox._update_network_policy_async(
            block_network=block_network,
            outbound_cidr_allowlist=outbound_cidr_allowlist,
            outbound_domain_allowlist=outbound_domain_allowlist,
            timeout_sec=timeout_sec,
        )

    def update_policy(
        self,
        *,
        block_network: bool = False,
        outbound_cidr_allowlist: Sequence[str] | None = None,
        outbound_domain_allowlist: Sequence[str] | None = None,
        timeout_sec: float | None = 300,
    ) -> None:
        """Replace the whole outbound policy and wait until it is enforced.

        The sandbox must be ready: one still starting, or stopped, raises
        ``ConflictError`` (code ``sandbox_not_ready``). If another update
        replaces this one before it is enforced, ``ConflictError`` (code
        ``sandbox_update_conflict``) says so.

        - ``block_network=True`` blocks all outbound traffic; it can't be
          combined with an allowlist.
        - Neither allowlist given (both None) allows all outbound traffic.
        - Either allowlist given restricts traffic to what the two allow: an
          omitted or empty allowlist then allows nothing of its kind.
        - ``outbound_cidr_allowlist`` takes CIDRs such as ``10.0.0.0/8``.
        - ``outbound_domain_allowlist`` takes ``example.com``,
          ``*.example.com`` (its subdomains) or ``*`` (any name).
        - ``timeout_sec`` bounds the wait for enforcement. Default 300.

        The policy is stored normalized: CIDRs reduced to their network
        address (``10.1.2.3/8`` is ``10.0.0.0/8``), domains lowercased
        without a trailing dot, duplicates dropped, and each list sorted. So
        ``policy`` afterwards can differ from what was passed. An entry that
        isn't a valid CIDR or domain raises ``InvalidRequestError`` before
        anything is sent.

        A timeout or cancellation doesn't undo an update the API accepted.
        """
        bridge().run(self.update_policy_async(
            block_network=block_network,
            outbound_cidr_allowlist=outbound_cidr_allowlist,
            outbound_domain_allowlist=outbound_domain_allowlist,
            timeout_sec=timeout_sec,
        ))

    # Later: port forwarding.
