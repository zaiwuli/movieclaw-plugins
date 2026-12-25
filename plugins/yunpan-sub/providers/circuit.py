"""One circuit per provider. Nested TG requests share one search outcome."""
import math
import time
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from email.utils import parsedate_to_datetime

import httpx
from yunpan_sources import ProviderError

current_attempt = ContextVar('provider_attempt', default=None)


def retry_seconds(header):
    value = str(header or '').strip()[:128]
    try:
        seconds = int(value) if value.isdigit() else math.ceil(parsedate_to_datetime(value).timestamp() - time.time())
    except (ValueError, OverflowError, TypeError, OSError):
        return 60
    return min(300, max(5, seconds))


@dataclass
class Attempt:
    circuit: 'Circuit'
    generation: int
    failed: bool = False
    retry: int = 0
    contacted: bool = False

    def check(self):
        if self.retry or self.generation != self.circuit.generation:
            raise ProviderError('片源熔断冷却中，请稍后重试')

    def status(self, status, header=''):
        self.contacted = True
        if status == 429:
            self.retry = max(self.retry, retry_seconds(header))
        if status in (408, 429) or status >= 500:
            self.failed = True

    def exception(self, exc):
        if isinstance(exc, (TimeoutError, ConnectionError, httpx.TransportError)):
            self.failed = True
        elif isinstance(exc, httpx.HTTPStatusError):
            self.status(exc.response.status_code, exc.response.headers.get('Retry-After'))
        elif isinstance(exc, ProviderError) and str(exc).startswith('HTTP ') and str(exc)[5:].isdigit():
            if not self.retry:
                self.status(int(str(exc)[5:]))


class Circuit:
    def __init__(self, name, activity):
        self.name, self.activity = name, activity
        self.failures = self.until = self.opens = 0
        self.probing = False
        self.generation = 0

    def snapshot(self):
        remaining = max(0, math.ceil(self.until - time.monotonic()))
        return dict(circuit_state='open' if remaining else 'half_open' if self.opens else 'closed',
                    consecutive_failures=self.failures, cooldown_remaining_seconds=remaining)

    def reset(self):
        self.generation += 1
        self.failures = self.until = self.opens = 0
        self.probing = False

    @asynccontextmanager
    async def search(self, readonly=False):
        state = self.snapshot()['circuit_state']
        if state == 'open' or self.probing or (readonly and state == 'half_open'):
            raise ProviderError('片源熔断冷却中，请稍后重试')
        probe = state == 'half_open'
        self.probing = probe
        generation = self.generation
        outcome = Attempt(self, generation)
        token = current_attempt.set(outcome)
        success = False
        try:
            yield outcome
            success = True
        except Exception as exc:
            outcome.exception(exc)
            raise
        finally:
            current_attempt.reset(token)
            if generation == self.generation and not readonly:
                self.probing = False
                if outcome.failed:
                    self.failures += 1
                    if self.failures >= 3 or outcome.retry or probe:
                        delay = outcome.retry or (60, 180, 300)[min(self.opens, 2)]
                        self.until = time.monotonic() + delay
                        self.opens += 1
                        self.generation += 1  # Ignore stale completions from earlier concurrent searches.
                        await self.activity.record('circuit_open', provider=self.name, cooldown=delay, level='warn')
                elif success or outcome.contacted:
                    self.failures = 0
                    if probe and success:
                        self.reset()
                        await self.activity.record('circuit_closed', provider=self.name)
