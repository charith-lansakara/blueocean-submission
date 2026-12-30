"""Pure per-channel sequencing: no I/O, so every failure case is unit-testable."""

RETRY_S = 1.0  # a RESEND (or its reply) can be lost, so ask again
IDLE_PROBE_S = 5.0  # a lost LAST frame leaves no visible gap, so probe quiet channels


class Channel:
    def __init__(self, last_seq: int, now: float):
        self.next = last_seq + 1
        self.asked_at: float | None = None
        self.seen_at = now

    def accept(self, frame: dict, now: float) -> tuple[bool, int | None]:
        """Return (publish this frame?, sequence to RESEND from or None)."""
        seq = frame["seq"]
        end = frame["new_seq"] if frame["type"] == "GAP_FILL" else seq + 1
        self.seen_at = now
        if end <= self.next:
            return False, None  # duplicate
        if seq > self.next:
            return False, self._ask(now)  # gap
        self.next, self.asked_at = end, None
        return True, None

    def tick(self, now: float) -> int | None:
        if self.asked_at is None and now - self.seen_at < IDLE_PROBE_S:
            return None
        return self._ask(now)

    def _ask(self, now: float) -> int | None:
        if self.asked_at is not None and now - self.asked_at < RETRY_S:
            return None
        self.asked_at = self.seen_at = now
        return self.next
