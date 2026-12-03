"""Example tasks for demos and ``meshweaver submit``.

    meshweaver submit --seed 127.0.0.1:9000 meshweaver.examples:estimate_pi 200000
    meshweaver submit --seed 127.0.0.1:9000 meshweaver.examples:slow_square 7 --repeat 10

Each function runs on whichever peer the router picks, so it must only use
its arguments and the standard library.
"""

from __future__ import annotations

import random
import time


def estimate_pi(samples: int = 100_000, seed: int | None = None) -> float:
    """Monte Carlo estimate of pi: the fraction of random points in the unit
    square that land inside the quarter circle, times 4."""
    rng = random.Random(seed)
    inside = sum(1 for _ in range(int(samples))
                 if rng.random() ** 2 + rng.random() ** 2 <= 1.0)
    return 4.0 * inside / int(samples)


def slow_square(x: float, seconds: float = 2.0) -> float:
    """Sleep, then return x squared. Long enough to kill the worker mid-task."""
    time.sleep(seconds)
    return x * x


def gradient_descent(target: float = 3.0, steps: int = 200, lr: float = 0.1) -> float:
    """Fit w to minimise (w - target)^2 by gradient descent; returns w."""
    w = 0.0
    for _ in range(int(steps)):
        w -= lr * 2 * (w - target)
    return round(w, 6)


def fail(message: str = "this task always fails") -> None:
    """Raise, to show a task error being reported (and not re-routed)."""
    raise RuntimeError(message)
