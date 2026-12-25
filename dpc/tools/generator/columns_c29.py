"""Own columns of the C29 history (generate_history.py --extend tools/generator/columns_c29.py).

Use only the supplied `rnd`: the data must be the same on every run."""

import random
from typing import Any


def cost_minor(_n: int, rnd: random.Random, row: dict[str, Any]) -> int:
    """Price of a click in kopecks (integers: report and reference must agree exactly); a show costs 0.
    Clicks on the main news site are more expensive."""
    if row["kind"] != "click":
        return 0
    return rnd.randint(40, 300) if row["site"] == "s-news" else rnd.randint(10, 150)
