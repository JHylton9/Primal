"""Phase 3 - Gold: star schema and operational analytics."""

from primal.gold.analytics import run_analytics
from primal.gold.build import build

# The supported entry points for building and querying Gold.

__all__ = ["build", "run_analytics"]
