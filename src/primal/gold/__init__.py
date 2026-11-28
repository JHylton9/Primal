"""Phase 3 - Gold: star schema and operational analytics."""

from primal.gold.analytics import run_analytics
from primal.gold.build import build

# So these are the supposrted entry point for building and querying Gold.

__all__ = ["build", "run_analytics"]