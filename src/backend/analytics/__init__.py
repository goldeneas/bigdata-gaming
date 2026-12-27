"""Analytics framework: AnalyticsService (one cached computation) and
AnalyticsExecutor (cache-or-compute). The concrete services live in
``services/``."""

from .executor import AnalyticsExecutor
from .service import AnalyticsService

__all__ = ["AnalyticsExecutor", "AnalyticsService"]
