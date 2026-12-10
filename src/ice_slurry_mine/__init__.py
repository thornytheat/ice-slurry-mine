"""Deep-shaft coal mine ice-slurry cooling pipeline segment aggregation engine."""

from ice_slurry_mine.pipeline import (
    QUARANTINE_ACTION,
    RELEASE_ACTION,
    CoolingAlignmentPipeline,
    ShiftRecompute,
    recompute_shift,
)

__version__ = "0.2.0"
__all__ = [
    "CoolingAlignmentPipeline",
    "QUARANTINE_ACTION",
    "RELEASE_ACTION",
    "ShiftRecompute",
    "recompute_shift",
    "__version__",
]
