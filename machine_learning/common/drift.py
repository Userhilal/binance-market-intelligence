"""Population Stability Index between a training reference and recent live values."""
import math

import numpy as np

# Below 0.1 stable, 0.1-0.25 moderate, above 0.25 strong: the usual reading of PSI.
STRONG_DRIFT = 0.25


def shares(values, edges):
    """Share of values in each interval delimited by the reference edges."""
    values = np.asarray(values, dtype=float)
    if not len(values) or not np.isfinite(values).all():
        raise ValueError("Drift needs finite observed values")
    return np.bincount(np.searchsorted(edges, values, side="right"), minlength=len(edges) + 1) / len(values)


def psi(reference, observed, floor=1e-4):
    """Compare two share vectors; floor avoids an infinite index for an empty interval."""
    if len(reference) != len(observed) or not math.isclose(sum(reference), 1, abs_tol=1e-6):
        raise ValueError("Incompatible drift references")
    expected, actual = (np.maximum(np.asarray(s, dtype=float), floor) for s in (reference, observed))
    return float(np.sum((actual - expected) * np.log(actual / expected)))
