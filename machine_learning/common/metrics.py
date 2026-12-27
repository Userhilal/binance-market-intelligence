"""Accuracy, precision, recall and F1 from confusion counts, for both ML branches."""


def classification_metrics(counts):
    rows, positives, tp, fp, fn = (counts[k] for k in ("rows", "positives", "tp", "fp", "fn"))
    if not rows or positives != tp + fn or rows < tp + fp + fn:
        raise ValueError("Inconsistent classification counts.")
    return counts | {
        "tn": rows - tp - fp - fn,
        "accuracy": (rows - fp - fn) / rows,
        "prevalence": positives / rows,
        "precision": tp / (tp + fp) if tp + fp else None,
        "recall": tp / (tp + fn) if tp + fn else None,
        "f1": 2 * tp / (2 * tp + fp + fn) if 2 * tp + fp + fn else None,
    }
