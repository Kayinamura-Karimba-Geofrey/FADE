from scripts.detection_report import recall_at_fpr


def test_recall_at_fpr_excludes_ties_at_unaffordable_cutoff():
    result = recall_at_fpr([10, 20, 20, 30], [10, 20, 21, 45], budget=0.5)
    assert result["threshold"] == 21
    assert result["fpr"] == 0.25
    assert result["point"] == 0.5


def test_recall_at_fpr_preserves_fraud_above_highest_legitimate_score():
    result = recall_at_fpr([25, 40], [20, 45], budget=0)
    assert result["threshold"] == 41
    assert result["fpr"] == 0
    assert result["point"] == 0.5


def test_recall_at_fpr_requires_both_classes():
    result = recall_at_fpr([], [20, 45])
    assert result["threshold"] is None
    assert result["fpr"] is None
