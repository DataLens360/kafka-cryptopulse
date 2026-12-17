from cryptopulse.group_check import evaluate

P = {0, 1, 2}


def test_one_consumer_gets_everything():
    assert evaluate({"c1": [0, 1, 2]}, P) == []


def test_two_consumers_split_2_and_1():
    assert evaluate({"c1": [0, 1], "c2": [2]}, P) == []


def test_three_consumers_one_each():
    assert evaluate({"c1": [0], "c2": [1], "c3": [2]}, P) == []


def test_fourth_consumer_is_idle():
    assert evaluate({"c1": [0], "c2": [1], "c3": [2], "c4": []}, P) == []


def test_double_owner_detected():
    assert any("owned by 2" in p for p in evaluate({"c1": [0, 1], "c2": [1, 2]}, P))


def test_orphan_partition_detected():
    assert any("no owner" in p for p in evaluate({"c1": [0], "c2": [1]}, P))


def test_unbalanced_detected():
    probs = evaluate({"c1": [0, 1, 2], "c2": []}, P)
    assert any("have work" in p for p in probs) and any("uneven" in p for p in probs)
