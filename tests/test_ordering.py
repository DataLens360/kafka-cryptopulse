from cryptopulse.ordering import OrderingChecker

MAP = {"BTCUSDT": 0, "ETHUSDT": 1}


def test_clean_data_passes_and_counts_gaps_in_ids_as_info():
    c = OrderingChecker(MAP)
    for i, tid in enumerate([10, 11, 12, 20]):          # id jump 12 -> 20 = between producer runs
        c.feed(0, i, "BTCUSDT", tid, 1000 + i)
    c.feed(1, 0, "ETHUSDT", 5, 1000)
    assert c.failures() == []
    assert c.missing_ids["BTCUSDT"] == 7 and c.part_count[0] == 4


def test_offset_gap_detected():
    c = OrderingChecker(MAP)
    c.feed(0, 0, "BTCUSDT", 1, 1)
    c.feed(0, 2, "BTCUSDT", 2, 2)
    assert any("offset discontinuities" in f for f in c.failures())


def test_trade_id_backwards_detected():
    c = OrderingChecker(MAP)
    c.feed(0, 0, "BTCUSDT", 5, 1)
    c.feed(0, 1, "BTCUSDT", 4, 2)
    assert any("went backwards" in f for f in c.failures())


def test_symbol_on_two_partitions_or_wrong_partition_detected():
    c = OrderingChecker(MAP)
    c.feed(0, 0, "BTCUSDT", 1, 1)
    c.feed(1, 0, "BTCUSDT", 2, 2)
    assert any("expected exactly one" in f for f in c.failures())
    d = OrderingChecker(MAP)
    d.feed(1, 0, "BTCUSDT", 1, 1)
    assert any("map says 0" in f for f in d.failures())


def test_independent_offset_sequences_per_partition():
    c = OrderingChecker(MAP)
    c.feed(0, 0, "BTCUSDT", 1, 1)
    c.feed(1, 0, "ETHUSDT", 1, 1)       # offset 0 exists in BOTH partitions: independent sequences
    c.feed(0, 1, "BTCUSDT", 2, 2)
    assert c.failures() == [] and c.part_first == {0: 0, 1: 0}


def test_timestamp_regression_is_counted_not_failed():
    c = OrderingChecker(MAP)
    c.feed(0, 0, "BTCUSDT", 1, 100)
    c.feed(0, 1, "BTCUSDT", 2, 90)
    assert c.ts_regressions["BTCUSDT"] == 1 and c.failures() == []


def test_duplicate_counted():
    c = OrderingChecker(MAP)
    c.feed(0, 0, "BTCUSDT", 1, 1)
    c.feed(0, 1, "BTCUSDT", 1, 1)
    assert c.duplicates["BTCUSDT"] == 1
