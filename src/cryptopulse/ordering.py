"""Check Kafka ordering guarantees on recorded trades (CRYPTO-24).

Kafka guarantees order ONLY inside one partition. This checker proves it from real data:
- offsets inside a partition are consecutive (no gaps, no repeats)
- per symbol, trade_id never goes backwards in that symbol's partition
- every symbol lives on exactly one partition, and it is the mapped one
"""
from collections import defaultdict


class OrderingChecker:
    def __init__(self, expected_partitions: dict):
        self.expected = expected_partitions
        self.part_count = defaultdict(int)
        self.part_first = {}
        self.part_last = {}
        self.offset_gaps = defaultdict(int)      # partition -> number of offset discontinuities
        self.sym_parts = defaultdict(set)
        self.sym_count = defaultdict(int)
        self.sym_last_id = {}
        self.sym_last_ts = {}
        self.id_regressions = defaultdict(int)   # trade_id went backwards  => ordering broken
        self.duplicates = defaultdict(int)       # same trade_id twice
        self.missing_ids = defaultdict(int)      # skipped ids (expected between producer runs)
        self.ts_regressions = defaultdict(int)   # timestamp went backwards
        self.arrival_sample = []                 # first few (partition, offset, symbol)

    def feed(self, partition: int, offset: int, symbol: str, trade_id: int, ts_ms: int):
        if len(self.arrival_sample) < 12:
            self.arrival_sample.append((partition, offset, symbol))
        self.part_count[partition] += 1
        if partition in self.part_last and offset != self.part_last[partition] + 1:
            self.offset_gaps[partition] += 1
        self.part_first.setdefault(partition, offset)
        self.part_last[partition] = offset

        self.sym_parts[symbol].add(partition)
        self.sym_count[symbol] += 1
        last_id = self.sym_last_id.get(symbol)
        if last_id is not None:
            if trade_id < last_id:
                self.id_regressions[symbol] += 1
            elif trade_id == last_id:
                self.duplicates[symbol] += 1
            else:
                self.missing_ids[symbol] += trade_id - last_id - 1
        if self.sym_last_ts.get(symbol, 0) > ts_ms:
            self.ts_regressions[symbol] += 1
        self.sym_last_id[symbol] = max(trade_id, last_id or trade_id)
        self.sym_last_ts[symbol] = ts_ms

    def failures(self) -> list:
        problems = []
        for p, n in self.offset_gaps.items():
            if n:
                problems.append(f"partition {p}: {n} offset discontinuities")
        for s, n in self.id_regressions.items():
            if n:
                problems.append(f"{s}: trade_id went backwards {n} times")
        for s, parts in self.sym_parts.items():
            if len(parts) != 1:
                problems.append(f"{s}: found on partitions {sorted(parts)} (expected exactly one)")
            elif s in self.expected and parts != {self.expected[s]}:
                problems.append(f"{s}: on partition {sorted(parts)} but map says {self.expected[s]}")
        return problems
