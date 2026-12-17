"""Check a consumer-group assignment snapshot (CRYPTO-25)."""


def evaluate(assignments: dict, partitions: set) -> list:
    """assignments: {consumer_name: [partition, ...]} for the consumers alive right now.

    Rules Kafka must satisfy once a rebalance has settled:
    - every partition is owned by exactly one consumer in the group
    - at most len(partitions) consumers do work; the rest sit idle with nothing
    - work is spread evenly (counts differ by at most 1)
    """
    problems = []
    owned = [p for parts in assignments.values() for p in parts]
    for p in sorted(set(owned)):
        if owned.count(p) > 1:
            problems.append(f"partition {p} is owned by {owned.count(p)} consumers")
    missing = partitions - set(owned)
    if missing:
        problems.append(f"partitions with no owner: {sorted(missing)}")
    n = len(assignments)
    active = sum(1 for parts in assignments.values() if parts)
    expected_active = min(n, len(partitions))
    if active != expected_active:
        problems.append(f"{active} consumers have work, expected {expected_active}")
    if n:
        sizes = [len(parts) for parts in assignments.values()]
        if max(sizes) - min(sizes) > 1:
            problems.append(f"uneven assignment: sizes {sorted(sizes)}")
    return problems
