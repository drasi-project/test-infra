#!/usr/bin/env python3
# Copyright 2026 The Drasi Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Compare nexmark-generator output with the official Java generator's.

    compare.py OURS.jsonl JAVA.jsonl

Exact checks (deterministic upstream): event_id, event_type, person and auction
id, and dateTime on every line. Statistics (upstream's values are unseeded, so
they can only match statistically): printed side by side as a Markdown table.
Exits with status 1 on any structural mismatch.
"""

import json
import sys

# Upstream's proportions (person, auction, total) and hot channels.
P, A, T = 1, 3, 50
HOT = ("Google", "Facebook", "Baidu", "Apple")


def last_person(e):
    epoch, offset = divmod(e, T)
    return epoch * P + (P - 1 if offset >= P else offset)


def last_auction(e):
    epoch, offset = divmod(e, T)
    if offset < P:
        epoch, offset = epoch - 1, A - 1
    elif offset >= P + A:
        offset = A - 1
    else:
        offset -= P
    return epoch * A + offset


def percentile(xs, q):
    return xs[min(len(xs) - 1, int(q * len(xs)))]


class Stats:
    def __init__(self):
        self.count = {"person": 0, "auction": 0, "bid": 0}
        self.size = {"person": 0, "auction": 0, "bid": 0}
        self.ids = {k: [None, None] for k in
                    ("person.id", "auction.id", "bid.auction", "bid.bidder", "auction.seller")}
        self.prices, self.categories = [], {}
        self.hot_channel = self.hot_auction = self.hot_bidder = 0
        self.length = [None, None]

    def span(self, key, v):
        lo, hi = self.ids[key]
        self.ids[key] = [v if lo is None else min(lo, v), v if hi is None else max(hi, v)]

    def add(self, r):
        t = r["event_type"]
        x = r[t]
        e = r["event_id"]
        self.count[t] += 1
        # Sizes as upstream accounts them (the generators' byte-size targets).
        if t == "person":
            self.size[t] += 8 + sum(len(x[k]) for k in
                                    ("name", "emailAddress", "creditCard", "city", "state", "extra"))
            self.span("person.id", x["id"])
        elif t == "auction":
            self.size[t] += 8 + len(x["itemName"]) + len(x["description"]) + 40 + len(x["extra"])
            self.span("auction.id", x["id"])
            self.span("auction.seller", x["seller"])
            self.categories[x["category"]] = self.categories.get(x["category"], 0) + 1
            d = x["expires"] - x["dateTime"]
            self.length = [d if self.length[0] is None else min(self.length[0], d),
                           d if self.length[1] is None else max(self.length[1], d)]
        else:
            self.size[t] += 32 + len(x["extra"])
            self.span("bid.auction", x["auction"])
            self.span("bid.bidder", x["bidder"])
            self.prices.append(x["price"])
            self.hot_channel += x["channel"] in HOT
            self.hot_auction += x["auction"] == (last_auction(e) // 100) * 100 + 1000
            self.hot_bidder += x["bidder"] == (last_person(e) // 100) * 100 + 1 + 2000

    def rows(self):
        bids = self.count["bid"]
        self.prices.sort()
        out = [(f"count {k}", v) for k, v in self.count.items()]
        out += [(f"avg size {k}", round(self.size[k] / self.count[k], 1)) for k in self.count]
        out += [(f"{k} min..max", f"{lo}..{hi}") for k, (lo, hi) in self.ids.items()]
        out += [(f"price p{int(q * 100)}", percentile(self.prices, q)) for q in (0.1, 0.5, 0.9)]
        auctions = self.count["auction"]
        out += [(f"category {c} share", round(n / auctions, 4))
                for c, n in sorted(self.categories.items())]
        out += [("hot channel share", round(self.hot_channel / bids, 4)),
                ("hot auction share", round(self.hot_auction / bids, 4)),
                ("hot bidder share", round(self.hot_bidder / bids, 4)),
                ("expires - dateTime min..max ms", f"{self.length[0]}..{self.length[1]}")]
        return out


def structure(r):
    x = r[r["event_type"]]
    return (r["event_id"], r["event_type"], x.get("id") if r["event_type"] != "bid" else None,
            x["dateTime"])


def main(ours_path, java_path):
    ours, java = Stats(), Stats()
    lines = mismatches = 0
    with open(ours_path) as fo, open(java_path) as fj:
        for lo, lj in zip(fo, fj, strict=True):
            ro, rj = json.loads(lo), json.loads(lj)
            if structure(ro) != structure(rj):
                if mismatches == 0:
                    print(f"FIRST MISMATCH at line {lines + 1}: ours {structure(ro)} "
                          f"java {structure(rj)}")
                mismatches += 1
            ours.add(ro)
            java.add(rj)
            lines += 1
    print(f"lines compared: {lines:,}; structural mismatches: {mismatches}\n")
    print("| Statistic | Ours | Java |\n|---|---|---|")
    for (name, a), (_, b) in zip(ours.rows(), java.rows()):
        print(f"| {name} | {a} | {b} |")
    return 1 if mismatches else 0


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1], sys.argv[2]))
