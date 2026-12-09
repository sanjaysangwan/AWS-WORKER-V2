from decimal import Decimal


class Orderbook:
    def __init__(self):
        self.yes = {}
        self.no = {}

    def apply_snapshot(self, yes_levels, no_levels):
        self.yes = self._levels(yes_levels)
        self.no = self._levels(no_levels)

    @staticmethod
    def _levels(levels):
        return {Decimal(str(price)): Decimal(str(size))
                for price, size in levels if Decimal(str(size)) > 0}

    def apply_delta(self, side, price, delta):
        book = {"yes": self.yes, "no": self.no}[side]
        new_size = book.get(price, Decimal(0)) + delta
        if new_size <= 0:
            book.pop(price, None)
        else:
            book[price] = new_size

    def best_bid_ask(self):
        yes_bid = max(self.yes, default=None)
        no_bid = max(self.no, default=None)
        return {
            "yes_bid": yes_bid,
            "yes_ask": 1 - no_bid if no_bid is not None else None,
            "no_bid": no_bid,
            "no_ask": 1 - yes_bid if yes_bid is not None else None,
        }

    def to_lists(self, top_n=10):
        return [sorted(book.items(), reverse=True)[:top_n] for book in (self.yes, self.no)]
