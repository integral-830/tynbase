"""Pure checks of the BM-02.c counter with a made-up server and log dump; no PostgreSQL."""

import re
import unittest

import wal_bytes


def line(size, operation, locator="1663/5/100", image=""):
    return (f"rmgr: Heap        len (rec/tot): {size:6}/{size:6}, tx: 750, lsn: 0/01, prev 0/00, "
            f"desc: {operation} old_xmax: 1, blkref #0: rel {locator} blk 0{image}\n")


class Counter(unittest.TestCase):
    def fake(self, size, operation="HOT_UPDATE", count=wal_bytes.ROWS, image=""):
        state = {}

        def sql(query):
            if found := re.match(r"CREATE TABLE w(\d+)", query):
                state["width"] = int(found[1])
            if query.startswith("SELECT max(pg_column_size"):
                return str(state["width"])
            return "1663/5/100" if query.startswith("SELECT format") else "0/10"

        def waldump(start, end):
            other = line(9999, "HOT_UPDATE", "1663/5/999")
            return other + line(size(state["width"]), operation, image=image) * count

        return wal_bytes.report(sql, waldump)

    def test_every_width_is_judged_against_its_ceiling(self):
        self.assertEqual(self.fake(lambda width: 2 * width + 120)["status"], "match")
        result = self.fake(lambda width: 2 * width + 121)
        self.assertEqual(result["status"], "mismatch")
        self.assertEqual(set(result["widths"]), {"16", "40", "100", "400", "1000"})

    def test_a_row_that_moved_or_carries_an_image_is_not_measured(self):
        for kwargs in ({"operation": "UPDATE"}, {"count": wal_bytes.ROWS - 1}, {"image": " FPW"}):
            self.assertEqual(self.fake(lambda width: 80, **kwargs)["status"], "pending", kwargs)

    def test_pad_lengths_give_the_stated_row_width(self):
        for width in wal_bytes.WIDTHS:
            length = wal_bytes.pad_length(width)
            self.assertEqual(8 + 4 + (1 if length <= 126 else 4) + length, width)


if __name__ == "__main__":
    unittest.main()
