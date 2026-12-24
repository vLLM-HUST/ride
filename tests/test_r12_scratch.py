import unittest
from examples.r12_scratch import audit_trial


class Scratch(unittest.TestCase):
    def test_private_pages(self):
        common = dict(formal=False, release_authorized=False, clock_eligible=False)
        pairs = [dict(prefix=[256]*200, matches=200)]*3
        observation = dict(common, pairs=pairs, source="trial")
        move = dict(wave=1, position=1024, row=1, block=33, slot=4224)
        counts = dict(prefix_positions=42, owned=42, excess=0)
        item = dict(redirected=[move], capacity=32, counts=counts, records=[])
        doc = dict(common, rounds=[item]*3, mode="guard", audit="trial",
                   eligible_as_baseline=False, denominator_certified=False, kv_payload_verified=False)
        self.assertFalse(audit_trial(doc, observation)["denominator_certified"])
        with self.assertRaises(ValueError):
            audit_trial(dict(doc, eligible_as_baseline=True), observation)
        for bad in ([], [move, move], [dict(move, block=31)], [dict(move, position=1023)]):
            with self.assertRaises(ValueError):
                audit_trial(dict(doc, rounds=[dict(item, redirected=bad)]*3), observation)
