from copy import deepcopy
from unittest import TestCase

from examples.r12_roots import entry_summary, matrix_components, verify_origins


class EntryEvidence(TestCase):
    def setUp(self):
        meta = dict(source="s", audit="a", binding="b", formal=False, clock_eligible=False,
                    release_authorized=False, denominator_certified=False, mode="entry")
        parts = matrix_components(4, 2, 2, 9)
        row = dict(known_kv=4, full=2, vocabulary=2, pairs=9, roots=2, additional_producers=0,
                   excess=dict(unseen=1, unseen_sensitive=1), unresolved_slots=1,
                   known_matrix_components=parts, known_matrix_sum=sum(parts.values()),
                   denominator_certified=False, missing_replaced=False)
        self.report = dict(meta, rounds=[row]*3)
        self.binding = dict(meta, rounds=[dict(retained=51200, retained_first_drafts=1, retained_second_drafts=1)]*3)
        self.physical = dict(meta, rounds=[dict(counts=dict(excess=1))]*3)
        self.entry = dict(meta, rounds=[dict(entry=dict(unseen_kept=1, unseen_kept_entry_equal=1,
                                                        unseen_kept_sensitive=1),
                                             closure_rejected="unqualified second extent",
                                             metrics=dict(retained_extra_unseen=1))]*3)
        self.output = dict(source="a", clock_eligible=False, pairs=[dict(matches=200, prefix=[256]*200)]*3)

    def test_not_a_denominator(self):
        args = [self.report, self.binding, self.physical, self.entry, self.output]
        result = entry_summary(*args)
        self.assertEqual(result["entry"][0]["nonzero"], 1)
        self.assertIsNone(result["efficiency_percent"])
        self.assertFalse(result["denominator_certified"] or result["release_authorized"])
        for key in ("unseen_kept_entry_equal", "unseen_kept_sensitive", "unseen_kept"):
            trial = deepcopy(args)
            trial[3]["rounds"][0]["entry"][key] = 0
            with self.assertRaises(ValueError):
                entry_summary(*trial)
        self.report["rounds"][0]["missing_replaced"] = True
        with self.assertRaises(ValueError):
            entry_summary(*args)

    def test_bind_producers(self):
        self.report["mode"] = self.physical["mode"] = "origin"
        src = dict(capture="s", formal=False, release_authorized=False, denominator_certified=False,
                   rounds=[dict(round=n, compared=1, layer=["draft"], prewarm_zero=[True, True], warm_calls=2,
                                counts=dict(warmup=1, warmup_nonzero=1, warmup_sensitive=1))
                           for n in range(1, 4)])
        args = [self.report, self.binding, self.physical, self.entry, self.output, src]
        result = verify_origins(*args)
        self.assertFalse(result["denominator_certified"] or result["release_authorized"])
        self.assertEqual(result["origin"][0]["external_writes"], 1)
        src["rounds"][0]["layer"] = []
        self.assertEqual(verify_origins(*args)["origin"][0]["unresolved"], 1)
        for key in ("warmup", "warmup_nonzero", "warmup_sensitive"):
            trial = deepcopy(args)
            trial[-1]["rounds"][1]["counts"][key] = 0
            with self.assertRaises(ValueError):
                verify_origins(*trial)
        src["rounds"][0]["counts"] = dict(earlier_round=1, earlier_round_nonzero=1, earlier_round_sensitive=1)
        with self.assertRaises(ValueError):
            verify_origins(*args)

    def test_linked_work(self):
        from examples.r12_roots import check_linked_work
        self.report.update(config="c", tool="t", tool2="t2")
        data = deepcopy(self.report)
        for item in data["rounds"]:
            components = {**item["known_matrix_components"], "target_vocabulary": 1,
                          "target_causal_qk_av": 2, "target_gdn_recurrence": 3, "target_active_expert": 4,
                          "target.moe_router": 5, "draft.full_moe_router": 6}
            item.update(components=components, requests=200, target_inputs=500, target_final=600,
                        prefill=[10, 20], external_production_included=False, necessary_work_certified=False,
                        efficiency_percent=None, conditional_totals=[sum(components.values())+v for v in (10, 20)])
        self.assertFalse(check_linked_work(self.report, data)["denominator_certified"])
        for key, bad in (("target_inputs", 601), ("efficiency_percent", 0), ("conditional_totals", [1, 2]),
                         ("necessary_work_certified", True), ("external_production_included", True)):
            trial = deepcopy(data)
            trial["rounds"][0][key] = bad
            with self.assertRaises(ValueError):
                check_linked_work(self.report, trial)
