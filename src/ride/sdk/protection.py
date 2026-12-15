"""Optional protection for a calibrated, serial, non-preemptible endpoint."""
import math
from .admission import Admission


class ProtectedAdmission(Admission):
    """Only bypass a longer head if its calibrated TTFT is already infeasible.

    Exact input length -> seconds from dispatch to first visible text.
    Outside the calibrated set retain FIFO. Estimates are not guarantees.
    """

    def __init__(self, first_seconds, budget, max_age=1.):
        super().__init__('short', max_age)
        if not math.isfinite(budget) or budget <= 0 or not first_seconds:
            raise ValueError('positive TTFT budget and calibration required')
        self._first = dict(first_seconds)
        for size, seconds in self._first.items():
            if type(size) is not int or size <= 0 or not math.isfinite(seconds) or seconds <= 0:
                raise ValueError('invalid calibration')
        self._budget = budget

    @property
    def revision(self):
        return f'guard@{self.version}' if self.policy == 'short' else super().revision

    def _can_reorder(self, head, age):
        estimate = self._first.get(head.tokens)
        return (super()._can_reorder(head, age) and estimate is not None
                and age + estimate > self._budget)
