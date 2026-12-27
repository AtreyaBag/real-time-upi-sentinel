"""The demo for a laptop: every example alert is complete."""

import local_demo
from upi_sentinel import review_queue


def test_the_examples_fill_the_queue(queue):
    review_queue.set_up(queue, "app")
    local_demo.add_examples(queue)
    found = queue.execute("SELECT facts, description_by, payee_category FROM review.alerts")
    alerts = found.fetchall()
    assert len(alerts) == len(local_demo.EXAMPLES)
    assert all(len(facts) >= 2 for facts, _, _ in alerts)
    assert [by for _, by, _ in alerts].count("AI") == 1
