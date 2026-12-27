"""The shop of review_orders_low_level.py, with a source of its own.

Keep review_orders_low_level.py in the same folder.
Run it with: python batch_reviewer_low_level.py
"""

from review_orders_low_level import review, run

from desflow import BaseDecisions


# --8<-- [start:own]
class BatchReviewer(BaseDecisions):
    """Answers all waiting requests in one step, as a model that takes batches does."""

    async def run(self, requests, answer):
        while True:
            batch = [await requests.get()]
            while not requests.empty():
                batch.append(requests.get_nowait())
            for request in batch:
                answer(request["id"], review(request))


# --8<-- [end:own]

if __name__ == "__main__":
    run(BatchReviewer())
