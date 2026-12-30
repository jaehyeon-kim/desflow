"""The shop of review_orders.py, with a source of its own.

Keep review_orders.py in the same folder.
Run it with: python batch_reviewer.py
"""

from review_orders import review, shop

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
    shop(BatchReviewer()).run()
