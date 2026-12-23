"""
A small shop's background work. Try it from this folder:

    python shop.py                   put some jobs in the queue
    jobq worker shop                 do them (in another terminal)
    jobq dashboard                   watch
"""

import random
import time

from jobq import Jobq, Retry

app = Jobq("jobs.db")


@app.task(tries=4, timeout=10, first_wait=2)
def send_receipt(order: int, email: str) -> str:
    time.sleep(random.uniform(0.2, 1.5))
    if random.random() < 0.3:
        raise ConnectionError("the mail server didn't answer")
    return f"receipt {order} sent"


@app.task(tries=10)
def ask_payment_status(order: int) -> str:
    if random.random() < 0.4:
        raise Retry(3, "still pending")
    return "paid"


@app.task(tries=2, timeout=3)
def shrink_picture(name: str) -> dict[str, int]:
    time.sleep(8 if name == "huge.tiff" else 0.5)  # this one never makes it
    return {"width": 1200, "height": 800}


@app.every("*/2 * * * *", "Africa/Nairobi")
@app.task()
def count_stock() -> int:
    return random.randint(80, 120)


if __name__ == "__main__":
    for order in range(1, 11):
        send_receipt.send(order, email=f"customer{order}@example.com")
        ask_payment_status.later(delay=order / 2, key=f"payment-{order}")(order)
    for name in ("shoes.jpg", "bag.jpg", "huge.tiff"):
        shrink_picture.send(name)
    print("Put 23 jobs in the queue. Now run: jobq worker shop")
