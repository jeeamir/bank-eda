"""Load test for the transfer pipeline.

Measures two things:
  * POST /transactions          - API latency (request accepted, 202)
  * end-to-end (custom metric)  - time from POST until the transfer reaches a final status
                                  (COMPLETED / FAILED / REJECTED_FRAUD), i.e. the whole
                                  Kafka pipeline: Transaction -> Fraud -> Account -> Transaction

Run (Python venv on the host, services in Docker):
  pip install locust
  locust -f loadtest/locustfile.py --host http://localhost:8001 \
         --headless -u 20 -r 5 -t 60s --csv loadtest/results_3_replicas

Compare with one fraud replica:
  docker compose up -d --scale fraud-service=1
"""
import random
import time

from locust import HttpUser, between, task

# many sender accounts -> keys spread over all 3 partitions.
# Unknown accounts end as FAILED in Account Service, which is fine: we measure the pipeline.
SENDERS = [f"ACC-{n}" for n in range(5000, 5300)]
RECEIVERS = ["ACC-1001", "ACC-1002", "ACC-1003", "ACC-1004"]
FINAL_STATUSES = {"COMPLETED", "FAILED", "REJECTED_FRAUD"}
E2E_TIMEOUT_SEC = 30


class TransferUser(HttpUser):
    wait_time = between(0.1, 0.5)

    @task(4)
    def create_transfer(self):
        self.client.post("/transactions", name="POST /transactions", json={
            "from_account": random.choice(SENDERS),
            "to_account": random.choice(RECEIVERS),
            "amount": random.randint(100, 50_000),
        })

    @task(1)
    def transfer_end_to_end(self):
        start = time.perf_counter()
        resp = self.client.post("/transactions", name="POST /transactions", json={
            "from_account": random.choice(SENDERS),
            "to_account": random.choice(RECEIVERS),
            "amount": random.randint(100, 50_000),
        })
        if resp.status_code != 202:
            return
        tx_id = resp.json()["id"]

        status = None
        while time.perf_counter() - start < E2E_TIMEOUT_SEC:
            r = self.client.get(f"/transactions/{tx_id}", name="GET /transactions/{id}")
            if r.status_code == 200:
                status = r.json()["status"]
                if status in FINAL_STATUSES:
                    break
            time.sleep(0.2)

        elapsed_ms = (time.perf_counter() - start) * 1000
        # report the whole pipeline as its own row in the Locust statistics
        self.environment.events.request.fire(
            request_type="E2E",
            name="transfer -> final status",
            response_time=elapsed_ms,
            response_length=0,
            exception=None if status in FINAL_STATUSES else TimeoutError(f"last status {status}"),
            context={},
        )
