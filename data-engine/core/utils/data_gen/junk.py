import pyarrow as pa
import numpy as np
from faker import Faker
from datetime import datetime, timedelta, timezone

fake = Faker()

def generate_junk_table(n=1000):
    now = datetime.now(timezone.utc)  # <-- datetime, not string

    return pa.table({
        "id": np.arange(n),
        "event_type": [fake.word() for _ in range(n)],
        "value": np.random.randn(n),
        "event_time": [
            now - timedelta(minutes=int(np.random.randint(0, 10000)))
            for _ in range(n)
        ],
    })
