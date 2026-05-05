import pyarrow as pa
import numpy as np
from faker import Faker
from datetime import datetime, timedelta

fake = Faker()

def generate_junk_table(n=1000):
    now = datetime.utcnow()

    return pa.table({
        "id": np.arange(n),
        "event_type": [fake.word() for _ in range(n)],
        "value": np.random.randn(n),
        "event_time": [
            now - timedelta(minutes=np.random.randint(0, 10000))
            for _ in range(n)
        ],
    })
