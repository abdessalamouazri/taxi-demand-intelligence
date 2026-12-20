"""Simulate the operational fleet database (source of the Debezium CDC stream).

Seeds N_DRIVERS fake drivers (personal data generated with Faker), then keeps
updating statuses and phone numbers, hiring and removing drivers.
"""
import os
import random
import time

import psycopg2
from faker import Faker

N_DRIVERS = int(os.getenv("N_DRIVERS", "10000"))
BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]
VEHICLES = ["sedan", "suv", "minivan", "hybrid", "electric"]
STATUSES = ["active", "active", "active", "off_duty", "suspended"]
fake = Faker("en_US")


def new_driver(driver_id: int) -> tuple:
    return (driver_id, fake.name(), fake.phone_number(), f"LIC-{driver_id:06d}",
            random.choice(VEHICLES), random.choice(STATUSES), random.choice(BOROUGHS))


def seed(cur) -> int:
    cur.execute("SELECT COALESCE(MAX(driver_id), 0) FROM drivers")
    max_id = cur.fetchone()[0]
    if max_id == 0:
        rows = [new_driver(i) for i in range(1, N_DRIVERS + 1)]
        cur.executemany("INSERT INTO drivers (driver_id, full_name, phone, license_number,"
                        " vehicle_type, status, home_borough) VALUES (%s,%s,%s,%s,%s,%s,%s)", rows)
        max_id = N_DRIVERS
        print(f"Seeded {N_DRIVERS} drivers", flush=True)
    return max_id


def one_change(cur, max_id: int) -> int:
    action = random.choices(["status", "phone", "hire", "leave"], weights=[80, 15, 4, 1])[0]
    driver_id = random.randint(1, max_id)
    if action == "status":
        cur.execute("UPDATE drivers SET status=%s, updated_at=now() WHERE driver_id=%s",
                    (random.choice(STATUSES), driver_id))
    elif action == "phone":
        cur.execute("UPDATE drivers SET phone=%s, updated_at=now() WHERE driver_id=%s",
                    (fake.phone_number(), driver_id))
    elif action == "hire":
        max_id += 1
        cur.execute("INSERT INTO drivers (driver_id, full_name, phone, license_number, vehicle_type,"
                    " status, home_borough) VALUES (%s,%s,%s,%s,%s,%s,%s)", new_driver(max_id))
    else:
        cur.execute("DELETE FROM drivers WHERE driver_id=%s", (driver_id,))
    return max_id


def main() -> None:
    conn = psycopg2.connect(host="postgres", dbname="fleet", user=os.environ["POSTGRES_USER"],
                            password=os.environ["POSTGRES_PASSWORD"])
    conn.autocommit = True
    with conn.cursor() as cur:
        max_id = seed(cur)
        while True:
            max_id = one_change(cur, max_id)
            time.sleep(float(os.getenv("CHANGE_INTERVAL", "0.5")))


if __name__ == "__main__":
    main()
