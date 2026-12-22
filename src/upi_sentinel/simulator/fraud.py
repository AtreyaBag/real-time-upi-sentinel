"""The five fraud patterns. Each episode returns its payments, all of which are fraud."""

import math
import random
from datetime import date, timedelta

from .payments import make_payment, round_amount, time_of_day
from .world import CITIES, World, new_device, poisson, rng_for


def distance_km(a: tuple[float, float], b: tuple[float, float]) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (*a, *b))
    h = (
        math.sin((lat2 - lat1) / 2) ** 2
        + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    )
    return 2 * 6371 * math.asin(math.sqrt(h))


def _here(world: World, customer, ts) -> int:
    city = world.city_at(customer, ts)
    return customer.profile_at(ts)["home_city"] if city is None else city


def mule_account(world: World, rng: random.Random, day: date, _honest) -> list[dict]:
    """Many victims pay one account, which then sends most of the money on."""
    mule, exit_account, *victims = rng.sample(world.customers, rng.randint(14, 37))
    start, total, payments = time_of_day(rng, day), 0, []
    for victim in victims:
        ts = start + timedelta(minutes=rng.uniform(0, 120))
        amount = round_amount(rng, rng.lognormvariate(math.log(1800), 0.7))
        payment = make_payment(rng, victim, mule, ts, amount, _here(world, victim, ts))
        total += payment["amount"] if payment["status"] == "SUCCESS" else 0
        payments.append(payment)
    ts = start + timedelta(minutes=120)
    parts = rng.randint(1, 3)
    for _ in range(parts):
        ts += timedelta(minutes=rng.uniform(1, 15))
        amount = round_amount(rng, total * 0.9 / parts)
        city = _here(world, mule, ts)
        payments.append(make_payment(rng, mule, exit_account, ts, amount, city))
    return payments


def rapid_burst(world: World, rng: random.Random, day: date, _honest) -> list[dict]:
    """A taken-over account is drained in many small payments within minutes."""
    victim, *receivers = rng.sample(world.customers, rng.randint(2, 4))
    ts, payments = time_of_day(rng, day), []
    city = _here(world, victim, ts)
    for _ in range(rng.randint(8, 20)):
        amount = round_amount(rng, rng.uniform(99, 1_999))
        payments.append(make_payment(rng, victim, rng.choice(receivers), ts, amount, city))
        ts += timedelta(seconds=rng.uniform(5, 40))
    return payments


def device_swap(world: World, rng: random.Random, day: date, _honest) -> list[dict]:
    """The account moves to the fraudster's phone, then large transfers follow."""
    victim, receiver = rng.sample(world.customers, 2)
    device, ts, payments = new_device(rng), time_of_day(rng, day), []
    city = rng.choice([_here(world, victim, ts), rng.randrange(len(CITIES))])
    for _ in range(rng.randint(1, 3)):
        amount = round_amount(rng, rng.uniform(8_000, 90_000))
        payments.append(make_payment(rng, victim, receiver, ts, amount, city, device=device))
        ts += timedelta(minutes=rng.uniform(1, 12))
    return payments


def collect_scam(world: World, rng: random.Random, day: date, _honest) -> list[dict]:
    """The victim approves a payment request, believing it is a refund or a prize."""
    victim, ts = rng.choice(world.customers), time_of_day(rng, day)
    active = [m for m in world.scams if m.onboarded_at <= ts][-3:]
    if not active:
        return []
    amount = rng.choice([rng.uniform(900, 9_000), rng.choice([1_999, 2_999, 4_999, 9_999])])
    city = _here(world, victim, ts)
    return [make_payment(rng, victim, rng.choice(active), ts, amount, city, collect=True)]


def impossible_travel(world: World, rng: random.Random, day: date, honest) -> list[dict]:
    """Minutes after a real payment, the same account pays from a city hundreds of km away."""
    if not honest:
        return []
    anchor = rng.choice(honest)
    origin = (anchor["lat"], anchor["lon"])
    far = [i for i, c in enumerate(CITIES) if distance_km(origin, (c[1], c[2])) > 700]
    victim = world.by_vpa[anchor["payer_vpa"]]
    receiver = rng.choice([c for c in rng.sample(world.customers, 2) if c is not victim])
    city, ts = rng.choice(far), anchor["event_ts"]
    device = rng.choice([anchor["device_id"], new_device(rng)])
    payments = []
    for _ in range(rng.randint(1, 2)):
        ts += timedelta(minutes=rng.uniform(4, 25))
        amount = round_amount(rng, rng.uniform(1_500, 30_000))
        payments.append(make_payment(rng, victim, receiver, ts, amount, city, device=device))
    return payments


# Average episodes per day for each customer. Together they make up about 1% of payments.
PATTERNS = {
    mule_account: 0.0002,
    rapid_burst: 0.0005,
    device_swap: 0.0018,
    collect_scam: 0.0030,
    impossible_travel: 0.0016,
}


def fraud_day(world: World, day: date, honest: list[dict]) -> tuple[list[dict], list[dict]]:
    """Fraud payments for one day, and one label for each."""
    payments, labels = [], []
    for pattern, rate in PATTERNS.items():
        name = pattern.__name__
        rng = rng_for(world.config.seed, "fraud", name, day)
        for n in range(poisson(rng, len(world.customers) * rate)):
            episode = pattern(world, rng, day, honest)
            payments += episode
            labels += [
                {"txn_id": p["txn_id"], "pattern": name, "episode_id": f"{name}-{day}-{n}"}
                for p in episode
            ]
    return payments, labels
