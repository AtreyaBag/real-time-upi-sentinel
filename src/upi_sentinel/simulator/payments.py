"""Honest behaviour for one day, including honest payments that look like fraud."""

import random
from datetime import date, datetime, time, timedelta

from .world import CITIES, IST, Customer, Merchant, World, poisson, rng_for

P2M_SHARE = 0.63  # NPCI, October 2026: 16.1 of 25.5 billion payments went to merchants
UPI_LIMIT = 100_000  # Rupees per payment
HOUR_WEIGHTS = [1, 0.5, 0.3, 0.2, 0.3, 1, 3, 5, 7, 8, 8, 8, 9, 9, 7, 6, 7, 9, 11, 12, 11, 8, 5, 2]


def time_of_day(rng: random.Random, day: date) -> datetime:
    hour = rng.choices(range(24), HOUR_WEIGHTS)[0]
    start = datetime.combine(day, time(hour), tzinfo=IST)
    return start + timedelta(milliseconds=rng.randrange(3_600_000))


def make_payment(
    rng: random.Random,
    payer: Customer,
    payee: Customer | Merchant,
    ts: datetime,
    amount: float,
    city: int,
    *,
    device: str | None = None,
    collect: bool = False,
) -> dict:
    name, lat, lon, _ = CITIES[city]
    return {
        "txn_id": f"{rng.getrandbits(128):032x}",
        "event_ts": ts,
        # Collect: the payee asks and the payer approves. NPCI ended this between people in
        # October 2025, so only merchants can send collect requests here.
        "txn_type": "COLLECT" if collect else "PAY",
        "payer_vpa": payer.vpa,
        "payee_vpa": payee.vpa,
        "payee_type": "MERCHANT" if isinstance(payee, Merchant) else "PERSON",
        "amount": round(min(max(amount, 1), UPI_LIMIT), 2),
        "device_id": device or payer.device_at(ts),
        "city": name,
        "lat": round(lat + rng.gauss(0, 0.04), 5),
        "lon": round(lon + rng.gauss(0, 0.04), 5),
        "status": "FAILED" if rng.random() < 0.015 else "SUCCESS",
    }


def round_amount(rng: random.Random, amount: float) -> float:
    """People send each other round numbers more often than not."""
    step = rng.choice([1, 10, 50, 100, 100])
    return max(step, round(amount / step) * step)


def merchant_amount(rng: random.Random, payer: Customer, merchant: Merchant) -> float:
    return merchant.median_amount * payer.spend * rng.lognormvariate(0, 0.75)


def _routine(world: World, rng: random.Random, payer: Customer, day: date) -> list[dict]:
    payments = []
    for _ in range(poisson(rng, payer.activity)):
        ts = time_of_day(rng, day)
        city = world.city_at(payer, ts)
        if city is None:
            continue
        if rng.random() < 0.0003:  # A wrong location fix, which looks like impossible travel
            city = rng.randrange(len(CITIES))
        if rng.random() < P2M_SHARE:
            shops = payer.favourites if rng.random() < 0.75 else world.shops
            shop = rng.choice(shops)
            if shop.onboarded_at > ts:
                continue
            collect = shop.online and rng.random() < 0.15
            amount = merchant_amount(rng, payer, shop)
            payments.append(make_payment(rng, payer, shop, ts, amount, city, collect=collect))
        else:
            friend = rng.choice(payer.contacts if rng.random() < 0.8 else world.customers)
            if friend is payer:
                continue
            if rng.random() < 0.035:  # Rent, fees, family support
                amount = rng.uniform(6_000, 40_000)
            else:
                amount = 650 * payer.spend * rng.lognormvariate(0, 1.2)
            amount = round_amount(rng, amount)
            payments.append(make_payment(rng, payer, friend, ts, amount, city))
    return payments


def _group_collection(world: World, rng: random.Random, day: date) -> list[dict]:
    """Many people pay one organiser, for a trip or a gift. Looks like a mule account."""
    organiser, *friends = rng.sample(world.customers, rng.randint(11, 30))
    start, share = time_of_day(rng, day), rng.choice([200, 300, 500, 750, 1000, 1500])
    payments = []
    for friend in friends:
        ts = start + timedelta(minutes=rng.uniform(0, 180))
        city = world.city_at(friend, ts)
        if city is not None:
            payments.append(make_payment(rng, friend, organiser, ts, share, city))
    return payments


def _market_trip(world: World, rng: random.Random, day: date) -> list[dict]:
    """Several small purchases within minutes. Looks like a rapid burst."""
    payer, ts = rng.choice(world.customers), time_of_day(rng, day)
    city, payments = world.city_at(payer, ts), []
    if city is None:
        return []
    for _ in range(rng.randint(5, 9)):
        shop = rng.choice(world.shops)
        if shop.onboarded_at <= ts:
            amount = rng.uniform(20, 400)
            payments.append(make_payment(rng, payer, shop, ts, amount, city))
        ts += timedelta(seconds=rng.uniform(20, 120))
    return payments


def _new_phone_transfers(world: World, rng: random.Random, day: date) -> list[dict]:
    """A real phone upgrade followed by a large transfer. Looks like a device swap."""
    payments = []
    for payer in world.customers:
        for changed in payer.device_times[1:]:
            if changed.astimezone(IST).date() == day and rng.random() < 0.3:
                ts = changed + timedelta(minutes=rng.uniform(5, 240))
                city = world.city_at(payer, ts)
                if city is not None:
                    amount = round_amount(rng, rng.uniform(5_000, 50_000))
                    friend = rng.choice(payer.contacts)
                    payments.append(make_payment(rng, payer, friend, ts, amount, city))
    return payments


def honest_day(world: World, day: date) -> list[dict]:
    """Every honest payment of one Indian calendar day, in no particular order."""
    rng = rng_for(world.config.seed, "day", day)
    size = len(world.customers)
    payments = [p for payer in world.customers for p in _routine(world, rng, payer, day)]
    for _ in range(poisson(rng, size * 0.0006)):
        payments += _group_collection(world, rng, day)
    for _ in range(poisson(rng, size * 0.002)):
        payments += _market_trip(world, rng, day)
    return payments + _new_phone_transfers(world, rng, day)
