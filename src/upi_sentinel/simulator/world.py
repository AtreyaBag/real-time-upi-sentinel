"""The simulated population: customers, merchants, and how they change over time.

Everything is a pure function of the seed. Two runs over neighbouring time windows therefore see
the same customers, devices and profile history without storing any state between runs.
"""

import math
import random
from bisect import bisect_right
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))
EPOCH = datetime(2026, 1, 1, tzinfo=UTC)
HORIZON = EPOCH + timedelta(days=730)

# name, latitude, longitude, share of customers
CITIES = [
    ("Mumbai", 19.076, 72.878, 14),
    ("Delhi", 28.614, 77.209, 14),
    ("Bengaluru", 12.972, 77.595, 13),
    ("Hyderabad", 17.385, 78.487, 9),
    ("Chennai", 13.083, 80.271, 8),
    ("Kolkata", 22.573, 88.364, 8),
    ("Pune", 18.520, 73.857, 7),
    ("Ahmedabad", 23.023, 72.571, 6),
    ("Jaipur", 26.912, 75.787, 5),
    ("Lucknow", 26.847, 80.946, 5),
    ("Indore", 22.720, 75.858, 4),
    ("Patna", 25.594, 85.138, 3),
    ("Kochi", 9.931, 76.267, 2),
    ("Guwahati", 26.145, 91.736, 2),
]

# category, merchant category code, median amount in rupees, sells online
CATEGORIES = [
    ("grocery", "5411", 190, False),
    ("restaurant", "5812", 170, False),
    ("transport", "4121", 90, False),
    ("pharmacy", "5912", 240, False),
    ("telecom", "4814", 299, True),
    ("utilities", "4900", 750, True),
    ("fashion", "5651", 900, True),
    ("electronics", "5732", 2400, True),
]
CATEGORY_WEIGHTS = [30, 24, 16, 8, 8, 5, 6, 3]

FIRST = (
    "Aarav Diya Vihaan Ananya Kabir Isha Rohan Meera Arjun Nisha Dev Priya Imran Sara Joseph Leela"
)
LAST = "Sharma Iyer Khan Das Patel Reddy Singh Nair Gupta Bose Thomas Joshi Mehta Rao Ali Kulkarni"
SHOP = "Annapurna Metro Lotus Royal Sagar Galaxy Modern Ganga Star Heritage Urban Classic"


@dataclass(frozen=True)
class Config:
    seed: int = 7
    customers: int = 5000
    merchants: int = 400


@dataclass(frozen=True)
class Merchant:
    merchant_id: str
    name: str
    vpa: str
    category: str
    mcc: str
    median_amount: int
    online: bool
    city: int
    onboarded_at: datetime
    popularity: float
    scam: bool  # Used only to generate fraud. Never written to the merchant feed.


@dataclass
class Customer:
    customer_id: str
    name: str
    vpa: str
    spend: float  # Multiplies typical amounts
    activity: float  # Average payments per day
    profile_times: list[datetime]
    profiles: list[dict]
    device_times: list[datetime]
    devices: list[str]
    contacts: list["Customer"] = field(default_factory=list, repr=False)
    favourites: list[Merchant] = field(default_factory=list, repr=False)

    def profile_at(self, ts: datetime) -> dict:
        return self.profiles[max(0, bisect_right(self.profile_times, ts) - 1)]

    def device_at(self, ts: datetime) -> str:
        return self.devices[max(0, bisect_right(self.device_times, ts) - 1)]


def rng_for(seed: int, *key: object) -> random.Random:
    """An independent random stream per purpose, so one part can change without moving the rest."""
    return random.Random(":".join(map(str, (seed, *key))))


def poisson(rng: random.Random, mean: float) -> int:
    limit, k, p = math.exp(-mean), 0, rng.random()
    while p > limit:
        k += 1
        p *= rng.random()
    return k


def _city(rng: random.Random) -> int:
    return rng.choices(range(len(CITIES)), [c[3] for c in CITIES])[0]


def _change_times(rng: random.Random, per_year: float) -> list[datetime]:
    span = (HORIZON - EPOCH).total_seconds()
    count = poisson(rng, per_year * span / (365 * 86400))
    return sorted(EPOCH + timedelta(seconds=int(rng.uniform(1, span))) for _ in range(count))


class World:
    def __init__(self, config: Config):
        self.config = config
        self.merchants = [self._merchant(i) for i in range(config.merchants)]
        self.shops = [m for m in self.merchants if not m.scam]
        self.scams = sorted((m for m in self.merchants if m.scam), key=lambda m: m.onboarded_at)
        self.customers = [self._customer(i) for i in range(config.customers)]
        self.by_vpa = {c.vpa: c for c in self.customers}
        weights = [m.popularity for m in self.shops]
        for i, customer in enumerate(self.customers):
            rng = rng_for(config.seed, "habits", i)
            customer.contacts = [c for c in rng.sample(self.customers, 7) if c is not customer][:6]
            customer.favourites = rng.choices(self.shops, weights, k=8)

    def _merchant(self, i: int) -> Merchant:
        rng = rng_for(self.config.seed, "merchant", i)
        category, mcc, median, online = rng.choices(CATEGORIES, CATEGORY_WEIGHTS)[0]
        scam = i % 20 == 19
        # Scam merchants keep appearing. So do some honest ones, so "new" does not mean "scam".
        if scam or rng.random() < 0.2:
            onboarded = EPOCH + (HORIZON - EPOCH) * rng.random()
        else:
            onboarded = EPOCH - timedelta(days=rng.uniform(30, 1500))
        name = f"{rng.choice(SHOP.split())} {category.title()}"
        return Merchant(
            merchant_id=f"M{i:05d}",
            name=name,
            vpa=f"{name.lower().replace(' ', '.')}.{i}@simbiz",
            category=category,
            mcc=mcc,
            median_amount=median,
            online=online,
            city=_city(rng),
            onboarded_at=onboarded.replace(microsecond=0),
            popularity=1 / (1 + rng.randrange(self.config.merchants)) ** 0.7,
            scam=scam,
        )

    def _customer(self, i: int) -> Customer:
        rng = rng_for(self.config.seed, "customer", i)
        first, last = rng.choice(FIRST.split()), rng.choice(LAST.split())
        cid, vpa = f"C{i:06d}", f"{first}.{last}.{i}@simbank".lower()
        profile = {
            "customer_id": cid,
            "vpa": vpa,
            "name": f"{first} {last}",
            # Indian mobile numbers never start with 0, so these cannot be real.
            "phone": f"+91-0{rng.randrange(10**9):09d}",
            "account_number": f"SIM{rng.randrange(10**11):011d}",
            "home_city": _city(rng),
            "kyc_level": rng.choices(["MIN", "FULL"], [25, 75])[0],
            "version": 1,
            "updated_at": EPOCH,
        }
        profiles, times = [profile], _change_times(rng, per_year=0.6)
        for ts in times:
            change = rng.choice(["phone", "home_city", "kyc_level"])
            new = {
                "phone": f"+91-0{rng.randrange(10**9):09d}",
                "home_city": _city(rng),
                "kyc_level": "FULL",
            }[change]
            profile = profile | {change: new, "version": profile["version"] + 1, "updated_at": ts}
            profiles.append(profile)
        device_times = _change_times(rng, per_year=0.7)
        return Customer(
            customer_id=cid,
            name=profile["name"],
            vpa=vpa,
            spend=rng.lognormvariate(0, 0.4),
            activity=rng.gammavariate(2, 1.25),
            profile_times=[EPOCH, *times],
            profiles=profiles,
            device_times=[EPOCH, *device_times],
            devices=[new_device(rng) for _ in range(len(device_times) + 1)],
        )

    def _trip_city(self, customer: Customer, day: date) -> int | None:
        year, week, weekday = day.isocalendar()
        rng = rng_for(self.config.seed, "trip", customer.customer_id, year, week)
        if rng.random() > 0.05:
            return None
        first, city = rng.randint(1, 5), _city(rng)
        return city if first <= weekday < first + rng.randint(1, 3) else None

    def city_at(self, customer: Customer, ts: datetime) -> int | None:
        """The customer's city, or None in the morning of a travel day, when they do not pay."""
        local = ts.astimezone(IST)
        today = self._trip_city(customer, local.date())
        yesterday = self._trip_city(customer, local.date() - timedelta(days=1))
        if today != yesterday and local.hour < 12:
            return None
        return customer.profile_at(ts)["home_city"] if today is None else today


def new_device(rng: random.Random) -> str:
    return f"dev-{rng.getrandbits(48):012x}"
