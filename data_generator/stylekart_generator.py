#!/usr/bin/env python3
"""
StyleKart data generator
========================
Simulates the source systems of a fictional Indian fashion e-commerce company
("StyleKart") and drops their exports into a landing zone, the way real
company data arrives in a lakehouse.

Source systems simulated
------------------------
  customers   CSV    - customer/CRM database export (inserts + profile updates)
  products    CSV    - product catalog export (new launches + price changes)
  orders      JSON   - order-service events, nested address + items array,
                       one record per status change (placed -> final status)
  payments    JSON   - payment-gateway webhooks from 3 gateways (+ COD collections)
  returns     CSV    - reverse-logistics export (requested -> refunded/rejected)

The data is deliberately messy, like real data. Find the problems yourself
by profiling first.

Modes
-----
  history : writes Jan 2025 - Nov 2026 as monthly batch files (the backfill)
  stream  : continues from where it stopped, writing one simulated business
            day per batch every --interval seconds (the "real-time" feed)

Examples
--------
  # 1) backfill (run once)
  python stylekart_generator.py --mode history --out /Volumes/workspace/stylekart/raw

  # 2) simulate live data: 5 new days, one every 60 seconds
  python stylekart_generator.py --mode stream --out /Volumes/workspace/stylekart/raw --batches 5 --interval 60

  # quick local test with a small dataset (same --scale must be used in both modes)
  python stylekart_generator.py --mode history --out ./raw --scale 0.1

Only needs numpy + pandas. Same --seed and --scale always give the same world.
"""

import argparse
import calendar
import json
import math
import os
import random
import string
import sys
import time
import zlib
from collections import defaultdict
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# Time window. All internal timestamps are naive IST.
# ---------------------------------------------------------------------------
HIST_START = datetime(2025, 1, 1)
HIST_END = datetime(2026, 12, 1)          # history = 1 Jan 2025 .. 30 Nov 2026
SIM_END = HIST_END + timedelta(days=120)  # world simulated ahead for stream mode
IST_OFFSET = timedelta(hours=5, minutes=30)

BASE_ORDERS = 120_000                     # history orders at --scale 1.0
BASE_CUSTOMERS = 45_000
BASE_PRODUCTS = 4_000

# (start, end inclusive, demand multiplier)
SALES = [
    ("2025-01-01", "2025-01-04", 2.2),
    ("2025-03-10", "2025-03-13", 1.7),
    ("2025-06-05", "2025-06-10", 3.5),
    ("2025-08-08", "2025-08-11", 2.0),
    ("2025-10-10", "2025-10-19", 3.8),   # festive sale before Diwali (20 Oct 2025)
    ("2025-12-04", "2025-12-09", 3.2),
    ("2026-01-01", "2026-01-04", 2.2),
    ("2026-02-27", "2026-03-02", 1.7),
    ("2026-06-04", "2026-06-09", 3.6),
    ("2026-08-07", "2026-08-10", 2.0),
    ("2026-10-24", "2026-11-06", 3.9),   # festive sale before Diwali (8 Nov 2026)
    ("2026-12-03", "2026-12-08", 3.3),
    ("2027-01-01", "2027-01-04", 2.2),
]
SALES = [(datetime.fromisoformat(a), datetime.fromisoformat(b), m) for a, b, m in SALES]

HOUR_WEIGHTS = np.array([2, 1, .6, .4, .3, .4, .8, 1.5, 2.5, 3.5, 4.5, 5.5,
                         6.5, 6.5, 5.5, 5, 5, 5.5, 6, 7, 8.5, 9.5, 8.5, 5], float)
HOUR_WEIGHTS /= HOUR_WEIGHTS.sum()

# canonical, state, tier, weight, pincode prefix, dirty variants
CITIES = [
    ("Bengaluru", "Karnataka", 1, 12, "560", ["Bangalore", "bangalore", "BLR", "Bengaluru ", "BENGALURU"]),
    ("Mumbai", "Maharashtra", 1, 11, "400", ["Bombay", "mumbai", "MUMBAI", " Mumbai"]),
    ("Delhi", "Delhi", 1, 12, "110", ["New Delhi", "delhi", "DELHI", "N. Delhi"]),
    ("Hyderabad", "Telangana", 1, 8, "500", ["hyderabad", "HYDERABAD", "Hyd"]),
    ("Chennai", "Tamil Nadu", 1, 6, "600", ["Madras", "chennai"]),
    ("Kolkata", "West Bengal", 1, 6, "700", ["Calcutta", "kolkata"]),
    ("Pune", "Maharashtra", 1, 6, "411", ["pune", "PUNE", "Poona"]),
    ("Gurugram", "Haryana", 1, 4, "122", ["Gurgaon", "gurgaon", "Gurugram "]),
    ("Noida", "Uttar Pradesh", 1, 3, "201", ["noida", "NOIDA"]),
    ("Ahmedabad", "Gujarat", 2, 4, "380", ["ahmedabad", "Amdavad"]),
    ("Jaipur", "Rajasthan", 2, 4, "302", ["jaipur", "JAIPUR"]),
    ("Lucknow", "Uttar Pradesh", 2, 3, "226", ["lucknow"]),
    ("Nagpur", "Maharashtra", 2, 2, "440", ["nagpur"]),
    ("Chandigarh", "Chandigarh", 2, 2, "160", ["chandigarh"]),
    ("Kochi", "Kerala", 2, 2, "682", ["Cochin", "kochi", "Ernakulam"]),
    ("Indore", "Madhya Pradesh", 2, 2, "452", ["indore"]),
    ("Bhubaneswar", "Odisha", 2, 2, "751", ["Bhubaneshwar", "bhubaneswar"]),
    ("Coimbatore", "Tamil Nadu", 2, 2, "641", ["coimbatore", "Kovai"]),
    ("Visakhapatnam", "Andhra Pradesh", 2, 2, "530", ["Vizag", "vizag", "Vishakhapatnam"]),
    ("Patna", "Bihar", 3, 2, "800", ["patna"]),
    ("Guwahati", "Assam", 3, 2, "781", ["guwahati", "Gauhati"]),
    ("Ranchi", "Jharkhand", 3, 1.5, "834", ["ranchi"]),
    ("Varanasi", "Uttar Pradesh", 3, 1.5, "221", ["Banaras", "Benaras", "varanasi"]),
    ("Dehradun", "Uttarakhand", 3, 1, "248", ["dehradun", "Dehra Dun"]),
    ("Raipur", "Chhattisgarh", 3, 1, "492", ["raipur"]),
    ("Siliguri", "West Bengal", 3, 1, "734", ["siliguri"]),
    ("Udaipur", "Rajasthan", 3, 1, "313", ["udaipur"]),
    ("Madurai", "Tamil Nadu", 3, 1, "625", ["madurai"]),
    ("Jabalpur", "Madhya Pradesh", 3, 1, "482", ["jabalpur"]),
    ("Mysuru", "Karnataka", 3, 1, "570", ["Mysore", "mysore"]),
]
STATE_ABBR = {"Karnataka": "KA", "Maharashtra": "MH", "Delhi": "DL", "Telangana": "TG",
              "Tamil Nadu": "TN", "West Bengal": "WB", "Haryana": "HR", "Uttar Pradesh": "UP",
              "Gujarat": "GJ", "Rajasthan": "RJ", "Chandigarh": "CH", "Kerala": "KL",
              "Madhya Pradesh": "MP", "Odisha": "OD", "Andhra Pradesh": "AP", "Bihar": "BR",
              "Assam": "AS", "Jharkhand": "JH", "Uttarakhand": "UK", "Chhattisgarh": "CG"}

# category: master, gender, price low, price high, return base rate, size type, weight, name words
CATEGORIES = {
    "T-Shirts":         ("Topwear", "Men", 399, 1499, .14, "apparel", 10, ["Printed Round Neck T-Shirt", "Solid Polo T-Shirt", "Oversized Graphic T-Shirt", "Striped Henley T-Shirt"]),
    "Shirts":           ("Topwear", "Men", 699, 2499, .17, "apparel", 8, ["Slim Fit Casual Shirt", "Checked Cotton Shirt", "Linen Formal Shirt", "Denim Shirt"]),
    "Men Jeans":        ("Bottomwear", "Men", 999, 3499, .24, "waist", 7, ["Slim Fit Stretchable Jeans", "Tapered Fit Jeans", "Relaxed Fit Jeans"]),
    "Trousers":         ("Bottomwear", "Men", 799, 2999, .19, "waist", 4, ["Chinos", "Formal Trousers", "Cargo Trousers"]),
    "Men Kurtas":       ("Ethnic Wear", "Men", 599, 2999, .16, "apparel", 4, ["Cotton Straight Kurta", "Silk Blend Kurta", "Kurta Pyjama Set"]),
    "Casual Shoes":     ("Footwear", "Men", 1299, 4999, .21, "shoe", 5, ["Sneakers", "Loafers", "Canvas Shoes"]),
    "Sports Shoes":     ("Footwear", "Unisex", 1499, 6999, .19, "shoe", 4, ["Running Shoes", "Training Shoes", "Walking Shoes"]),
    "Watches":          ("Accessories", "Unisex", 999, 9999, .08, "none", 3, ["Analog Watch", "Chronograph Watch", "Smart Watch Strap Combo"]),
    "Kurtas & Kurtis":  ("Ethnic Wear", "Women", 499, 2999, .18, "apparel", 12, ["Floral Printed Kurta", "A-Line Kurti", "Anarkali Kurta", "Kurta with Palazzos"]),
    "Sarees":           ("Ethnic Wear", "Women", 799, 7999, .12, "free", 6, ["Banarasi Silk Saree", "Printed Georgette Saree", "Cotton Handloom Saree"]),
    "Lehengas":         ("Ethnic Wear", "Women", 2999, 15999, .22, "apparel", 2, ["Embroidered Lehenga Choli", "Semi-Stitched Lehenga"]),
    "Dresses":          ("Western Wear", "Women", 699, 3999, .28, "apparel", 8, ["Fit and Flare Dress", "Bodycon Dress", "Maxi Dress", "Shirt Dress"]),
    "Tops":             ("Western Wear", "Women", 399, 1999, .20, "apparel", 8, ["Crop Top", "Peplum Top", "Wrap Top", "Ribbed Top"]),
    "Women Jeans":      ("Western Wear", "Women", 899, 3299, .26, "waist", 5, ["High-Rise Skinny Jeans", "Wide Leg Jeans", "Mom Fit Jeans"]),
    "Heels":            ("Footwear", "Women", 899, 3999, .26, "shoe", 4, ["Block Heels", "Stilettos", "Wedges"]),
    "Flats":            ("Footwear", "Women", 499, 1999, .16, "shoe", 4, ["Ethnic Juttis", "Ballerinas", "Flat Sandals"]),
    "Handbags":         ("Accessories", "Women", 699, 4999, .09, "none", 4, ["Tote Bag", "Sling Bag", "Shoulder Bag"]),
    "Sunglasses":       ("Accessories", "Unisex", 599, 3999, .07, "none", 2, ["Aviator Sunglasses", "Wayfarer Sunglasses"]),
    "Backpacks":        ("Accessories", "Unisex", 799, 3499, .06, "none", 2, ["Laptop Backpack", "Travel Backpack"]),
}
BRANDS = {
    "budget": ["UrbanThread", "StreetLoom", "Desi Dhaga", "FitFlex", "Trendora", "Kaya Kurti", "Basix Co"],
    "mid": ["Aaravi", "Bluehaven", "Coastline Co", "Saanjh", "Northwind Denim", "Velvetine", "StrideX", "Tikka Tales"],
    "premium": ["Maison Kaveri", "Oberon & Co", "Zarqa", "Luxe Lane", "Ironpeak", "Ivory Loom"],
}
TIER_PRICE = {"budget": .75, "mid": 1.0, "premium": 1.6}
SIZES = {
    "apparel": (["XS", "S", "M", "L", "XL", "XXL"], [.06, .2, .3, .25, .13, .06]),
    "waist": (["28", "30", "32", "34", "36", "38"], [.08, .2, .28, .24, .13, .07]),
    "shoe": (["UK5", "UK6", "UK7", "UK8", "UK9", "UK10", "UK11"], [.08, .15, .2, .22, .18, .11, .06]),
    "free": (["Free Size"], [1.0]),
    "none": ([None], [1.0]),
}
EXTREME_SIZES = {"XS", "XXL", "28", "38", "UK5", "UK11"}

FIRST_F = ["Priya", "Ananya", "Sneha", "Pooja", "Divya", "Kavya", "Aishwarya", "Neha", "Riya", "Shreya", "Meera", "Isha", "Nandini", "Lakshmi", "Fatima", "Simran", "Tanvi", "Aditi", "Sana", "Harini", "Ritika", "Deepika", "Swati", "Pallavi", "Ayesha", "Gurpreet", "Anjali", "Bhavya"]
FIRST_M = ["Rahul", "Arjun", "Rohit", "Vikram", "Aditya", "Karthik", "Amit", "Siddharth", "Rohan", "Manish", "Nikhil", "Imran", "Suresh", "Harsh", "Varun", "Abhishek", "Pranav", "Yash", "Gaurav", "Akash", "Faizan", "Harpreet", "Sandeep", "Kunal", "Rajesh", "Vivek", "Ankit", "Tushar"]
LAST = ["Sharma", "Verma", "Iyer", "Reddy", "Nair", "Patel", "Gupta", "Singh", "Das", "Mukherjee", "Rao", "Kulkarni", "Joshi", "Menon", "Khan", "Agarwal", "Chatterjee", "Pillai", "Mehta", "Banerjee", "Naidu", "Shetty", "Bhat", "Yadav", "Ansari", "Gill", "Desai", "Saxena", "Kapoor", "Hegde"]
EMAIL_DOMAINS = ["gmail.com"] * 7 + ["yahoo.co.in", "outlook.com", "rediffmail.com", "hotmail.com"]
CHANNELS = {"organic": (.30, 420), "google_ads": (.22, 230), "meta_ads": (.20, 200),
            "referral": (.12, 560), "influencer": (.08, 160), "app_store": (.08, 330)}

APP_VERSIONS = [("4.8.2", datetime(2024, 10, 1)), ("4.9.1", datetime(2025, 1, 20)),
                ("5.0.3", datetime(2025, 5, 15)), ("5.1.0", datetime(2025, 9, 1)),
                ("5.2.4", datetime(2026, 2, 1)), ("6.0.1", datetime(2026, 7, 1))]
COUPONS = {"FIRST100": ("flat", 100, 0), "STYLE10": ("pct", 10, 200), "FLAT150": ("flat", 150, 0),
           "FEST500": ("flat", 500, 0)}
UPI_APPS = ["PhonePe", "Google Pay", "Paytm", "BHIM", "CRED", "Amazon Pay UPI"]
UPI_APP_W = [.47, .34, .08, .04, .04, .03]
BANKS = ["HDFC", "ICICI", "SBI", "Axis", "Kotak", "Yes Bank", "PNB", "Bank of Baroda"]
BANK_W = [.24, .2, .22, .12, .08, .04, .05, .05]
BANK_FAIL = {"HDFC": .9, "ICICI": .9, "SBI": 1.6, "Axis": 1.0, "Kotak": .9, "Yes Bank": 1.3, "PNB": 1.5, "Bank of Baroda": 1.4}
FAIL_REASONS = {
    "upi": ["U30 - Debit failed at remitter bank", "BT - Bank timeout", "U16 - Risk threshold exceeded", "ZM - Incorrect UPI PIN", "Transaction expired - user did not approve"],
    "card": ["OTP timeout", "Insufficient funds", "Card declined by issuer", "3DS authentication failed"],
    "netbanking": ["Bank server unavailable", "User dropped at bank page"],
    "wallet": ["Insufficient wallet balance", "Wallet session expired"],
    "bnpl": ["Credit limit exceeded", "KYC pending"],
}
GATEWAY_METHOD = {
    "razorpay": {"upi": "upi", "credit_card": "card", "debit_card": "card", "netbanking": "netbanking", "wallet": "wallet", "bnpl": "paylater"},
    "payu": {"upi": "UPI", "credit_card": "CC", "debit_card": "DC", "netbanking": "NB", "wallet": "CASH", "bnpl": "BNPL"},
    "cashfree": {"upi": "upi", "credit_card": "credit_card", "debit_card": "debit_card", "netbanking": "net_banking", "wallet": "app", "bnpl": "pay_later"},
}
GATEWAY_STATUS = {"razorpay": ("captured", "failed"), "payu": ("success", "failure"), "cashfree": ("SUCCESS", "FAILED")}
RETURN_REASONS = {
    "size": ["Size too small", "Size too large", "size issue", "SIZE_ISSUE", "Fit not good", "fitting issue"],
    "quality": ["Poor quality", "Fabric quality not good", "quality issue", "Colour faded after wash"],
    "not_as_shown": ["Product looks different from image", "Colour different from image", "NOT_AS_DESCRIBED"],
    "damaged": ["Received damaged product", "Damaged", "Stain on product", "Wrong item delivered"],
    "changed_mind": ["Changed my mind", "Ordered by mistake", "Found better price elsewhere", "Delivery took too long"],
}


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def to_utc_iso(ts):
    return (ts - IST_OFFSET).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_epoch(ts, ms=False):
    e = calendar.timegm((ts - IST_OFFSET).timetuple())
    return e * 1000 + random.randint(0, 999) if ms else e


def sale_mult(day):
    for a, b, m in SALES:
        if a <= day <= b:
            return m
        if a - timedelta(days=3) <= day < a and m >= 3:   # people wait for big sales
            return 0.85
    return 1.0


def is_sale(day):
    return any(a <= day <= b for a, b, _ in SALES)


def dirty_case(s, p=.08):
    if s is None or random.random() > p:
        return s
    return random.choice([s.lower(), s.upper(), f" {s}", f"{s} ", s.title()])


def status_text(s):
    r = random.random()
    if s == "cancelled" and r < .04:
        return random.choice(["canceled", "CANCELED"])
    if r < .82:
        return s
    if r < .94:
        return s.upper()
    return s.title()


def weighted_choice(items, weights):
    return random.choices(items, weights=weights, k=1)[0]


# ---------------------------------------------------------------------------
# World generation (deterministic for a given seed + scale)
# ---------------------------------------------------------------------------
class World:
    def __init__(self, seed, scale):
        self.seed, self.scale = seed, scale
        random.seed(seed)
        self.rng = np.random.default_rng(seed)
        self.emit = defaultdict(list)   # entity -> list of (emit_ts, record)
        t = time.time()
        self.make_products()
        self.make_customers()
        self.make_orders()
        print(f"  world built in {time.time() - t:.0f}s: {len(self.prod)} products, "
              f"{len(self.cust)} customers, {self.n_orders} orders (incl. future days)")

    # -------------------------------------------------------------- products
    def make_products(self):
        rng = self.rng
        n = max(200, int(BASE_PRODUCTS * min(1.0, 0.4 + self.scale)))
        cats = list(CATEGORIES)
        cw = np.array([CATEGORIES[c][6] for c in cats], float)
        cw /= cw.sum()
        rows = []
        for i in range(n):
            cat = cats[rng.choice(len(cats), p=cw)]
            master, gender, lo, hi, rbase, stype, _, words = CATEGORIES[cat]
            tier = weighted_choice(["budget", "mid", "premium"], [.45, .4, .15])
            brand = random.choice(BRANDS[tier])
            base = math.exp(rng.uniform(math.log(lo), math.log(hi))) * TIER_PRICE[tier]
            mrp = int(round(min(max(base, lo * .8), hi * 1.8) / 50.0) * 50 - 1)
            if random.random() < .6:
                launch = datetime(2022, 1, 1) + timedelta(days=int(rng.integers(0, 1090)))
            else:
                launch = HIST_START + timedelta(days=int(rng.integers(0, (SIM_END - HIST_START).days)))
            g = gender if gender != "Unisex" else "Unisex"
            name_g = {"Men": "Men", "Women": "Women", "Unisex": "Unisex"}[g]
            pname = f"{brand} {name_g} {random.choice(['Solid', 'Printed', 'Classic', 'Premium', 'Everyday', 'Festive', 'Regular'])} {random.choice(words)}"
            p = dict(idx=i, product_id=f"P{100001 + i}", product_name=pname, brand=brand, brand_tier=tier,
                     master_category=master, category=cat, gender=g, size_type=stype, rbase=rbase,
                     mrp=mrp, cost=int(mrp * rng.uniform(.32, .55)), launch=launch,
                     pop=float(rng.pareto(1.6) + .05))
            # 18% of products get a price revision, 5% get discontinued
            p["change_at"] = None
            if random.random() < .18:
                p["change_at"] = max(launch, HIST_START) + timedelta(days=int(rng.integers(20, 500)))
                p["mrp_new"] = int(round(mrp * rng.choice([.85, .9, 1.1, 1.15, 1.2]) / 50) * 50 - 1)
            p["disc_at"] = None
            if random.random() < .05:
                p["disc_at"] = max(launch, HIST_START) + timedelta(days=int(rng.integers(60, 600)))
            rows.append(p)
        self.prod = rows
        self.p_gender = np.array([p["gender"] for p in rows])
        self.p_pop = np.array([p["pop"] for p in rows])
        self.p_launch = np.array([p["launch"] for p in rows], dtype="datetime64[s]")
        self.p_disc = np.array([p["disc_at"] or datetime(2100, 1, 1) for p in rows], dtype="datetime64[s]")

        for p in rows:
            self.emit["products"].append((max(p["launch"], HIST_START), self.product_record(p, p["mrp"], True, p["launch"])))
            if p["change_at"] and p["change_at"] < SIM_END:
                self.emit["products"].append((p["change_at"], self.product_record(p, p["mrp_new"], True, p["change_at"])))
            if p["disc_at"] and p["disc_at"] < SIM_END:
                m = p["mrp_new"] if p["change_at"] and p["change_at"] < p["disc_at"] else p["mrp"]
                self.emit["products"].append((p["disc_at"], self.product_record(p, m, False, p["disc_at"])))

    def product_record(self, p, mrp, active, updated):
        r = random.random()
        if r < .01:
            mrp_out = None
        elif r < .018:
            mrp_out = "0"
        elif r < .022:
            mrp_out = str(-mrp)
        elif r < .10:
            mrp_out = f"₹{mrp:,}"
        elif r < .13:
            mrp_out = f"Rs. {mrp}"
        else:
            mrp_out = str(mrp)
        cat = p["category"]
        if random.random() < .07:
            cat = random.choice([cat.lower(), cat.upper(), cat.replace(" ", ""), cat + " "])
        cost = p["cost"] if random.random() > .01 else int(mrp * 1.2)   # cost > mrp (bad data)
        return {
            "product_id": p["product_id"], "product_name": p["product_name"],
            "brand": dirty_case(p["brand"], .05), "master_category": p["master_category"],
            "category": cat, "gender": p["gender"], "mrp": mrp_out, "cost_price": cost,
            "launch_date": p["launch"].strftime("%Y-%m-%d"),
            "is_active": random.choice(["true", "TRUE", "1", "Y"]) if active else random.choice(["false", "FALSE", "0", "N"]),
            "updated_at": updated.strftime("%Y-%m-%d %H:%M:%S"),
        }

    def mrp_at(self, p, ts):
        return p["mrp_new"] if p["change_at"] and ts >= p["change_at"] else p["mrp"]

    # -------------------------------------------------------------- customers
    def make_customers(self):
        rng = self.rng
        n = int(BASE_CUSTOMERS * self.scale)
        n_test = 25
        city_w = np.array([c[3] for c in CITIES], float)
        city_w /= city_w.sum()
        ch_names = list(CHANNELS)
        ch_w = [CHANNELS[c][0] for c in ch_names]
        span = (SIM_END - HIST_START).days
        # sign-up curve: grows over time, spikes on sale days
        day_w = np.array([(1 + i / span) * (1.8 if is_sale(HIST_START + timedelta(days=i)) else 1) for i in range(span)])
        day_w /= day_w.sum()
        custs = []
        used_emails = set()
        for i in range(n + n_test):
            test = i >= n
            g = weighted_choice(["F", "M", "O"], [.55, .43, .02])
            first = random.choice(FIRST_F if g == "F" else FIRST_M if g == "M" else FIRST_F + FIRST_M)
            last = random.choice(LAST)
            city = CITIES[rng.choice(len(CITIES), p=city_w)]
            if random.random() < .14:
                signup = datetime(2022, 6, 1) + timedelta(days=int(rng.integers(0, 940)))
            else:
                signup = HIST_START + timedelta(days=int(rng.choice(span, p=day_w)))
            signup += timedelta(seconds=int(rng.integers(0, 86400)))
            ch = weighted_choice(ch_names, ch_w)
            if test:
                first, last, ch = random.choice(["Test", "QA", "Dummy"]), random.choice(["User", "Automation", "Account"]), "internal"
                signup = HIST_START + timedelta(days=int(rng.integers(0, span)))
            email = f"{first.lower()}.{last.lower()}{random.randint(1, 9999)}@{random.choice(EMAIL_DOMAINS)}"
            if test:
                email = f"qa{i}@stylekart-test.in"
            while email in used_emails:
                email = email.replace("@", f"{random.randint(0, 9)}@")
            used_emails.add(email)
            age = int(np.clip(rng.gamma(9, 3.2), 18, 64))
            dob = datetime(2026, 1, 1) - timedelta(days=365 * age + int(rng.integers(0, 365)))
            life = rng.exponential(CHANNELS[ch][1]) if ch in CHANNELS else 9999
            first_active = signup + timedelta(days=int(rng.exponential(12)))
            c = dict(idx=i, customer_id=f"C{100001 + i}", first=first, last=last, gender=g, email=email,
                     phone=f"{random.choice('6789')}{random.randint(100000000, 999999999)}",
                     city=city, signup=signup, channel=ch, dob=dob, test=test,
                     pincode=f"{city[4]}{random.randint(1, 99):03d}",
                     activity=float(rng.lognormal(0, 1.0)) * (0.2 if test else 1),
                     start=first_active, end=first_active + timedelta(days=float(life)))
            # 7% of customers move city at some point (SCD type 2 practice)
            c["move_at"], c["city2"] = None, None
            if random.random() < .07:
                c["move_at"] = max(signup, HIST_START) + timedelta(days=int(rng.integers(30, 600)))
                c["city2"] = CITIES[rng.choice(len(CITIES), p=city_w)]
            custs.append(c)
        self.cust = custs
        self.c_start = np.array([c["start"] for c in custs], dtype="datetime64[s]")
        self.c_end = np.array([c["end"] for c in custs], dtype="datetime64[s]")
        self.c_act = np.array([c["activity"] for c in custs])

        for c in custs:
            emit_at = max(c["signup"], HIST_START)
            self.emit["customers"].append((emit_at, self.customer_record(c, c["city"], c["signup"])))
            if random.random() < .012:   # exact duplicate row from a re-run export
                self.emit["customers"].append((emit_at, self.customer_record(c, c["city"], c["signup"])))
            if c["move_at"] and c["move_at"] < SIM_END:
                self.emit["customers"].append((c["move_at"], self.customer_record(c, c["city2"], c["move_at"])))

    def customer_record(self, c, city, updated):
        city_out = random.choice(city[5]) if random.random() < .25 else city[0]
        state_out = city[1] if random.random() > .1 else random.choice([STATE_ABBR[city[1]], city[1].lower(), city[1].upper()])
        s = c["signup"]
        r = random.random()
        signup_out = s.strftime("%Y-%m-%d") if r < .6 else s.strftime("%d/%m/%Y") if r < .85 else to_utc_iso(s)
        r = random.random()
        if r < .08:
            dob = None
        elif r < .1:
            dob = "1900-01-01"
        elif r < .103:
            dob = (datetime(2027, 1, 1) + timedelta(days=random.randint(0, 2000))).strftime("%Y-%m-%d")
        elif r < .2:
            dob = c["dob"].strftime("%d-%m-%Y")
        else:
            dob = c["dob"].strftime("%Y-%m-%d")
        ph = c["phone"]
        r = random.random()
        phone = (None if r < .04 else f"+91 {ph[:5]} {ph[5:]}" if r < .2 else f"0{ph}" if r < .28
                 else f"{ph[:5]}-{ph[5:]}" if r < .33 else f"91{ph}" if r < .38 else ph)
        email = c["email"]
        r = random.random()
        if r < .06:
            email = email.upper() if random.random() < .5 else email.title()
        elif r < .08:
            email = f" {email} "
        elif r < .095:
            email = email.rsplit(".", 1)[0]          # invalid, missing TLD
        elif r < .11:
            email = None
        gender = {"F": ["F", "Female", "female", "W"], "M": ["M", "Male", "male"], "O": ["Other", "O", "Non-binary"]}[c["gender"]]
        gender_out = None if random.random() < .05 else random.choice(gender)
        pincode = c["pincode"] if city is c["city"] else f"{city[4]}{random.randint(1, 99):03d}"
        r = random.random()
        if r < .03:
            pincode = None
        elif r < .045:
            pincode = pincode[:5]
        name = f"{c['first']} {c['last']}"
        if random.random() < .05:
            name = name.upper() if random.random() < .5 else f"  {name.lower()}"
        rec = {"customer_id": c["customer_id"], "full_name": name, "email": email, "phone": phone,
               "gender": gender_out, "date_of_birth": dob, "city": city_out, "state": state_out,
               "pincode": pincode, "signup_date": signup_out, "acquisition_channel": c["channel"],
               "updated_at": updated.strftime("%Y-%m-%d %H:%M:%S")}
        if updated >= datetime(2026, 3, 1):                 # schema drift: new column
            rec["marketing_opt_in"] = random.choice(["yes", "no", "Y", "N", None])
        return rec

    # -------------------------------------------------------------- orders
    def daily_volume(self):
        days = [(HIST_START + timedelta(days=i)) for i in range((SIM_END - HIST_START).days)]
        span = (HIST_END - HIST_START).days
        raw = []
        for i, d in enumerate(days):
            v = (1 + 0.7 * min(i, span * 1.3) / span) * sale_mult(d)
            v *= {4: 1.05, 5: 1.15, 6: 1.18}.get(d.weekday(), 1.0)
            v *= 1.1 if d.day <= 5 else 1.0
            v *= self.rng.lognormal(0, .08)
            raw.append(v)
        raw = np.array(raw)
        hist = raw[:span].sum()
        target = BASE_ORDERS * self.scale
        return days, np.maximum(1, np.round(raw / hist * target)).astype(int)

    def make_orders(self):
        rng = self.rng
        days, vol = self.daily_volume()
        ordered_before = set()
        oid = 10_000_000
        self.n_orders = 0
        prod = self.prod
        for d, n in zip(days, vol):
            d64 = np.datetime64(d, "s")
            sale = is_sale(d)
            # eligible customers & products on this day
            act = np.where((self.c_start <= d64) & (self.c_end >= d64))[0]
            if len(act) == 0:
                continue
            w = self.c_act[act]
            cidx = rng.choice(act, size=n, p=w / w.sum())
            pmask = (self.p_launch <= d64) & (self.p_disc > d64)
            elig = {}
            for g, gs in (("Men", ("Men", "Unisex")), ("Women", ("Women", "Unisex")), ("All", ("Men", "Women", "Unisex"))):
                ids = np.where(pmask & np.isin(self.p_gender, gs))[0]
                pw = self.p_pop[ids]
                elig[g] = (ids, pw / pw.sum())
            hours = rng.choice(24, size=n, p=HOUR_WEIGHTS)
            for k in range(n):
                c = self.cust[cidx[k]]
                ts = d + timedelta(hours=int(hours[k]), minutes=random.randint(0, 59), seconds=random.randint(0, 59))
                first_order = c["customer_id"] not in ordered_before
                ordered_before.add(c["customer_id"])
                oid += 1
                self.n_orders += 1
                self.make_one_order(f"SK{oid}", c, ts, sale, first_order, elig)

    def make_one_order(self, order_id, c, ts, sale, first_order, elig):
        rng = self.rng
        moved = c["move_at"] is not None and ts >= c["move_at"]
        city = c["city2"] if moved else c["city"]
        tier = city[2]
        # ---- items
        g = {"F": "Women", "M": "Men"}.get(c["gender"], "All")
        if random.random() < .25:
            g = "All"                                  # gifting / shopping for others
        ids, pw = elig[g]
        n_items = min(5, 1 + rng.poisson(.55 if not sale else .9))
        picks = rng.choice(ids, size=n_items, p=pw)
        items, items_total = [], 0
        for i, pi in enumerate(picks):
            p = self.prod[pi]
            sizes, sw = SIZES[p["size_type"]]
            size = weighted_choice(sizes, sw)
            qty = weighted_choice([1, 2, 3], [.92, .07, .01])
            mrp = self.mrp_at(p, ts)
            disc = rng.uniform(.4, .72) if sale else rng.uniform(.08, .42)
            if p["brand_tier"] == "premium":
                disc *= .6
            sp = int(round(mrp * (1 - disc)))
            items_total += sp * qty
            items.append(dict(line_id=f"{order_id}-{i + 1}", p=p, size=size, qty=qty, mrp=mrp, sp=sp, disc=disc))
        # ---- coupon
        coupon, coupon_amt = None, 0
        if first_order and random.random() < .45:
            coupon = "FIRST100"
        elif random.random() < (.22 if sale else .1):
            coupon = random.choice(["STYLE10", "FLAT150"] + (["FEST500"] if sale and items_total >= 2999 else []))
        if coupon:
            kind, val, cap = COUPONS[coupon]
            coupon_amt = val if kind == "flat" else min(cap, int(items_total * val / 100))
            coupon_amt = min(coupon_amt, items_total - 1)
        shipping = 0 if items_total >= 799 else 79
        amount = items_total - coupon_amt + shipping
        # ---- payment method
        cod_p = {1: .18, 2: .3, 3: .44}[tier] * (.3 if amount > 6000 else 1)
        if c["test"]:
            cod_p = 0
        method = "cod" if random.random() < cod_p else weighted_choice(
            ["upi", "credit_card", "debit_card", "wallet", "netbanking", "bnpl"], [.66, .09, .08, .06, .05, .06])
        # ---- prepaid payment attempts
        pay_events, paid, t = [], method == "cod", ts + timedelta(seconds=random.randint(20, 240))
        if method != "cod":
            m = method
            for attempt in range(3):
                bank = weighted_choice(BANKS, BANK_W)
                fail = {"upi": .055, "credit_card": .07, "debit_card": .1, "wallet": .05, "netbanking": .12, "bnpl": .09}[m]
                fail *= BANK_FAIL[bank] if m != "wallet" else 1
                if sale and (12 <= ts.hour <= 14 or 20 <= ts.hour <= 23):
                    fail *= 1.9                       # gateway/bank load on sale peaks
                ok = random.random() > fail
                pay_events.extend(self.payment_event(order_id, m, bank, ok, amount, t))
                if ok:
                    paid = True
                    break
                if random.random() > .68:              # customer gives up
                    break
                t += timedelta(seconds=random.randint(30, 400))
                if random.random() < .35:
                    m = weighted_choice(["upi", "credit_card", "debit_card", "wallet"], [.6, .15, .15, .1])
            method = m
        # ---- lifecycle
        promised = (ts + timedelta(days={1: 4, 2: 5, 3: 7}[tier])).date()
        shipped_at = delivered_at = None
        if not paid:
            status, final_ts = "payment_failed", t + timedelta(minutes=random.randint(1, 15))
        elif random.random() < (.07 if method == "cod" else .04):
            status, final_ts = "cancelled", ts + timedelta(hours=float(rng.uniform(.2, 22)))
        else:
            shipped_at = ts + timedelta(hours=float(rng.uniform(10, 46)) + (14 if sale else 0))
            transit = {1: 1.5, 2: 2.5, 3: 4}[tier] + rng.exponential(1.2) + (rng.uniform(0, 3) if sale else 0)
            attempt_at = shipped_at + timedelta(days=float(transit))
            rto_p = ({1: .06, 2: .1, 3: .16}[tier] if method == "cod" else .01) * (1.4 if first_order else 1)
            if random.random() < rto_p:
                status, final_ts = "rto", attempt_at + timedelta(days=float(rng.uniform(1, 4)))
            else:
                status, final_ts, delivered_at = "delivered", attempt_at, attempt_at
        late = delivered_at is not None and delivered_at.date() > promised

        if method == "cod" and status == "delivered":
            pay_events.append(self.cod_event(order_id, amount, delivered_at))

        # ---- order snapshots
        channel = weighted_choice(["android", "ios", "web", "mweb"], [.55, .18, .15, .12])
        app_version = None
        if channel in ("android", "ios"):
            rel = [v for v, r in APP_VERSIONS if r <= ts][::-1]
            app_version = weighted_choice(rel, [.55, .25, .12, .05, .03, .02][:len(rel)])
        base = dict(order_id=order_id, c=c, ts=ts, channel=channel, app_version=app_version, city=city,
                    coupon=coupon, coupon_amt=coupon_amt, items=items, items_total=items_total,
                    shipping=shipping, amount=amount, method=method, promised=promised)
        v1 = self.order_record(base, "placed", ts, None, None)
        self.emit["orders"].append((ts + timedelta(seconds=random.randint(1, 90)), v1))
        if random.random() < .008:                     # at-least-once delivery -> duplicate event
            self.emit["orders"].append((ts + timedelta(seconds=random.randint(90, 600)), v1))
        v2 = self.order_record(base, status, final_ts, shipped_at, delivered_at)
        self.emit["orders"].append((final_ts + timedelta(seconds=random.randint(1, 300)), v2))

        for pe_ts, pe in pay_events:
            self.emit["payments"].append((pe_ts, pe))

        # ---- returns (item level, only for delivered orders)
        if status == "delivered":
            for it in items:
                p = it["p"]
                prob = p["rbase"]
                prob *= 1.35 if it["size"] in EXTREME_SIZES else 1
                prob *= 1.25 if it["disc"] > .5 else 1
                prob *= 1.25 if method == "cod" else 1
                prob *= 1.35 if late else 1
                prob *= 1.15 if first_order else 1
                prob *= 1.2 if p["brand_tier"] == "budget" else .85 if p["brand_tier"] == "premium" else 1
                prob *= 1.15 if tier == 1 else 1
                if random.random() < min(prob * .8, .85):
                    self.make_return(order_id, it, delivered_at, late, method)

    def payment_event(self, order_id, method, bank, ok, amount, t):
        gw = weighted_choice(["razorpay", "payu", "cashfree"], [.5, .3, .2])
        fam = "card" if "card" in method else method
        if gw == "razorpay":
            pid, amt, ev_time = "pay_" + "".join(random.choices(string.ascii_letters + string.digits, k=14)), int(amount * 100), to_epoch(t)
        elif gw == "payu":
            pid, amt, ev_time = str(random.randint(400000000, 999999999)), float(amount), t.strftime("%Y-%m-%d %H:%M:%S")
        else:
            pid, amt, ev_time = f"cf_{random.randint(10**9, 10**10)}", f"{amount:.2f}", t.strftime("%Y-%m-%dT%H:%M:%S+05:30")
        rec = {"payment_id": pid, "order_id": order_id, "gateway": gw, "method": GATEWAY_METHOD[gw][method],
               "upi_app": weighted_choice(UPI_APPS, UPI_APP_W) if method == "upi" else None,
               "bank": bank if method != "wallet" else None,
               "status": GATEWAY_STATUS[gw][0 if ok else 1],
               "failure_reason": None if ok else random.choice(FAIL_REASONS[fam]),
               "amount": amt, "currency": "INR", "event_time": ev_time}
        received = t + timedelta(seconds=random.randint(1, 30))
        if random.random() < .03:                      # late-arriving webhook
            received = t + timedelta(hours=float(self.rng.uniform(2, 72)))
        rec["received_at"] = to_utc_iso(received)
        out = [(received, rec)]
        if random.random() < .02:                      # gateway retried the webhook
            dup = dict(rec)
            dup["received_at"] = to_utc_iso(received + timedelta(seconds=random.randint(5, 120)))
            out.append((received + timedelta(seconds=60), dup))
        return out

    def cod_event(self, order_id, amount, delivered_at):
        t = delivered_at + timedelta(minutes=random.randint(1, 90))
        rec = {"payment_id": f"cod_{order_id}", "order_id": order_id, "gateway": "cod_remittance", "method": "COD",
               "upi_app": None, "bank": None, "status": "collected", "failure_reason": None,
               "amount": float(amount), "currency": "INR", "event_time": t.strftime("%Y-%m-%d %H:%M:%S"),
               "received_at": to_utc_iso(t + timedelta(hours=random.randint(2, 30)))}
        return (t + timedelta(hours=12), rec)

    def make_return(self, order_id, it, delivered_at, late, method):
        rng = self.rng
        p = it["p"]
        w = {"size": 3.0 if p["size_type"] in ("apparel", "waist", "shoe") else .2,
             "quality": 2.2 if p["brand_tier"] == "budget" else 1.0,
             "not_as_shown": 1.2, "damaged": .6, "changed_mind": 1.0 + (1.5 if late else 0) + (.6 if method == "cod" else 0)}
        if it["size"] in EXTREME_SIZES:
            w["size"] *= 1.8
        reason_cat = weighted_choice(list(w), list(w.values()))
        reason = random.choice(RETURN_REASONS[reason_cat])
        days = rng.exponential(3.5) + .3
        if random.random() < .025:
            days = rng.uniform(16, 40)                  # outside 15-day window
        req = delivered_at + timedelta(days=float(days))
        if random.random() < .006:
            req = delivered_at - timedelta(days=random.randint(1, 3))   # bad data: before delivery
        rid = f"RT{zlib.crc32(it['line_id'].encode()):010d}"
        refund = it["sp"] * it["qty"]
        if random.random() < .01:
            refund *= 2                                 # double refund bug
        rejected = days > 15 or random.random() < .06
        pickup = req + timedelta(days=float(rng.uniform(.5, 3)))
        done = pickup + timedelta(days=float(rng.uniform(.5, 4)))
        fmt = lambda x: x.strftime("%d-%m-%Y") if x else None
        base = {"return_id": rid, "order_id": order_id, "line_id": it["line_id"], "product_id": p["product_id"],
                "return_reason": reason, "requested_date": fmt(req)}
        r1 = dict(base, return_status="Requested", pickup_date=None, refund_date=None, refund_amount=None)
        if rejected:
            r2 = dict(base, return_status=random.choice(["Rejected", "REJECTED"]), pickup_date=None,
                      refund_date=None, refund_amount=0)
        else:
            r2 = dict(base, return_status=random.choice(["Refunded", "refunded", "REFUND_COMPLETED"]),
                      pickup_date=fmt(pickup), refund_date=fmt(done), refund_amount=refund)
        self.emit["returns"].append((req + timedelta(hours=6), r1))
        self.emit["returns"].append((done, r2))

    def order_record(self, b, status, upd, shipped_at, delivered_at):
        c, ts, city = b["c"], b["ts"], b["city"]
        if b["app_version"] and b["app_version"].startswith("4."):
            created = to_epoch(ts, ms=True)              # old app sends epoch millis
        elif b["channel"] == "web" or (b["app_version"] or "").startswith("6."):
            created = ts.strftime("%Y-%m-%dT%H:%M:%S+05:30")
        else:
            created = ts.strftime("%Y-%m-%d %H:%M:%S")   # IST, no timezone
        pin = c["pincode"] if city is c["city"] else f"{city[4]}{random.randint(1, 99):03d}"
        if random.random() < .004:
            pin = random.choice([None, "N/A", "000000"])
        items = []
        for it in b["items"]:
            pid = it["p"]["product_id"]
            if random.random() < .003:
                pid = f"P9{random.randint(10000, 99999)}"  # orphan product id
            qty = it["qty"] if random.random() > .004 else random.choice([0, -1])
            sp = it["sp"] if random.random() > .003 else it["mrp"] + random.randint(10, 300)
            items.append({"line_id": it["line_id"], "product_id": pid, "size": it["size"], "quantity": qty,
                          "mrp": it["mrp"], "selling_price": sp})
        coupon = b["coupon"]
        if coupon and random.random() < .15:
            coupon = random.choice([coupon.lower(), f" {coupon}", coupon.title()])
        amount = b["amount"] if random.random() > .005 else b["amount"] + random.choice([-50, 79, 100])
        rec = {"order_id": b["order_id"],
               "customer_id": c["customer_id"] if random.random() > .001 else None,
               "order_status": status_text(status),
               "created_at": created,
               "updated_at": to_utc_iso(upd),
               "channel": b["channel"], "app_version": b["app_version"],
               "shipping_address": {"city": random.choice(city[5]) if random.random() < .2 else city[0],
                                    "state": city[1], "pincode": pin},
               "items": items,
               "coupon_code": coupon, "coupon_discount": b["coupon_amt"],
               "shipping_fee": b["shipping"], "order_amount": amount,
               "payment_method": b["method"],
               "promised_delivery_date": b["promised"].strftime("%Y-%m-%d"),
               "shipped_at": to_utc_iso(shipped_at) if shipped_at and upd >= shipped_at else None,
               "delivered_at": to_utc_iso(delivered_at) if delivered_at else None}
        if ts >= datetime(2026, 7, 1):                  # schema drift: new fields from app 6.x era
            rec["is_gift"] = random.random() < .06
            rec["delivery_slot"] = random.choice(["morning", "afternoon", "evening", None])
        return rec


# ---------------------------------------------------------------------------
# Writers
# ---------------------------------------------------------------------------
COLS = {
    "customers": ["customer_id", "full_name", "email", "phone", "gender", "date_of_birth", "city", "state",
                  "pincode", "signup_date", "acquisition_channel", "marketing_opt_in", "updated_at"],
    "products": ["product_id", "product_name", "brand", "master_category", "category", "gender", "mrp",
                 "cost_price", "launch_date", "is_active", "updated_at"],
    "returns": ["return_id", "order_id", "line_id", "product_id", "return_reason", "requested_date",
                "return_status", "pickup_date", "refund_date", "refund_amount"],
}
FORMAT = {"customers": "csv", "products": "csv", "returns": "csv", "orders": "json", "payments": "json"}


def write_batch(out_dir, entity, records, tag):
    if not records:
        return 0
    folder = os.path.join(out_dir, entity)
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"{entity}_{tag}.{FORMAT[entity]}")
    tmp = path + ".tmp"
    if FORMAT[entity] == "json":
        with open(tmp, "w", encoding="utf-8") as f:
            for r in records:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
    else:
        df = pd.DataFrame(records)
        cols = [c for c in COLS[entity] if c in df.columns]
        df[cols].to_csv(tmp, index=False, encoding="utf-8")
    os.replace(tmp, path)       # atomic: the ingestion job never sees half-written files
    return len(records)


def collect(world):
    return {entity: sorted(events, key=lambda x: x[0]) for entity, events in world.emit.items()}


def run_history(args):
    print("Building StyleKart world ...")
    w = World(args.seed, args.scale)
    data = collect(w)
    totals = defaultdict(int)
    month = HIST_START
    while month < HIST_END:
        nxt = datetime(month.year + (month.month == 12), month.month % 12 + 1, 1)
        tag = month.strftime("%Y_%m")
        for entity, events in data.items():
            recs = [r for ts, r in events if month <= ts < nxt]
            totals[entity] += write_batch(args.out, entity, recs, tag)
        month = nxt
    state = {"seed": args.seed, "scale": args.scale, "last_day": (HIST_END - timedelta(days=1)).strftime("%Y-%m-%d")}
    with open(os.path.join(args.out, "_generator_state.json"), "w") as f:
        json.dump(state, f)
    print("History written to", args.out)
    for k, v in totals.items():
        print(f"  {k:<10} {v:>9,} records")
    print("Next: run with --mode stream to simulate new days arriving.")


def run_stream(args):
    sp = os.path.join(args.out, "_generator_state.json")
    if not os.path.exists(sp):
        sys.exit("No _generator_state.json found. Run --mode history first.")
    state = json.load(open(sp))
    if state["seed"] != args.seed or state["scale"] != args.scale:
        print(f"Note: using seed={state['seed']} scale={state['scale']} from the history run.")
    print("Building StyleKart world ...")
    w = World(state["seed"], state["scale"])
    data = collect(w)
    day = datetime.fromisoformat(state["last_day"]) + timedelta(days=1)
    for b in range(args.batches):
        if day >= SIM_END - timedelta(days=1):
            print("Reached end of simulated period.")
            break
        nxt = day + timedelta(days=1)
        tag = day.strftime("%Y_%m_%d") + "_" + datetime.now().strftime("%H%M%S")
        counts = {e: write_batch(args.out, e, [r for ts, r in ev if day <= ts < nxt], tag) for e, ev in data.items()}
        state["last_day"] = day.strftime("%Y-%m-%d")
        json.dump(state, open(sp, "w"))
        print(f"[{datetime.now():%H:%M:%S}] batch {b + 1}/{args.batches} business day {day:%Y-%m-%d} -> "
              + ", ".join(f"{k}={v}" for k, v in counts.items()))
        day = nxt
        if b < args.batches - 1:
            time.sleep(args.interval)


def main():
    ap = argparse.ArgumentParser(description="StyleKart messy e-commerce data generator")
    ap.add_argument("--mode", choices=["history", "stream"], required=True)
    ap.add_argument("--out", required=True, help="landing folder, e.g. /Volumes/workspace/stylekart/raw")
    ap.add_argument("--scale", type=float, default=1.0, help="1.0 = ~120k orders in history")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--batches", type=int, default=5, help="stream mode: number of days to emit")
    ap.add_argument("--interval", type=int, default=60, help="stream mode: seconds between batches")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    run_history(args) if args.mode == "history" else run_stream(args)


if __name__ == "__main__":
    main()
