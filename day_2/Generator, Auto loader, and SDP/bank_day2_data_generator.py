# Databricks notebook source
# MAGIC %md
# MAGIC # Day 2 · Nepal banking data generator (synthetic, no real people)
# MAGIC Creates 8 CSV entities in a Unity Catalog volume. **Run it BEFORE class with batch = 1.** During class you run batch 2, then 3 (new files "arrive").
# MAGIC
# MAGIC | batch widget | What it writes | Used for |
# MAGIC |---|---|---|
# MAGIC | `1` | First load of all 8 entities | Before class |
# MAGIC | `2` | Incremental files: new + changed rows, duplicates, late and bad data | Class: "only new files load" |
# MAGIC | `3` | Same entities with a NEW column (`device_type`, `email_verified`) | Class: schema evolution |
# MAGIC | `edge` | 2 broken files in `_edge_cases/` (not in the watched folders) | Class: exceptional cases |
# MAGIC | `reset` | Deletes everything under the banking folder | Start over |
# MAGIC
# MAGIC Files land in `/Volumes/<catalog>/<schema>/<volume>/banking/<entity>/`. Data is random but **seeded**, so every run gives the same data.
# MAGIC
# MAGIC **Entities:** `customers, branches, products, accounts, transactions, loans, loan_repayments, exchange_rates`

# COMMAND ----------

dbutils.widgets.text("catalog", "dev_prashantn")
dbutils.widgets.text("schema", "bronze")
dbutils.widgets.text("volume", "landing")
dbutils.widgets.dropdown("batch", "1", ["1", "2", "3", "edge", "reset"])

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA  = dbutils.widgets.get("schema").strip()
VOLUME  = dbutils.widgets.get("volume").strip()
BATCH   = dbutils.widgets.get("batch")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
BASE = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/banking"
print("batch:", BATCH, "| folder:", BASE)

# COMMAND ----------

import csv, os, random
from datetime import date, datetime, timedelta

CUT1 = date(2026, 11, 15)    # batch 1 covers data up to here
CUT2 = date(2026, 11, 25)    # batch 2 covers 16 Nov - 25 Nov
START = date(2026, 10, 1)

def fmt_d(d):  return d.strftime("%Y-%m-%d")
def fmt_ts(d): return d.strftime("%Y-%m-%d %H:%M:%S")
def rand_date(R, a, b): return a + timedelta(days=R.randint(0, (b - a).days))
def wchoice(R, pairs):  return R.choices([p[0] for p in pairs], weights=[p[1] for p in pairs])[0]
def add_months(d, k):
    m = d.month - 1 + k
    return date(d.year + m // 12, m % 12 + 1, min(d.day, 28))

def write_csv(entity, filename, header, rows):
    folder = f"{BASE}/{entity}"
    os.makedirs(folder, exist_ok=True)
    with open(f"{folder}/{filename}", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)
    print(f"  {entity}/{filename}: {len(rows)} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reference data (Nepal)

# COMMAND ----------

FIRST = ["Aarav","Sita","Bikash","Anita","Rohan","Maya","Sunita","Prakash","Rajesh","Kamala","Binod","Sabina","Dipak","Gita",
         "Suresh","Pooja","Ramesh","Nirmala","Bishal","Sarita","Krishna","Laxmi","Ganesh","Manisha","Roshan","Anju","Sandeep","Rina","Hari","Bimala"]
LAST  = ["Sharma","Gurung","Thapa","Rai","Karki","Shrestha","Adhikari","Poudel","Tamang","Magar","Basnet","Khadka","Bhandari","Limbu",
         "Chaudhary","Yadav","Mishra","Joshi","Neupane","Koirala","Dahal","Shah","Bista","Rana","Subedi"]
BIZ   = ["Traders","Enterprises","Hydropower","Agro","Construction","Trading Concern","Suppliers","Hospitality"]
OCCUP = ["Businessperson","Teacher","Farmer","Engineer","Student","Foreign Employment","Government Employee","Doctor","Shopkeeper","Software Developer"]

# (province, district, city)
GEO = [("Koshi","Morang","Biratnagar"),("Koshi","Sunsari","Dharan"),("Koshi","Jhapa","Birtamod"),
       ("Madhesh","Dhanusha","Janakpur"),("Madhesh","Parsa","Birgunj"),("Madhesh","Saptari","Rajbiraj"),
       ("Bagmati","Kathmandu","Kathmandu"),("Bagmati","Lalitpur","Lalitpur"),("Bagmati","Bhaktapur","Bhaktapur"),
       ("Bagmati","Chitwan","Bharatpur"),("Bagmati","Makwanpur","Hetauda"),
       ("Gandaki","Kaski","Pokhara"),("Gandaki","Baglung","Baglung"),("Gandaki","Gorkha","Gorkha"),
       ("Lumbini","Rupandehi","Butwal"),("Lumbini","Rupandehi","Bhairahawa"),("Lumbini","Banke","Nepalgunj"),("Lumbini","Dang","Ghorahi"),
       ("Karnali","Surkhet","Birendranagar"),("Karnali","Jumla","Chandannath"),
       ("Sudurpashchim","Kailali","Dhangadhi"),("Sudurpashchim","Kanchanpur","Bhimdatta")]

BRANCH_DEFS = [
 ("BR001","Head Office Durbarmarg","HEAD_OFFICE","Bagmati","Kathmandu","Kathmandu"),
 ("BR002","New Road Branch","BRANCH","Bagmati","Kathmandu","Kathmandu"),
 ("BR003","Thamel Branch","BRANCH","Bagmati","Kathmandu","Kathmandu"),
 ("BR004","Baneshwor Branch","BRANCH","Bagmati","Kathmandu","Kathmandu"),
 ("BR005","Patan Branch","BRANCH","Bagmati","Lalitpur","Lalitpur"),
 ("BR006","Bhaktapur Branch","BRANCH","Bagmati","Bhaktapur","Bhaktapur"),
 ("BR007","Bharatpur Branch","BRANCH","Bagmati","Chitwan","Bharatpur"),
 ("BR008","Hetauda Branch","BRANCH","Bagmati","Makwanpur","Hetauda"),
 ("BR009","Pokhara Provincial Office","PROVINCIAL_OFFICE","Gandaki","Kaski","Pokhara"),
 ("BR010","Pokhara Lakeside Branch","BRANCH","Gandaki","Kaski","Pokhara"),
 ("BR011","Baglung Branch","BRANCH","Gandaki","Baglung","Baglung"),
 ("BR012","Gorkha Branch","BRANCH","Gandaki","Gorkha","Gorkha"),
 ("BR013","Biratnagar Provincial Office","PROVINCIAL_OFFICE","Koshi","Morang","Biratnagar"),
 ("BR014","Dharan Branch","BRANCH","Koshi","Sunsari","Dharan"),
 ("BR015","Birtamod Branch","BRANCH","Koshi","Jhapa","Birtamod"),
 ("BR016","Janakpur Provincial Office","PROVINCIAL_OFFICE","Madhesh","Dhanusha","Janakpur"),
 ("BR017","Birgunj Branch","BRANCH","Madhesh","Parsa","Birgunj"),
 ("BR018","Rajbiraj Branch","BRANCH","Madhesh","Saptari","Rajbiraj"),
 ("BR019","Butwal Provincial Office","PROVINCIAL_OFFICE","Lumbini","Rupandehi","Butwal"),
 ("BR020","Bhairahawa Branch","BRANCH","Lumbini","Rupandehi","Bhairahawa"),
 ("BR021","Nepalgunj Branch","BRANCH","Lumbini","Banke","Nepalgunj"),
 ("BR022","Ghorahi Branch","BRANCH","Lumbini","Dang","Ghorahi"),
 ("BR023","Birendranagar Provincial Office","PROVINCIAL_OFFICE","Karnali","Surkhet","Birendranagar"),
 ("BR024","Jumla Extension Counter","EXTENSION_COUNTER","Karnali","Jumla","Chandannath"),
 ("BR025","Dhangadhi Provincial Office","PROVINCIAL_OFFICE","Sudurpashchim","Kailali","Dhangadhi"),
 ("BR026","Mahendranagar Branch","BRANCH","Sudurpashchim","Kanchanpur","Bhimdatta"),
]

# (id, name, category, type, rate %, min balance)
PRODUCT_DEFS = [
 ("PRD001","Regular Savings","DEPOSIT","SAVINGS",3.50,500),
 ("PRD002","Premium Savings","DEPOSIT","SAVINGS",4.50,50000),
 ("PRD003","Youth Savings","DEPOSIT","SAVINGS",4.00,0),
 ("PRD004","Current Account","DEPOSIT","CURRENT",0.00,10000),
 ("PRD005","Fixed Deposit 1 Year","DEPOSIT","FIXED_DEPOSIT",7.00,25000),
 ("PRD006","Fixed Deposit 3 Year","DEPOSIT","FIXED_DEPOSIT",7.50,25000),
 ("PRD007","Recurring Deposit","DEPOSIT","RECURRING",6.50,1000),
 ("PRD008","Home Loan","LOAN","HOME_LOAN",9.50,0),
 ("PRD009","Auto Loan","LOAN","AUTO_LOAN",11.00,0),
 ("PRD010","Personal Loan","LOAN","PERSONAL_LOAN",12.50,0),
 ("PRD011","Business Loan","LOAN","BUSINESS_LOAN",11.50,0),
 ("PRD012","Education Loan","LOAN","EDUCATION_LOAN",10.00,0),
]
DEPOSIT_W = [("PRD001",45),("PRD002",12),("PRD003",10),("PRD004",12),("PRD005",8),("PRD006",4),("PRD007",9)]
# product -> (amount range, tenure range, collateral options)
LOAN_RULES = {
 "PRD008": ((1_500_000, 15_000_000), (120, 240), ["Land & Building"]),
 "PRD009": ((1_000_000, 6_000_000),  (36, 84),   ["Vehicle"]),
 "PRD010": ((100_000, 1_000_000),    (12, 36),   ["Salary Assignment", "Fixed Deposit"]),
 "PRD011": ((500_000, 20_000_000),   (12, 120),  ["Land & Building", "Stock & Receivables", "Fixed Deposit"]),
 "PRD012": ((200_000, 2_000_000),    (36, 96),   ["Guarantor"]),
}

TXN_TYPES = [("DEPOSIT",15),("WITHDRAWAL",20),("TRANSFER",20),("BILL_PAYMENT",12),("QR_PAYMENT",20),
             ("REMITTANCE_CREDIT",4),("FEE",4),("INTEREST_CREDIT",5)]
CHANNELS = {
 "DEPOSIT":[("BRANCH",60),("ATM",20),("CONNECTIPS",20)],
 "WITHDRAWAL":[("ATM",70),("BRANCH",30)],
 "TRANSFER":[("MOBILE_BANKING",50),("INTERNET_BANKING",20),("CONNECTIPS",30)],
 "BILL_PAYMENT":[("MOBILE_BANKING",60),("INTERNET_BANKING",40)],
 "QR_PAYMENT":[("FONEPAY_QR",100)],
 "REMITTANCE_CREDIT":[("CONNECTIPS",50),("REMIT_PARTNER",50)],
 "FEE":[("SYSTEM",100)],
 "INTEREST_CREDIT":[("SYSTEM",100)],
}
CREDIT_TYPES = {"DEPOSIT", "REMITTANCE_CREDIT", "INTEREST_CREDIT"}
AMT_PARAMS = {"DEPOSIT":(9.6,1.0),"WITHDRAWAL":(8.3,0.7),"TRANSFER":(9.0,1.3),"BILL_PAYMENT":(7.3,0.8),
              "QR_PAYMENT":(6.3,1.0),"REMITTANCE_CREDIT":(11.3,0.8),"FEE":(4.5,0.6),"INTEREST_CREDIT":(6.5,1.0)}
HOUR_W = [1,1,1,1,1,2,4,6,8,8,8,8,8,8,8,8,9,10,10,8,6,4,2,1]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Builders (same seed = same data every run)

# COMMAND ----------

CUST_HDR = ["customer_id","full_name","customer_type","gender","date_of_birth","citizenship_no","pan_no","mobile_no","email",
            "province","district","city","occupation","customer_segment","kyc_status","onboarding_date","updated_at"]
ACCT_HDR = ["account_id","account_number","customer_id","product_id","branch_id","open_date","status","currency","current_balance","updated_at"]
TXN_HDR  = ["txn_id","account_id","txn_ts","txn_type","channel","amount","currency","dr_cr","status","related_txn_id","narration"]
LOAN_HDR = ["loan_id","customer_id","product_id","branch_id","sanctioned_amount","interest_rate","tenure_months","disbursement_date",
            "maturity_date","collateral_type","status","outstanding_principal","updated_at"]
REPAY_HDR= ["repayment_id","loan_id","installment_no","due_date","paid_date","emi_amount","principal_paid","interest_paid","penalty_paid","status","updated_at"]
FX_HDR   = ["rate_date","currency_code","currency_name","unit","buy_rate","sell_rate"]
BRANCH_HDR=["branch_id","branch_name","branch_type","province","district","city","opened_date","status","updated_at"]
PROD_HDR = ["product_id","product_name","product_category","product_type","interest_rate","min_balance","currency","status","launch_date","updated_at"]

def make_customer(R, n, on_start, on_end):
    biz = R.random() < 0.15
    prov, dist, city = R.choice(GEO)
    onboard = rand_date(R, on_start, on_end)
    c = {"customer_id": f"C{n:05d}", "province": prov, "district": dist, "city": city,
         "onboarding_date": onboard, "updated_at": datetime(onboard.year, onboard.month, onboard.day, 10, 0, 0)}
    if biz:
        last = R.choice(LAST)
        c.update(full_name=f"{last} {R.choice(BIZ)} Pvt. Ltd.", customer_type="BUSINESS", gender="", date_of_birth="",
                 citizenship_no="", pan_no=str(R.randint(10**8, 10**9 - 1)), occupation="Business",
                 customer_segment="SME" if R.random() < 0.7 else "Corporate",
                 email=f"info{n}@example.com" if R.random() < 0.8 else "")
    else:
        first, last = R.choice(FIRST), R.choice(LAST)
        c.update(full_name=f"{first} {last}", customer_type="INDIVIDUAL", gender=R.choices(["Male","Female","Other"], [48,50,2])[0],
                 date_of_birth=fmt_d(rand_date(R, date(1958,1,1), date(2006,12,31))),
                 citizenship_no=f"{R.randint(10,99)}-{R.randint(1,77):02d}-{R.randint(60,80)}-{R.randint(10000,99999)}",
                 pan_no=str(R.randint(10**8, 10**9 - 1)) if R.random() < 0.8 else "",
                 occupation=R.choice(OCCUP), customer_segment="Priority" if R.random() < 0.15 else "Retail",
                 email=f"{first.lower()}.{last.lower()}{n}@example.com" if R.random() < 0.75 else "")
    mob = f"98{R.randint(10000000, 99999999)}"
    c["mobile_no"] = ("+977-" + mob) if R.random() < 0.9 else mob          # edge: mixed phone formats
    c["kyc_status"] = wchoice(R, [("Verified",80),("Pending",15),("Expired",5)])
    return c

def noisy_province(NR, p):
    r = NR.random()
    if r < 0.92: return p
    if r < 0.95: return p.lower()
    if r < 0.98: return p + " Province"
    return p.upper()

def cust_row(c, NR):
    return [c["customer_id"], c["full_name"], c["customer_type"], c["gender"], c["date_of_birth"], c["citizenship_no"], c["pan_no"],
            c["mobile_no"], c["email"], noisy_province(NR, c["province"]), c["district"], c["city"], c["occupation"],
            c["customer_segment"], c["kyc_status"], fmt_d(c["onboarding_date"]), fmt_ts(c["updated_at"])]

def make_account(R, n, cust, branches):
    same = [b for b in branches if b["province"] == cust["province"]]
    br = R.choice(same) if same and R.random() < 0.85 else R.choice(branches)
    pid = "PRD004" if cust["customer_type"] == "BUSINESS" and R.random() < 0.8 else wchoice(R, DEPOSIT_W)
    open_d = max(cust["onboarding_date"], cust["onboarding_date"] + timedelta(days=R.randint(0, 20)))
    status = wchoice(R, [("ACTIVE",90),("DORMANT",7),("CLOSED",3)])
    return {"account_id": f"A{n:06d}", "account_number": str(R.randint(10**13, 10**14 - 1)), "customer_id": cust["customer_id"],
            "product_id": pid, "branch_id": br["branch_id"], "open_date": open_d, "status": status,
            "currency": "USD" if R.random() < 0.04 else "NPR",
            "current_balance": 0.0 if status == "CLOSED" else round(R.lognormvariate(10, 1.4), 2),
            "updated_at": datetime(open_d.year, open_d.month, open_d.day, 10, 0, 0)}

def acct_row(a, blank_branch=False):
    return [a["account_id"], a["account_number"], a["customer_id"], a["product_id"], "" if blank_branch else a["branch_id"],
            fmt_d(a["open_date"]), a["status"], a["currency"], f'{a["current_balance"]:.2f}', fmt_ts(a["updated_at"])]

def make_txn(R, tid, acct, d_from, d_to):
    ttype = wchoice(R, TXN_TYPES)
    channel = wchoice(R, CHANNELS[ttype])
    day = rand_date(R, d_from, d_to)
    ts = datetime(day.year, day.month, day.day, R.choices(range(24), HOUR_W)[0], R.randint(0, 59), R.randint(0, 59))
    mu, sg = AMT_PARAMS[ttype]
    amt = round(R.lognormvariate(mu, sg), 2)
    if ttype == "WITHDRAWAL": amt = float(max(500, round(amt / 500) * 500))
    status = wchoice(R, [("SUCCESS",95),("FAILED",5)])
    if R.random() < 0.03: status = R.choice(["success", "Success", " SUCCESS "])      # edge: messy status text
    return [tid, acct["account_id"], fmt_ts(ts), ttype, channel, f"{amt:.2f}", acct["currency"],
            "CR" if ttype in CREDIT_TYPES else "DR", status, "", f"{ttype} via {channel}"]

def schedule(P, rate, n, disb):
    r = rate / 100 / 12
    emi = P * r * (1 + r) ** n / ((1 + r) ** n - 1)
    bal, out = P, []
    for k in range(1, n + 1):
        interest = bal * r
        principal = emi - interest
        bal = max(bal - principal, 0.0)
        out.append((k, add_months(disb, k), round(emi, 2), round(principal, 2), round(interest, 2), round(bal, 2)))
    return out

def fx_series():
    R = random.Random(7)
    base = {"USD":("US Dollar",1,152.2),"EUR":("Euro",1,174.0),"GBP":("UK Pound Sterling",1,204.1),
            "AUD":("Australian Dollar",1,105.7),"JPY":("Japanese Yen",10,9.41),"INR":("Indian Rupee",100,160.00)}
    rows, cur, d = [], {k: v[2] for k, v in base.items()}, START
    while d <= CUT2:
        for code, (name, unit, _) in base.items():
            if code != "INR": cur[code] *= (1 + R.gauss(0, 0.002))
            buy = 160.00 if code == "INR" else round(cur[code], 2)
            sell = 160.15 if code == "INR" else round(buy * 1.0039, 2)
            rows.append((d, [fmt_d(d), code, name, unit, f"{buy:.2f}", f"{sell:.2f}"]))
        d += timedelta(days=1)
    return rows

# COMMAND ----------

def build_world():
    R = random.Random(42)
    w = {}
    w["branches"] = [{"branch_id": b[0], "name": b[1], "type": b[2], "province": b[3], "district": b[4], "city": b[5],
                      "opened": rand_date(R, date(2006,1,1), date(2024,12,31))} for b in BRANCH_DEFS]
    w["customers"] = [make_customer(R, i, date(2019,1,1), date(2026,9,30)) for i in range(1, 201)]
    accts, n = [], 0
    for c in w["customers"]:
        k = R.choices([1,2,3], [60,30,10])[0] if c["customer_type"] == "INDIVIDUAL" else R.choices([1,2,3], [30,50,20])[0]
        for _ in range(k):
            n += 1
            accts.append(make_account(R, n, c, w["branches"]))
    w["accounts"] = accts
    # loans
    loans, ind = [], [c for c in w["customers"] if c["customer_type"] == "INDIVIDUAL"]
    bizc = [c for c in w["customers"] if c["customer_type"] == "BUSINESS"]
    for i in range(1, 61):
        pid = R.choice(["PRD008","PRD009","PRD010","PRD011","PRD012"])
        cust = R.choice(bizc if pid == "PRD011" else ind)
        (amin, amax), (tmin, tmax), coll = LOAN_RULES[pid]
        base_rate = [p[4] for p in PRODUCT_DEFS if p[0] == pid][0]
        P = round(R.randint(amin, amax), -3)
        rate = round(base_rate + R.uniform(-0.5, 0.5), 2)
        n_m = R.randint(tmin // 12, tmax // 12) * 12 if pid != "PRD010" else R.choice([12, 24, 36])
        disb = rand_date(R, date(2023,1,1), date(2026,9,30))
        sched = schedule(P, rate, n_m, disb)
        done = [s for s in sched if s[1] <= CUT1]
        status = "CLOSED" if len(done) >= n_m else ("OVERDUE" if R.random() < 0.08 else "ACTIVE")
        loans.append({"loan_id": f"L{i:05d}", "idx": i, "customer_id": cust["customer_id"], "product_id": pid,
                      "branch_id": R.choice(w["branches"])["branch_id"], "P": P, "rate": rate, "n": n_m, "disb": disb,
                      "collateral": R.choice(coll), "status": status, "sched": sched})
    w["loans"] = loans
    # transactions batch 1
    pool = [a for a in accts if a["status"] == "ACTIVE"]
    w["txns1"] = [make_txn(R, f"T{i:07d}", R.choice(pool), START, CUT1) for i in range(1, 3001)]
    return w

def loan_out(l, cutoff):
    done = [s for s in l["sched"] if s[1] <= cutoff]
    if len(done) >= l["n"]: return 0.0
    return l["P"] if not done else done[-1][5]

def loan_row(l, cutoff, status, upd):
    mat = l["sched"][-1][1]
    return [l["loan_id"], l["customer_id"], l["product_id"], l["branch_id"], f'{l["P"]:.2f}', f'{l["rate"]:.2f}', l["n"],
            fmt_d(l["disb"]), fmt_d(mat), l["collateral"], status, f"{loan_out(l, cutoff):.2f}", fmt_ts(upd)]

def repayment_rows(l, lo, hi, force_missed=()):
    """Installments with lo < due <= hi. Random draws are per-loan, so batch 1 never changes."""
    LR = random.Random(1000 + l["idx"])
    rows = []
    elapsed_hi = len([s for s in l["sched"] if s[1] <= hi])
    for (k, due, emi, princ, intr, bal) in l["sched"]:
        r1, r2, r3 = LR.random(), LR.random(), LR.randint(5, 25)       # fixed draws per installment
        if not (lo < due <= hi): continue
        missed = (l["status"] == "OVERDUE" and k > len([s for s in l["sched"] if s[1] <= CUT1]) - 2) or (l["loan_id"], k) in force_missed
        rid = f'R{l["idx"]:05d}-{k:03d}'
        if missed:
            rows.append([rid, l["loan_id"], k, fmt_d(due), "", f"{emi:.2f}", "0.00", "0.00", "0.00", "MISSED", fmt_ts(datetime(due.year, due.month, due.day, 17))])
        elif r1 < 0.88:
            pd = due + timedelta(days=int(r2 * 5) - 2)
            rows.append([rid, l["loan_id"], k, fmt_d(due), fmt_d(pd), f"{emi:.2f}", f"{princ:.2f}", f"{intr:.2f}", "0.00", "PAID", fmt_ts(datetime(pd.year, pd.month, pd.day, 17))])
        elif r1 < 0.97:
            pd = due + timedelta(days=r3)
            pen = round(emi * 0.0005 * r3, 2)
            rows.append([rid, l["loan_id"], k, fmt_d(due), fmt_d(pd), f"{emi:.2f}", f"{princ:.2f}", f"{intr:.2f}", f"{pen:.2f}", "LATE", fmt_ts(datetime(pd.year, pd.month, pd.day, 17))])
        else:
            pd = due + timedelta(days=int(r2 * 6))
            rows.append([rid, l["loan_id"], k, fmt_d(due), fmt_d(pd), f"{emi:.2f}", f"{princ/2:.2f}", f"{intr/2:.2f}", "0.00", "PARTIAL", fmt_ts(datetime(pd.year, pd.month, pd.day, 17))])
    return rows

# COMMAND ----------

# MAGIC %md
# MAGIC ## Batch writers

# COMMAND ----------

def write_batch1(w):
    NR = random.Random(99)
    print("Batch 1 (initial load):")
    write_csv("branches", "branches_001.csv", BRANCH_HDR,
              [[b["branch_id"], b["name"], b["type"], b["province"], b["district"], b["city"], fmt_d(b["opened"]), "ACTIVE", "2026-01-01 00:00:00"] for b in w["branches"]])
    write_csv("products", "products_001.csv", PROD_HDR,
              [[p[0], p[1], p[2], p[3], f"{p[4]:.2f}", p[5], "NPR", "ACTIVE", "2020-01-01", "2026-01-01 00:00:00"] for p in PRODUCT_DEFS])
    write_csv("customers", "customers_001.csv", CUST_HDR, [cust_row(c, NR) for c in w["customers"]])
    blank = {5, 77, 140}                                                                   # edge: 3 accounts without a branch
    write_csv("accounts", "accounts_001.csv", ACCT_HDR, [acct_row(a, i in blank) for i, a in enumerate(w["accounts"])])
    tx = [list(r) for r in w["txns1"]]
    for i, s in zip((10, 400, 1200), ("1,25,000.00", "2,50,000.00", "85,000.00")): tx[i][5] = s   # edge: Nepali digit grouping
    for i in (50, 900, 2100): tx[i][1] = "A999999"                                          # edge: account that does not exist
    write_csv("transactions", "transactions_001.csv", TXN_HDR, tx)
    write_csv("loans", "loans_001.csv", LOAN_HDR, [loan_row(l, CUT1, l["status"], datetime(2026, 11, 15, 9)) for l in w["loans"]])
    rep = [r for l in w["loans"] for r in repayment_rows(l, date(1900,1,1), CUT1)]
    write_csv("loan_repayments", "loan_repayments_001.csv", REPAY_HDR, rep)
    write_csv("exchange_rates", "exchange_rates_001.csv", FX_HDR, [r for d, r in fx_series() if d <= CUT1])

def write_batch2(w):
    R, NR = random.Random(43), random.Random(98)
    print("Batch 2 (incremental: new + changed + dirty):")
    # customers: 15 new, 12 changed, 2 customers appear twice (last updated_at wins)
    new_c = [make_customer(R, 201 + i, date(2026,11,16), CUT2) for i in range(15)]
    existing = [c for c in w["customers"] if c["customer_type"] == "INDIVIDUAL"]
    upd, used = [], set()
    def pick(cond, k):
        cands = [c for c in existing if cond(c) and c["customer_id"] not in used]
        ch = R.sample(cands, k); used.update(c["customer_id"] for c in ch); return ch
    for c in pick(lambda c: True, 3):                                   # moved to another city
        old = dict(c); old["updated_at"] = datetime(2026,11,17,11,0,0)
        old["province"], old["district"], old["city"] = R.choice(GEO)   # intermediate version
        upd.append(old)
        n = dict(c); n["province"], n["district"], n["city"] = R.choice(GEO); n["updated_at"] = datetime(2026,11,22,15,30,0); upd.append(n)
    for c in pick(lambda c: c["customer_segment"] == "Retail", 4):      # upgraded to Priority
        n = dict(c); n["customer_segment"] = "Priority"; n["updated_at"] = datetime(2026,11,20,12,0,0); upd.append(n)
    for c in pick(lambda c: c["kyc_status"] == "Pending", 3):           # KYC completed
        n = dict(c); n["kyc_status"] = "Verified"; n["updated_at"] = datetime(2026,11,21,9,0,0); upd.append(n)
    for c in pick(lambda c: True, 2):                                   # new mobile number
        n = dict(c); n["mobile_no"] = "+977-98" + str(R.randint(10000000, 99999999)); n["updated_at"] = datetime(2026,11,23,14,0,0); upd.append(n)
    write_csv("customers", "customers_002.csv", CUST_HDR, [cust_row(c, NR) for c in new_c + upd])
    # accounts: new ones + status changes
    n0, new_a = len(w["accounts"]), []
    for i, c in enumerate(new_c):
        new_a.append(make_account(R, n0 + 1 + i, c, w["branches"]))
    for j in range(7):
        new_a.append(make_account(R, n0 + 16 + j, R.choice(w["customers"]), w["branches"]))
    for a in new_a:
        a["status"], a["open_date"] = "ACTIVE", rand_date(R, date(2026,11,16), CUT2)
        a["updated_at"] = datetime(a["open_date"].year, a["open_date"].month, a["open_date"].day, 10)
    chg = []
    for a in R.sample([a for a in w["accounts"] if a["status"] == "ACTIVE"], 8):
        n = dict(a); n["status"] = "DORMANT" if len(chg) < 6 else "CLOSED"
        if n["status"] == "CLOSED": n["current_balance"] = 0.0
        n["updated_at"] = datetime(2026,11,rand_date(R, date(2026,11,18), CUT2).day,16,0,0); chg.append(n)
    write_csv("accounts", "accounts_002.csv", ACCT_HDR, [acct_row(a) for a in new_a + chg])
    # products: two rate changes
    ch = {"PRD001": 3.25, "PRD005": 6.75}
    write_csv("products", "products_002.csv", PROD_HDR,
              [[p[0], p[1], p[2], p[3], f"{ch[p[0]]:.2f}", p[5], "NPR", "ACTIVE", "2020-01-01", "2026-11-20 10:00:00"] for p in PRODUCT_DEFS if p[0] in ch])
    # transactions: 800 normal + duplicates + late + future + bad amount + reversals + orphans
    pool = [a for a in w["accounts"] if a["status"] == "ACTIVE"] + new_a
    tx = [make_txn(R, f"T{1000000 + i}", R.choice(pool), date(2026,11,16), CUT2) for i in range(1, 801)]
    late = [make_txn(R, f"T{1000800 + i}", R.choice(pool), date(2026,10,5), date(2026,10,25)) for i in range(1, 16)]
    fut = [make_txn(R, f"T{1000820 + i}", R.choice(pool), date(2026,12,1), date(2026,12,9)) for i in range(1, 4)]
    dups = [list(r) for r in R.sample(w["txns1"], 20)]                  # exact resend of old txn_ids
    originals = [r for r in w["txns1"] if r[8].strip().upper() == "SUCCESS" and r[7] == "DR" and r[1] != "A999999"]
    rev = []
    for i, o in enumerate(R.sample(originals, 10)):
        d = rand_date(R, date(2026,11,16), CUT2)
        rev.append([f"T{1000830 + i}", o[1], fmt_ts(datetime(d.year, d.month, d.day, 11, 0, 0)), "REVERSAL", "SYSTEM", o[5], o[6], "CR", "SUCCESS", o[0], f"Reversal of {o[0]}"])
    for i in (3, 250, 500, 700): tx[i][5] = "N/A"                        # edge: amount is text
    for i in (20, 330, 410, 520, 610, 790): tx[i][1] = "A999999"         # edge: unknown account
    write_csv("transactions", "transactions_002.csv", TXN_HDR, tx + late + fut + dups + rev)
    # loans: new loans + outstanding refresh + 4 flipped to OVERDUE (their window installment is MISSED)
    loans2, force = [], set()
    flip = R.sample([l for l in w["loans"] if l["status"] == "ACTIVE" and any(CUT1 < s[1] <= CUT2 for s in l["sched"])], 4)
    for l in flip:
        k = [s[0] for s in l["sched"] if CUT1 < s[1] <= CUT2][0]; force.add((l["loan_id"], k))
    flip_ids = {l["loan_id"] for l in flip}
    rep = []
    for l in w["loans"]:
        rr = repayment_rows(l, CUT1, CUT2, force)
        rep += rr
        if rr:
            st = "OVERDUE" if l["loan_id"] in flip_ids else ("CLOSED" if len([s for s in l["sched"] if s[1] <= CUT2]) >= l["n"] else l["status"])
            loans2.append(loan_row(l, CUT2, st, datetime(2026, 11, 25, 9)))
    ind = [c for c in w["customers"] if c["customer_type"] == "INDIVIDUAL"]
    for i in range(5):
        pid = R.choice(["PRD008","PRD009","PRD010","PRD012"]); (amin, amax), (tmin, tmax), coll = LOAN_RULES[pid]
        P = round(R.randint(amin, amax), -3); rate = round([p[4] for p in PRODUCT_DEFS if p[0] == pid][0] + R.uniform(-0.5, 0.5), 2)
        n_m = R.randint(tmin // 12, tmax // 12) * 12 if pid != "PRD010" else R.choice([12, 24, 36])
        l = {"loan_id": f"L{61 + i:05d}", "customer_id": R.choice(ind)["customer_id"], "product_id": pid, "branch_id": R.choice(w["branches"])["branch_id"],
             "P": P, "rate": rate, "n": n_m, "disb": rand_date(R, date(2026,11,16), CUT2), "collateral": R.choice(coll)}
        l["sched"] = schedule(P, rate, n_m, l["disb"]); loans2.append(loan_row(l, CUT2, "ACTIVE", datetime(2026, 11, 25, 9)))
    write_csv("loans", "loans_002.csv", LOAN_HDR, loans2)
    write_csv("loan_repayments", "loan_repayments_002.csv", REPAY_HDR, rep)
    write_csv("exchange_rates", "exchange_rates_002.csv", FX_HDR, [r for d, r in fx_series() if CUT1 < d <= CUT2])

def write_batch3(w):
    R, NR = random.Random(44), random.Random(97)
    print("Batch 3 (schema change: NEW columns):")
    new_c = [make_customer(R, 216 + i, date(2026,11,26), date(2026,11,28)) for i in range(8)]
    write_csv("customers", "customers_003.csv", CUST_HDR + ["email_verified"],
              [cust_row(c, NR) + [R.choice(["true", "false"])] for c in new_c])
    pool = [a for a in w["accounts"] if a["status"] == "ACTIVE"]
    tx = [make_txn(R, f"T{2000000 + i}", R.choice(pool), date(2026,11,26), date(2026,11,28)) + [R.choice(["ANDROID","IOS","WEB","NONE"])] for i in range(1, 61)]
    write_csv("transactions", "transactions_003.csv", TXN_HDR + ["device_type"], tx)

def write_edge():
    print("Edge-case files (NOT in the watched folders):")
    good = ["T9000001", "A000001", "2026-11-20 10:00:00", "DEPOSIT", "BRANCH", "5000.00", "NPR", "CR", "SUCCESS", "", "ok"]
    write_csv("_edge_cases", "transactions_bad_header.csv",
              ["Txn ID","Account ID","Txn Time","Txn Type","Channel","Amount","Currency","DR/CR","Status"],
              [["T9100001","A000001","2026-11-20 10:00:00","DEPOSIT","BRANCH","5000.00","NPR","CR","SUCCESS"],
               ["T9100002","A000002","2026-11-20 11:00:00","WITHDRAWAL","ATM","2000.00","NPR","DR","SUCCESS"]])
    write_csv("_edge_cases", "transactions_malformed.csv", TXN_HDR,
              [good,
               ["T9200002","A000002","2026-11-20 11:00:00","WITHDRAWAL","ATM","2000.00"],                                   # too few fields
               ["T9200003","A000003","2026-11-20 12:00:00","TRANSFER","MOBILE_BANKING","900.00","NPR","DR","SUCCESS","","x","EXTRA","FIELDS"],   # too many fields
               ["T9200004","A000004","not-a-date","QR_PAYMENT","FONEPAY_QR","150.00","NPR","DR","SUCCESS","","bad timestamp"],
               ["T9200005","A000005","2026-11-20 13:00:00","DEPOSIT","BRANCH","ten thousand","NPR","CR","SUCCESS","","bad amount"]])

# COMMAND ----------

if BATCH == "reset":
    dbutils.fs.rm(BASE, True)
    print("Deleted", BASE, "- now also drop the pipeline tables / checkpoints if you created them.")
else:
    world = build_world()
    {"1": lambda: write_batch1(world), "2": lambda: write_batch2(world), "3": lambda: write_batch3(world), "edge": write_edge}[BATCH]()
    print("\nDone. Files now in the volume:")
    for entity in sorted(os.listdir(BASE)):
        print(" ", entity, "->", sorted(os.listdir(f"{BASE}/{entity}")))
