# -*- coding: utf-8 -*-
"""TSETMC options collector v2: full option chain + all underlyings + sampled option books."""
import argparse, json, logging, sqlite3, sys, time
from datetime import datetime, date, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
import requests

TZ=ZoneInfo("Asia/Tehran")
BASE="https://cdn.tsetmc.com/api"
OPTION_URL=BASE+"/Instrument/GetInstrumentOptionMarketWatch/0"
BEST_URL=BASE+"/BestLimits/{}"
DB=Path("data/iran_options_v2.db")
OUT=Path("data")
HEADERS={"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
         "Accept":"application/json, text/plain, */*","Origin":"https://www.tsetmc.com","Referer":"https://www.tsetmc.com/"}
logging.basicConfig(level=logging.INFO,format="%(asctime)s | %(levelname)s | %(message)s",datefmt="%Y-%m-%d %H:%M:%S")
log=logging.getLogger("tsetmc-v2")
session=requests.Session()
session.headers.update(HEADERS)

def get_json(url,timeout=25):
    err=None
    for n in range(3):
        try:
            r=session.get(url,timeout=timeout); r.raise_for_status()
            data=r.json()
            if not isinstance(data,dict): raise ValueError("JSON response is not an object")
            return data
        except Exception as e:
            err=e; log.warning("Request %s/3 failed: %s | %s",n+1,url,e)
            if n<2: time.sleep(1+n*2)
    raise RuntimeError(f"Request failed after 3 attempts: {url} ({err})")

def num(x):
    try: return float(x) if x not in (None,"") else None
    except (ValueError,TypeError): return None

def normalize(payload):
    rows=payload.get("instrumentOptMarketWatch")
    if not isinstance(rows,list): raise ValueError("instrumentOptMarketWatch missing or not a list")
    out=[]
    for r in rows:
        if not isinstance(r,dict): continue
        common={"underlying_ins_code":str(r.get("uaInsCode") or ""),
          "underlying_symbol":r.get("lval30_UA"),"expiry":r.get("endDate"),
          "strike":num(r.get("strikePrice")),"remaining_days":r.get("remainedDay"),
          "underlying_last":num(r.get("pDrCotVal_UA")),"underlying_close":num(r.get("pClosing_UA")),
          "contract_size":num(r.get("contractSize"))}
        for side,kind in (("C","CALL"),("P","PUT")):
            code=r.get(f"insCode_{side}")
            if not code: continue
            out.append({**common,"side":kind,"option_ins_code":str(code),
              "option_symbol":r.get(f"lVal18AFC_{side}") or r.get(f"lVal30_{side}"),
              "option_full_name":r.get(f"lVal30_{side}"),
              "last":num(r.get(f"pDrCotVal_{side}")),"close":num(r.get(f"pClosing_{side}")),
              "volume":num(r.get(f"qTotTran5J_{side}")),"trades":num(r.get(f"zTotTran_{side}")),
              "value":num(r.get(f"qTotCap_{side}")),"bid":num(r.get(f"pMeDem_{side}")),
              "bid_qty":num(r.get(f"qTitMeDem_{side}")),"ask":num(r.get(f"pMeOf_{side}")),
              "ask_qty":num(r.get(f"qTitMeOf_{side}")),"raw":json.dumps(r,ensure_ascii=False)})
    return out

def init_db():
    OUT.mkdir(exist_ok=True)
    with sqlite3.connect(DB) as c:
        c.execute("""CREATE TABLE IF NOT EXISTS option_snapshots(
        id INTEGER PRIMARY KEY,captured_at TEXT,side TEXT,option_ins_code TEXT,option_symbol TEXT,
        option_full_name TEXT,underlying_ins_code TEXT,underlying_symbol TEXT,expiry TEXT,strike REAL,
        remaining_days INTEGER,contract_size REAL,last REAL,close REAL,volume REAL,trades REAL,value REAL,
        bid REAL,bid_qty REAL,ask REAL,ask_qty REAL,underlying_last REAL,underlying_close REAL,raw TEXT)""")
        c.execute("""CREATE TABLE IF NOT EXISTS orderbook_snapshots(
        id INTEGER PRIMARY KEY,captured_at TEXT,ins_code TEXT,instrument_label TEXT,instrument_type TEXT,
        status TEXT,levels_count INTEGER,raw TEXT)""")
        c.execute("""CREATE TABLE IF NOT EXISTS run_log(
        id INTEGER PRIMARY KEY,captured_at TEXT,run_type TEXT,status TEXT,contracts INTEGER,
        calls INTEGER,puts INTEGER,underlyings INTEGER,option_books INTEGER,underlying_books INTEGER,
        failures INTEGER,message TEXT)""")
        c.execute("CREATE INDEX IF NOT EXISTS idx_opt_time_code ON option_snapshots(captured_at,option_ins_code)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_book_time_code ON orderbook_snapshots(captured_at,ins_code)")

def save(captured,opts,books,run_type,status,failures):
    calls=sum(x["side"]=="CALL" for x in opts); puts=len(opts)-calls
    u=len({x["underlying_ins_code"] for x in opts if x["underlying_ins_code"]})
    ob=sum(x[3]=="OPTION" for x in books); ub=len(books)-ob
    with sqlite3.connect(DB) as c:
        c.executemany("""INSERT INTO option_snapshots(captured_at,side,option_ins_code,option_symbol,
        option_full_name,underlying_ins_code,underlying_symbol,expiry,strike,remaining_days,contract_size,
        last,close,volume,trades,value,bid,bid_qty,ask,ask_qty,underlying_last,underlying_close,raw)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        [(captured,x["side"],x["option_ins_code"],x["option_symbol"],x["option_full_name"],
          x["underlying_ins_code"],x["underlying_symbol"],x["expiry"],x["strike"],x["remaining_days"],
          x["contract_size"],x["last"],x["close"],x["volume"],x["trades"],x["value"],x["bid"],
          x["bid_qty"],x["ask"],x["ask_qty"],x["underlying_last"],x["underlying_close"],x["raw"]) for x in opts])
        c.executemany("""INSERT INTO orderbook_snapshots(captured_at,ins_code,instrument_label,
        instrument_type,status,levels_count,raw) VALUES(?,?,?,?,?,?,?)""",
        [(captured,b[0],b[1],b[3],b[4],b[5],json.dumps(b[2],ensure_ascii=False)) for b in books])
        params = (
            captured,
            str(run_type),
            str(status),
            int(len(opts)),
            int(calls),
            int(puts),
            int(u),
            int(ob),
            int(ub),
            int(len(failures)),
            str("; ".join(str(x) for x in failures[:15]))
        )

        c.execute(
            """
            INSERT INTO run_log (
                captured_at, run_type, status, contracts, calls, puts,
                underlyings, option_books, underlying_books, failures, message
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            params
        )

def scan(run_type="MANUAL", option_book_limit=30, all_option_books=False):
    captured=datetime.now(TZ).isoformat(timespec="seconds")
    log.info("Fetching complete option market watch...")
    opts=normalize(get_json(OPTION_URL))
    if not opts: raise RuntimeError("No option contracts returned")
    # Every Call and Put row is stored. Do not filter the option chain by volume.
    underlyings={}
    for x in opts:
        if x["underlying_ins_code"]:
            underlyings[x["underlying_ins_code"]]=x["underlying_symbol"] or x["underlying_ins_code"]
    # Underlying books: every unique underlying in the received option chain.
    targets={}
    for code,label in underlyings.items(): targets[code]=(label,"UNDERLYING")
    # Option books: all contracts if explicitly requested, otherwise top active N.
    ranked=sorted(opts,key=lambda x:((x["volume"] or 0),(x["value"] or 0)),reverse=True)
    chosen=opts if all_option_books else ranked[:max(0,option_book_limit)]
    for x in chosen: targets[x["option_ins_code"]]=(x["option_symbol"] or x["option_ins_code"],"OPTION")
    books=[]; failures=[]
    log.info("Full chain: %s contracts; %s unique underlying symbols; requesting %s option books + %s underlying books",
             len(opts),len(underlyings),len(chosen),len(underlyings))
    for i,(code,(label,kind)) in enumerate(targets.items(),1):
        try:
            payload=get_json(BEST_URL.format(code),timeout=25)
            levels=payload.get("bestLimits")
            if not isinstance(levels,list): raise ValueError("bestLimits list missing")
            books.append((code,label,levels,kind,"OK",len(levels)))
        except Exception as e:
            failures.append(f"{code}({label}): {e}")
            books.append((code,label,[] ,kind,"FAILED",0))
        if i%20==0: log.info("Order books attempted: %s/%s",i,len(targets))
        time.sleep(0.08) # be gentle to the public endpoint
    status="OK" if not failures else ("PARTIAL" if books else "FAILED")
    save(captured,opts,books,run_type,status,failures)
    log.info("Saved %s contracts (CALL=%s PUT=%s), %s underlying symbols, %s option books, %s underlying books; failures=%s",
       len(opts),sum(x["side"]=="CALL" for x in opts),sum(x["side"]=="PUT" for x in opts),
       len(underlyings),sum(b[3]=="OPTION" for b in books),sum(b[3]=="UNDERLYING" for b in books),len(failures))
    log.info("Database: %s",DB.resolve())
    if failures: log.warning("First failures: %s", " | ".join(failures[:5]))

def trading_day(d): return d.weekday() in (5,6,0,1,2) # Sat-Wed

def run_scheduler(option_book_limit,all_option_books):
    # fixed slots: every half hour including 12:30 final capture
    slots=[(9,0),(9,30),(10,0),(10,30),(11,0),(11,30),(12,0),(12,30)]
    completed=set()
    health_done=set()
    log.info("Scheduler started: Tehran time, Sat-Wed; full chain every 30 minutes, 09:00-12:30.")
    while True:
        now=datetime.now(TZ); day=now.date()
        if trading_day(day):
            for h,m in slots:
                key=(day.isoformat(),h,m)
                due=now.replace(hour=h,minute=m,second=0,microsecond=0)
                # 4-minute grace window avoids missing a slot due to drift/restart.
                if due<=now<due+timedelta(minutes=4) and key not in completed:
                    completed.add(key)
                    try: scan("SCHEDULED",option_book_limit,all_option_books)
                    except Exception: log.exception("Scheduled scan failed")
                    break
            close=now.replace(hour=12,minute=35,second=0,microsecond=0)
            hk=day.isoformat()
            if close<=now<close+timedelta(minutes=10) and hk not in health_done:
                health_done.add(hk)
                try:
                    payload=get_json(OPTION_URL)
                    rows=payload.get("instrumentOptMarketWatch",[])
                    log.info("Post-close health check OK: API rows=%s",len(rows) if isinstance(rows,list) else "invalid")
                except Exception: log.exception("Post-close health check failed")
        time.sleep(5)

def main():
    p=argparse.ArgumentParser()
    g=p.add_mutually_exclusive_group(required=True)
    g.add_argument("--once",action="store_true")
    g.add_argument("--schedule",action="store_true")
    p.add_argument("--option-book-limit",type=int,default=30,
       help="Number of active option contracts whose order books are fetched (default 30)")
    p.add_argument("--all-option-books",action="store_true",
       help="Fetch order book for every option contract; may cause many requests and take a long time")
    a=p.parse_args(); init_db()
    if a.once: scan("MANUAL",a.option_book_limit,a.all_option_books)
    else: run_scheduler(a.option_book_limit,a.all_option_books)
if __name__=="__main__":
    try: main()
    except KeyboardInterrupt: log.info("Stopped by user.")
    except Exception as e: log.exception("Fatal: %s",e); sys.exit(1)
