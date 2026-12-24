#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
FlySmart｜星宇航空（STARLUX）每日公開票價增量更新腳本
依陳欣（A 組）設計之 SQLite 增量累積架構實作：
- 每日 09:00（台灣時間）由 GitHub Actions 自動執行
- 讀取星宇航空官網 8 大目的地公開頁（僅使用標準庫，免額外安裝套件）
- 同日同主鍵保留最低價，不同日持續新增累積歷史
- 前後執行 PRAGMA integrity_check，若抓取失敗或異常則保留原資料庫不覆蓋
- 自動建立 tpe_export 檢視表並計算：
  提前購票天數、旅遊天數、歷史最低價、歷史平均價、票價折扣率、票價波動率
- 匯出 UTF-8 BOM 格式之 data/FlySmart_TPE.csv 供前端網站即時載入
"""

import csv
import datetime
import json
import math
import re
import shutil
import sqlite3
import statistics
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

TZ_TAIPEI = datetime.timezone(datetime.timedelta(hours=8))

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
DB_PATH = DATA_DIR / "FlySmart.sqlite"
CSV_PATH = DATA_DIR / "FlySmart_TPE.csv"
META_PATH = DATA_DIR / "update_status.json"

DESTINATIONS = [
    {"country": "日本", "city": "東京", "slug": "tokyo", "region": "東北亞", "default_iata": "NRT"},
    {"country": "日本", "city": "大阪", "slug": "osaka", "region": "東北亞", "default_iata": "KIX"},
    {"country": "泰國", "city": "曼谷", "slug": "bangkok", "region": "東南亞", "default_iata": "BKK"},
    {"country": "新加坡", "city": "新加坡", "slug": "singapore", "region": "東南亞", "default_iata": "SIN"},
    {"country": "越南", "city": "峴港", "slug": "da-nang", "region": "東南亞", "default_iata": "DAD"},
    {"country": "馬來西亞", "city": "吉隆坡", "slug": "kuala-lumpur", "region": "東南亞", "default_iata": "KUL"},
    {"country": "美國", "city": "洛杉磯", "slug": "los-angeles", "region": "北美及大洋洲", "default_iata": "LAX"},
    {"country": "菲律賓", "city": "馬尼拉", "slug": "manila", "region": "東南亞", "default_iata": "MNL"},
]

URL_TEMPLATE = "https://www.starlux-airlines.com/flights/zh-tw/flights-from-taipei-to-{slug}"

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS fares (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            observed_date TEXT NOT NULL,
            traveler_search_time TEXT,
            origin_iata TEXT NOT NULL,
            destination_iata TEXT NOT NULL,
            country TEXT NOT NULL,
            city TEXT NOT NULL,
            region TEXT NOT NULL,
            dep_date TEXT NOT NULL,
            ret_date TEXT NOT NULL,
            trip_days INTEGER NOT NULL,
            lead_days INTEGER NOT NULL,
            price_twd INTEGER NOT NULL,
            currency TEXT NOT NULL DEFAULT 'TWD',
            cabin TEXT NOT NULL DEFAULT 'ECONOMY',
            airline TEXT NOT NULL DEFAULT '星宇航空 JX',
            source_url TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE(observed_date, origin_iata, destination_iata, dep_date, ret_date, cabin)
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_fares_route_dep ON fares(destination_iata, dep_date, trip_days)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_fares_obs ON fares(observed_date)"
    )

    # 依陳欣規格建立 tpe_export View（先於 View 提供基礎欄位＋SQLite 歷史彙總，波動率另於匯出層精算）
    conn.execute("DROP VIEW IF EXISTS tpe_export")
    conn.execute(
        """
        CREATE VIEW tpe_export AS
        WITH latest AS (
            SELECT MAX(observed_date) AS max_obs FROM fares
        ),
        hist AS (
            SELECT
                origin_iata,
                destination_iata,
                substr(dep_date, 1, 7) AS dep_ym,
                CASE
                    WHEN trip_days <= 4 THEN '1-4天'
                    WHEN trip_days <= 7 THEN '5-7天'
                    WHEN trip_days <= 12 THEN '8-12天'
                    ELSE '13天+'
                END AS stay_bucket,
                COUNT(*) AS hist_obs_count,
                COUNT(DISTINCT observed_date) AS hist_days_count,
                ROUND(AVG(price_twd), 0) AS hist_avg_price,
                MIN(price_twd) AS hist_min_price,
                MAX(price_twd) AS hist_max_price
            FROM fares
            GROUP BY origin_iata, destination_iata, dep_ym, stay_bucket
        )
        SELECT
            f.observed_date,
            f.traveler_search_time,
            f.origin_iata,
            f.destination_iata,
            f.country,
            f.city,
            f.region,
            f.dep_date,
            f.ret_date,
            f.trip_days,
            f.lead_days,
            f.price_twd,
            f.currency,
            f.cabin,
            f.airline,
            h.hist_obs_count,
            h.hist_days_count,
            CAST(h.hist_avg_price AS INTEGER) AS hist_avg_price,
            h.hist_min_price,
            h.hist_max_price,
            CASE
                WHEN h.hist_avg_price > 0
                THEN ROUND((h.hist_avg_price - f.price_twd) * 100.0 / h.hist_avg_price, 2)
                ELSE 0.0
            END AS discount_rate_pct,
            CASE WHEN f.observed_date = (SELECT max_obs FROM latest) THEN 1 ELSE 0 END AS is_latest_snapshot,
            f.source_url
        FROM fares f
        JOIN hist h
          ON h.origin_iata = f.origin_iata
         AND h.destination_iata = f.destination_iata
         AND h.dep_ym = substr(f.dep_date, 1, 7)
         AND h.stay_bucket = CASE
                WHEN f.trip_days <= 4 THEN '1-4天'
                WHEN f.trip_days <= 7 THEN '5-7天'
                WHEN f.trip_days <= 12 THEN '8-12天'
                ELSE '13天+'
             END
        ORDER BY f.observed_date DESC, f.country, f.city, f.dep_date, f.price_twd ASC
        """
    )
    conn.commit()


def check_integrity(conn: sqlite3.Connection) -> bool:
    row = conn.execute("PRAGMA integrity_check;").fetchone()
    return bool(row and str(row[0]).lower() == "ok")


def fetch_html(url: str, timeout: int = 25) -> str:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status}")
        return resp.read().decode("utf-8", errors="replace")


def walk_json_fares(node, out: list) -> None:
    if isinstance(node, dict):
        # 結構 A：標準 Fare 物件（如 DPA headline / fare module）
        if (
            "originAirportCode" in node
            and "destinationAirportCode" in node
            and "departureDate" in node
            and "returnDate" in node
            and "totalPrice" in node
        ):
            out.append(
                {
                    "origin": node.get("originAirportCode"),
                    "dest": node.get("destinationAirportCode"),
                    "dep_date": node.get("departureDate"),
                    "ret_date": node.get("returnDate"),
                    "price": node.get("totalPrice"),
                    "currency": node.get("currencyCode") or "TWD",
                    "flight_type": node.get("flightType") or "ROUND_TRIP",
                    "cabin": node.get("travelClass") or "ECONOMY",
                    "search_time": None,
                }
            )

        # 結構 B：Histogram / Calendar 物件（帶 priceSpecification + outboundFlight + searchDate）
        if (
            "priceSpecification" in node
            and isinstance(node.get("priceSpecification"), dict)
            and "outboundFlight" in node
            and isinstance(node.get("outboundFlight"), dict)
            and "departureDate" in node
            and "returnDate" in node
        ):
            ps = node["priceSpecification"]
            ob = node["outboundFlight"]
            out.append(
                {
                    "origin": ob.get("departureAirportIataCode"),
                    "dest": ob.get("arrivalAirportIataCode"),
                    "dep_date": node.get("departureDate"),
                    "ret_date": node.get("returnDate"),
                    "price": ps.get("totalPrice"),
                    "currency": ps.get("currencyCode") or "TWD",
                    "flight_type": node.get("journeyType") or "ROUND_TRIP",
                    "cabin": ob.get("fareClass") or "ECONOMY",
                    "search_time": node.get("searchDate"),
                }
            )

        for v in node.values():
            walk_json_fares(v, out)
    elif isinstance(node, list):
        for item in node:
            walk_json_fares(item, out)


def parse_valid_fares(html: str, dest_meta: dict, observed_date: datetime.date, url: str) -> list:
    m = re.search(r'<script[^>]*id="__NEXT_DATA__"[^>]*>(.*?)</script>', html, re.S)
    if not m:
        return []
    try:
        data = json.loads(m.group(1))
    except json.JSONDecodeError:
        return []

    raw = []
    walk_json_fares(data, raw)

    # 依陳欣篩選規則過濾＋同日同主鍵保留最低價
    best = {}
    for item in raw:
        origin = str(item.get("origin") or "").strip().upper()
        dest = str(item.get("dest") or "").strip().upper()
        currency = str(item.get("currency") or "").strip().upper()
        flight_type = str(item.get("flight_type") or "").strip().upper()
        cabin = str(item.get("cabin") or "ECONOMY").strip().upper()

        # 只收 TPE 出發、有明確目的地、經濟艙、來回、新台幣
        if origin != "TPE" or not dest or len(dest) != 3:
            continue
        if currency != "TWD":
            continue
        if flight_type != "ROUND_TRIP":
            continue
        if cabin != "ECONOMY":
            continue

        dep_str = str(item.get("dep_date") or "").strip()[:10]
        ret_str = str(item.get("ret_date") or "").strip()[:10]
        try:
            dep_d = datetime.date.fromisoformat(dep_str)
            ret_d = datetime.date.fromisoformat(ret_str)
        except ValueError:
            continue

        # 去回程日期尚未過期，且回程 >= 去程
        if dep_d < observed_date or ret_d < dep_d:
            continue

        try:
            price = int(round(float(item.get("price"))))
        except (TypeError, ValueError):
            continue
        if price <= 0 or price > 500000:
            continue

        trip_days = (ret_d - dep_d).days + 1
        lead_days = (dep_d - observed_date).days
        search_time = item.get("search_time")
        if search_time is not None:
            search_time = str(search_time).strip() or None

        key = (observed_date.isoformat(), origin, dest, dep_str, ret_str, cabin)
        rec = {
            "observed_date": observed_date.isoformat(),
            "traveler_search_time": search_time,
            "origin_iata": origin,
            "destination_iata": dest,
            "country": dest_meta["country"],
            "city": dest_meta["city"],
            "region": dest_meta["region"],
            "dep_date": dep_str,
            "ret_date": ret_str,
            "trip_days": trip_days,
            "lead_days": lead_days,
            "price_twd": price,
            "currency": "TWD",
            "cabin": cabin,
            "airline": "星宇航空 JX",
            "source_url": url,
        }
        if key not in best or price < best[key]["price_twd"]:
            best[key] = rec
        elif price == best[key]["price_twd"] and not best[key]["traveler_search_time"] and search_time:
            best[key]["traveler_search_time"] = search_time

    return list(best.values())


def stay_bucket(trip_days: int) -> str:
    if trip_days <= 4:
        return "1-4天"
    if trip_days <= 7:
        return "5-7天"
    if trip_days <= 12:
        return "8-12天"
    return "13天+"


def export_csv(conn: sqlite3.Connection) -> int:
    # 依陳欣規格使用 SELECT * FROM tpe_export; 並補充票價波動率（CV%）
    cur = conn.execute("SELECT * FROM tpe_export;")
    cols = [d[0] for d in cur.description]
    rows = [dict(zip(cols, r)) for r in cur.fetchall()]

    # 計算每個 (origin, dest, dep_ym, stay_bucket) 的標準差與波動率（CV% = std / mean * 100）
    groups = {}
    for r in rows:
        gk = (r["origin_iata"], r["destination_iata"], r["dep_date"][:7], stay_bucket(int(r["trip_days"])))
        groups.setdefault(gk, []).append(float(r["price_twd"]))

    vol_map = {}
    for gk, vals in groups.items():
        if len(vals) >= 2:
            mean_v = statistics.mean(vals)
            std_v = statistics.stdev(vals)
            vol_map[gk] = round(std_v * 100.0 / mean_v, 2) if mean_v > 0 else 0.0
        else:
            vol_map[gk] = 0.0

    out_cols = cols + ["volatility_cv_pct"]
    tmp_csv = CSV_PATH.with_suffix(".csv.tmp")
    with tmp_csv.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=out_cols)
        writer.writeheader()
        for r in rows:
            gk = (r["origin_iata"], r["destination_iata"], r["dep_date"][:7], stay_bucket(int(r["trip_days"])))
            r["volatility_cv_pct"] = vol_map.get(gk, 0.0)
            writer.writerow(r)
    tmp_csv.replace(CSV_PATH)
    return len(rows)


def main() -> int:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    now_tpe = datetime.datetime.now(TZ_TAIPEI)
    today_tpe = now_tpe.date()
    now_iso = now_tpe.isoformat(timespec="seconds")

    # 若原資料庫存在，先備份並檢查完整性
    backup_path = DATA_DIR / "FlySmart.sqlite.bak"
    if DB_PATH.exists():
        shutil.copy2(DB_PATH, backup_path)
        conn_chk = sqlite3.connect(DB_PATH)
        ok_before = check_integrity(conn_chk)
        conn_chk.close()
        if not ok_before:
            print("[ERROR] 既有資料庫 integrity_check 未通過，中止更新以保留原始檔案。", file=sys.stderr)
            return 1

    # 逐一讀取八個星宇官網目的地
    collected = []
    dest_report = []
    for dest in DESTINATIONS:
        url = URL_TEMPLATE.format(slug=dest["slug"])
        try:
            html = fetch_html(url)
            fares = parse_valid_fares(html, dest, today_tpe, url)
            collected.extend(fares)
            dest_report.append({"city": dest["city"], "slug": dest["slug"], "status": "ok", "count": len(fares)})
            print(f"[OK] {dest['country']}・{dest['city']} ({dest['slug']}): 擷取 {len(fares)} 筆有效來回經濟艙票價")
        except Exception as exc:
            dest_report.append({"city": dest["city"], "slug": dest["slug"], "status": f"error: {exc}", "count": 0})
            print(f"[WARN] {dest['country']}・{dest['city']} ({dest['slug']}) 讀取失敗：{exc}", file=sys.stderr)
        time.sleep(0.8)

    # 防呆：若今日沒有任何有效新資料，保留既有資料庫不覆蓋
    if not collected:
        print("[WARN] 今日未擷取到任何有效新票價，保留既有資料庫不覆蓋。")
        if backup_path.exists():
            backup_path.unlink(missing_ok=True)
        return 0

    conn = sqlite3.connect(DB_PATH)
    try:
        init_db(conn)
        inserted = 0
        updated_lower = 0
        ignored = 0

        for rec in collected:
            existing = conn.execute(
                """
                SELECT id, price_twd, traveler_search_time FROM fares
                WHERE observed_date=? AND origin_iata=? AND destination_iata=?
                  AND dep_date=? AND ret_date=? AND cabin=?
                """,
                (
                    rec["observed_date"],
                    rec["origin_iata"],
                    rec["destination_iata"],
                    rec["dep_date"],
                    rec["ret_date"],
                    rec["cabin"],
                ),
            ).fetchone()

            if existing is None:
                conn.execute(
                    """
                    INSERT INTO fares (
                        observed_date, traveler_search_time, origin_iata, destination_iata,
                        country, city, region, dep_date, ret_date, trip_days, lead_days,
                        price_twd, currency, cabin, airline, source_url, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        rec["observed_date"],
                        rec["traveler_search_time"],
                        rec["origin_iata"],
                        rec["destination_iata"],
                        rec["country"],
                        rec["city"],
                        rec["region"],
                        rec["dep_date"],
                        rec["ret_date"],
                        rec["trip_days"],
                        rec["lead_days"],
                        rec["price_twd"],
                        rec["currency"],
                        rec["cabin"],
                        rec["airline"],
                        rec["source_url"],
                        now_iso,
                    ),
                )
                inserted += 1
            else:
                old_id, old_price, old_search = existing
                if rec["price_twd"] < old_price:
                    conn.execute(
                        """
                        UPDATE fares
                        SET price_twd=?, traveler_search_time=COALESCE(?, traveler_search_time), updated_at=?
                        WHERE id=?
                        """,
                        (rec["price_twd"], rec["traveler_search_time"], now_iso, old_id),
                    )
                    updated_lower += 1
                else:
                    ignored += 1

        conn.commit()

        # 更新後檢查資料庫完整性
        if not check_integrity(conn):
            conn.close()
            if backup_path.exists():
                shutil.copy2(backup_path, DB_PATH)
            print("[ERROR] 更新後 integrity_check 失敗，已自動還原備份資料庫！", file=sys.stderr)
            return 1

        total_rows = export_csv(conn)
        obs_days = conn.execute("SELECT COUNT(DISTINCT observed_date) FROM fares;").fetchone()[0]
        conn.close()

        META_PATH.write_text(
            json.dumps(
                {
                    "last_updated_taipei": now_iso,
                    "observed_date": today_tpe.isoformat(),
                    "today_collected": len(collected),
                    "inserted": inserted,
                    "updated_lower": updated_lower,
                    "ignored": ignored,
                    "total_history_rows": total_rows,
                    "total_observed_days": obs_days,
                    "destinations": dest_report,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )

        if backup_path.exists():
            backup_path.unlink(missing_ok=True)

        print(
            f"[DONE] {today_tpe.isoformat()} 完成｜新增 {inserted}、降價更新 {updated_lower}、略過 {ignored}｜"
            f"累積歷史 {total_rows} 筆（{obs_days} 天）→ 已匯出 {CSV_PATH.name}"
        )
        return 0
    except Exception as exc:
        conn.close()
        if backup_path.exists():
            shutil.copy2(backup_path, DB_PATH)
            backup_path.unlink(missing_ok=True)
        print(f"[ERROR] 寫入失敗已還原備份：{exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
