#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
check_simulated.py —— 拉平台全部达标的 simulated 因子 → 本地算可过性 → 命令行选号提交

与 submit_daily.py 的区别:候选不读本地 pool.jsonl,而是每次运行都从平台重新分页拉取
全部 UNSUBMITTED 且 Sharpe≥1.25 / Fitness≥1 / 未隐藏 的 simulated alpha。因为每提交
一个因子,平台的自相关基准(ACTIVE 集合)就会变化,所以每次运行都必须:
重新拉取 → 落盘 → 重算相关性,绝不复用上次的候选快照。

流程:
1. 按自然月分窗拉取达标 simulated 因子(UNSUBMITTED/Sharpe≥1.25/Fitness≥1/未隐藏):
   GET /users/self/alphas?limit=100&offset={i}&status=UNSUBMITTED
   &dateCreated>=窗口起点&dateCreated<窗口终点&is.sharpe>=1.25&is.fitness>=1
   &order=-dateCreated&hidden=false('>' '<' 需编码为 %3E/%3C,时区 -05:00)
   ——平台对 offset 有上限(实测 >1000 会失败),所以按月切窗(左闭右开,不重不漏),
   单月仍超 1000 条时对半细分窗口;先探全时间段总数,逐月回溯收满即停,
   --months N 可限定只拉最近 N 个自然月;--startdate/--enddate 可指定精确时间窗
   (enddate 当天包含,超限同样自动细分),日志会显示当前时间段还剩多少个因子可供提交
2. checks 复验:alpha 的 checks 里任一项 result=FAIL 即淘汰,只保留每一项都是
   PASS/PENDING 的(被剔除的仍登记进快照并标注原因,便于追溯)
3. 拉 ACTIVE 基准的日收益(PnL 本地缓存),逐个候选拉日收益(缓存)并算
   corr = max_abs_corr(rets, basis) —— SKILL.md §4.2 的可过性预测器;
   只对同 region 的基准算(跨市场日收益对齐没有意义)
4. 按 pool 同款格式整文件覆盖写 wq_workspace/simulated_pool.jsonl:
   {"alpha_id","expression","sharpe","fitness","turnover","universe","region",
    "neutralization","max_corr_in_pool","created_at","date_created"}
   注:这里的 max_corr_in_pool 存的是对 ACTIVE 基准的最大 |Pearson 相关|
   (提交可过性),与 mine.py 里"池内相关"的含义不同;date_created 是平台
   的创建时间,created_at 是本地落盘时间
5. 打印推荐表格(universe 小者优先 → Fitness 降序,★标建议项),命令行输入
   编号选择要提交的因子(回车 = ★推荐前 2 个);提交前先调平台预检
   GET /alphas/{id}/check(不真正提交):is.checks 里任一项 result=FAIL
   (如 SELF_CORRELATION 0.9077 > 0.7)就跳过并记入 submit_log.jsonl ——
   平台与本地自相关校验规则有出入,以平台预检为准;全部 PASS 才人工确认
   y/N 后提交,轮询到 ACTIVE 或失败(打印 checks 失败项),追加
   submit_log.jsonl;每提交成功一个,立即把其日收益并入基准、重算剩余候选
   相关性并刷新快照,后续候选按最新基准复检后才继续提交

已提交过(含失败)的 alpha 不再推荐——同一个 alpha 再提大概率挂在同一个 check;
确要重试,请手动编辑 wq_workspace/submit_log.jsonl 删掉对应行。

用法:
    python scripts/check_simulated.py            # 自动按月回溯,收齐全部达标因子
    python scripts/check_simulated.py --months 3 # 只拉最近 3 个自然月
    python scripts/check_simulated.py --startdate 2026-11-01 --enddate 2026-11-30
    python check_simulated.py --startdate 2026-11-01 --enddate 2026-11-30
                                                 # 只拉指定时间段(enddate 当天包含),
                                                 # 日志显示该时间段还剩多少个因子可提交
"""

import argparse
import json
import sys
import time
from datetime import datetime, timedelta, timezone

from wq_common import (
    BASE,
    CORR_SUBMIT_MAX,
    FITNESS_MIN,
    POLL_INTERVAL,
    SHARPE_MIN,
    SIMULATED_POOL_PATH,
    SUBMIT_LOG_PATH,
    BrainSession,
    _retry_after_seconds,
    alpha_failed_checks,
    append_jsonl,
    ensure_workspace,
    get_alpha,
    get_daily_returns,
    load_jsonl,
    max_abs_corr,
    paginate,
    universe_size,
)

PAGE_SIZE = 100        # 平台单页条数(与 GET /users/self/alphas 的 limit=100 一致)
OFFSET_LIMIT = 1000    # 平台 offset 上限:实测 >1000 会失败(按月切窗,超限再细分)
MAX_SPLIT_DEPTH = 8    # 窗口对半细分最大递归深度(月→半月→…,8 层已到小时级)
SCAN_FLOOR = datetime(2020, 1, 1)   # 自动回溯兜底下限,防 API 异常导致无限回溯
TZ_EST = timezone(timedelta(hours=-5))   # 与平台 dateCreated 一致的 EST(-05:00)
DAILY_PICK = 2         # 每天只提最优 1-2 个(SKILL.md §4.3 红线,与 submit_daily 一致)
TABLE_SHOW = 20        # 表格最多显示多少条(完整清单看 simulated_pool.jsonl)
SUBMIT_TIMEOUT = 900   # 单次提交校验最长等待(秒)
PREFLIGHT_ROUNDS = 20  # 平台预检(/alphas/{id}/check)最多等待轮数(校验生成中会先返回空体)


# ---------------------------------------------------------------------------
# [1] 拉取:平台 simulated 因子(按月分窗,每次运行全新拉取)与 ACTIVE 基准
# ---------------------------------------------------------------------------

def sim_list_url(start_iso, end_iso, offset):
    """达标 simulated alpha 列表的单页 URL。

    start_iso/end_iso 非空时附加 dateCreated 左闭右开时间窗(仿网页端请求:
    dateCreated>=窗口起点 & dateCreated<窗口终点);'>' '<' 编码为 %3E/%3C。
    """
    url = (f"{BASE}/users/self/alphas?limit={PAGE_SIZE}&offset={offset}"
           f"&status=UNSUBMITTED&is.sharpe%3E={SHARPE_MIN:g}&is.fitness%3E={FITNESS_MIN:g}"
           f"&order=-dateCreated&hidden=false")
    if start_iso:
        url += f"&dateCreated%3E={start_iso}"
    if end_iso:
        url += f"&dateCreated%3C{end_iso}"
    return url


def est_iso(dt):
    """EST(-05:00)时间戳字符串,与平台 dateCreated 的时区偏移保持一致。"""
    return dt.strftime("%Y-%m-%dT%H:%M:%S") + "-05:00"


DATE_FORMATS = ("%Y-%m-%d", "%Y/%m/%d", "%Y%m%d")


def parse_date(s):
    """命令行日期参数解析:支持 YYYY-MM-DD / YYYY/MM/DD / YYYYMMDD。

    返回当天 00:00 的 naive datetime(EST 墙上时间,与月窗口的口径一致)。
    """
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(s.strip(), fmt)
        except ValueError:
            continue
    raise argparse.ArgumentTypeError(
        f"无法识别的日期 {s!r}(支持 YYYY-MM-DD / YYYY/MM/DD / YYYYMMDD)")


def month_windows_iter(months=None, today=None):
    """从当前自然月往前产出 (start, end) 月窗口(EST 墙上时间,左闭右开,从新到旧)。

    months=None:一直回溯,由调用方在收齐总数/兜底下限处停止;
    months=N:最多回溯 N 个自然月(即使当月为空也照常回溯)。
    """
    today = today or datetime.now(TZ_EST).replace(tzinfo=None)
    y, m, emitted = today.year, today.month, 0
    while ((months is None or emitted < max(1, months))
           and datetime(y, m, 1) >= SCAN_FLOOR):
        start = datetime(y, m, 1)
        ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
        yield start, datetime(ny, nm, 1)
        emitted += 1
        y, m = (y - 1, 12) if m == 1 else (y, m - 1)


def fetch_window(bs, start, end, depth=0):
    """拉取 [start, end) 时间窗内全部达标 alpha;窗口总量超 offset 上限时对半细分。

    平台对 /users/self/alphas 的 offset 有上限(实测 >1000 会失败),因此:
    - 先探该窗口的 count;count > OFFSET_LIMIT 且还能细分 → 对半成两个子窗递归
    - 达到 MAX_SPLIT_DEPTH 仍超限 → 按能拉的最大量拉取并警告可能截断
    """
    r = bs.get(sim_list_url(est_iso(start), est_iso(end), 0))
    r.raise_for_status()
    data = r.json()
    total = data.get("count", 0)
    if total > OFFSET_LIMIT:
        if depth >= MAX_SPLIT_DEPTH:
            print(f"      [警告] {start:%Y-%m-%d} ~ {end:%Y-%m-%d} 共 {total} 条,"
                  f"已达最大细分深度仍超 {OFFSET_LIMIT},可能有截断")
            total = OFFSET_LIMIT   # 尽最大可能拉取:offset 最多到 900,绝不打 >1000 的请求
        else:
            mid = start + (end - start) / 2
            print(f"      [窗口过大] {start:%Y-%m-%d} ~ {end:%Y-%m-%d} 共 {total} 条"
                  f" > {OFFSET_LIMIT},对半细分 …")
            return (fetch_window(bs, start, mid, depth + 1)
                    + fetch_window(bs, mid, end, depth + 1))
    out = data.get("results", [])
    offset = PAGE_SIZE
    while offset < total:   # count ≤ 1000 时 offset 最大只到 900,不会触发平台上限
        r = bs.get(sim_list_url(est_iso(start), est_iso(end), offset))
        r.raise_for_status()
        batch = r.json().get("results", [])
        if not batch:
            break
        out.extend(batch)
        offset += PAGE_SIZE
    return out


def probe_total(bs):
    """不带时间窗探一次全时间段达标因子总数(offset=0 单次请求,不会触发上限)。"""
    r = bs.get(sim_list_url(None, None, 0))
    r.raise_for_status()
    return r.json().get("count", 0)


def fetch_simulated(bs, months=None):
    """按月分窗拉取全部达标 simulated alpha(UNSUBMITTED/Sharpe≥1.25/Fitness≥1/未隐藏)。

    - 先探全时间段总数 total,再从当前月往前逐月拉取、按 id 去重,
      收满 total 即停(months=None 时);当前月偏少/个别月为空也不会提前漏拉
    - --months N 则固定回溯 N 个自然月(可能只收到部分)
    - 返回按 dateCreated 新→旧排序的 alpha 列表
    """
    total = probe_total(bs)
    if not total:
        return []
    scope = "全时间段" if months is None else f"最近 {months} 个自然月"
    print(f"      达标因子共 {total} 个,按月分窗拉取(范围:{scope};"
          f"offset 上限 {OFFSET_LIMIT},超限自动细分)")

    collected = {}
    for start, end in month_windows_iter(months):
        got = fetch_window(bs, start, end)
        for a in got:
            aid = a.get("id")
            if aid:
                collected[aid] = a   # 左闭右开理论上不重,按 id 去重做保险
        print(f"      {start:%Y-%m}:{len(got)} 个,累计 {len(collected)}/{total}")
        if len(collected) >= total:
            break
    else:
        if months is None and len(collected) < total:
            print(f"      [提示] 已回溯到 {SCAN_FLOOR:%Y-%m} 仍差 {total - len(collected)} 个"
                  f"(平台计数与分页可能略有出入;如需继续请调大 --months)")

    out = list(collected.values())
    out.sort(key=lambda a: a.get("dateCreated") or "", reverse=True)
    return out


def fetch_active_basis(bs):
    """拉全部 status=ACTIVE 的 alpha 及其日收益(自相关基准;PnL 有本地缓存)。

    返回 [{"region": .., "rets": [日收益..]}, …];算相关时只取同 region 的子集。
    """
    actives = paginate(bs, f"{BASE}/users/self/alphas", params={"status": "ACTIVE"})
    print(f"      当前 ACTIVE alpha:{len(actives)} 个(自相关基准)")
    basis = []
    for a in actives:
        aid = a.get("id")
        if not aid:
            continue
        rets = get_daily_returns(bs, aid)   # 缓存在 wq_workspace/pnl_cache/
        if rets:
            basis.append({"region": (a.get("settings") or {}).get("region", "USA"),
                          "rets": rets})
    if actives and len(basis) < len(actives):
        print(f"      [提示] 其中 {len(actives) - len(basis)} 个拉不到 PnL,基准不含它们")
    return basis


def basis_for(basis, region):
    """取与候选同 region 的基准日收益子集。"""
    return [b["rets"] for b in basis if b.get("region") == region]


# ---------------------------------------------------------------------------
# [1.5] checks 复验:任一项 FAIL 即淘汰
# ---------------------------------------------------------------------------

def filter_failed_checks(alphas):
    """checks 复验:只保留 checks 里每一项 result 都是 PASS/PENDING 的 alpha。

    兼容 is.checks 与顶层 checks 两种结构(复用 wq_common.alpha_failed_checks)。
    返回 (合格 alpha 列表, {alpha_id: [FAIL 项名…]});被剔除的不参与后续算相关,
    但仍会登记进快照(见 build_records),便于追溯为什么没被推荐。
    """
    ok, fails_map = [], {}
    for a in alphas:
        fails = alpha_failed_checks(a)
        if fails:
            fails_map[a.get("id")] = fails
        else:
            ok.append(a)
    return ok, fails_map


# ---------------------------------------------------------------------------
# [2] 建记录 + 算相关 + 落盘
# ---------------------------------------------------------------------------

def already_submitted_ids():
    """从 submit_log.jsonl 读已提交(含提交失败)的 alpha id 集合。"""
    return {e.get("alpha_id") for e in load_jsonl(SUBMIT_LOG_PATH) if e.get("alpha_id")}


def stub_record(a, why):
    """只登记不评分的记录(未通过 checks 复验 / 已提交过 / 拉不到 PnL):不拉 PnL,标注排除原因。"""
    is_ = a.get("is") or {}
    settings = a.get("settings") or {}
    return {
        "alpha_id": a.get("id"),
        "expression": (a.get("regular") or {}).get("code"),
        "sharpe": is_.get("sharpe"),
        "fitness": is_.get("fitness"),
        "turnover": is_.get("turnover"),
        "universe": settings.get("universe", "TOP3000"),
        "region": settings.get("region", "USA"),
        "neutralization": settings.get("neutralization", "INDUSTRY"),
        "max_corr_in_pool": None,
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "date_created": a.get("dateCreated"),
        "_why": why,
    }


def build_records(bs, alphas, basis, done, check_fails=None):
    """把平台 alpha 转成 pool 同款记录,逐个拉日收益并算 corr。

    - checks 含 FAIL 的(check_fails)与已提交过的(done):不拉 PnL、不算相关,
      只以 stub 记录登记进快照并标注排除原因
    - 日收益挂在内部字段 _rets 里,供提交成功后并入基准复算(不落盘)
    """
    check_fails = check_fails or {}
    records, seen, n = [], set(), 0
    for a in alphas:
        aid = a.get("id")
        if not aid or aid in seen:
            continue
        seen.add(aid)
        n += 1
        if aid in check_fails:
            records.append(stub_record(a, "checks FAIL:" + "/".join(check_fails[aid])))
            continue
        if aid in done:
            records.append(stub_record(a, "已在提交记录中(曾提交成功/失败),不再推荐"))
            continue
        rets = get_daily_returns(bs, aid)
        if not rets:
            records.append(stub_record(a, "拉不到 PnL,无法算相关"))
            continue
        is_ = a.get("is") or {}
        settings = a.get("settings") or {}
        rec = {
            "alpha_id": aid,
            "expression": (a.get("regular") or {}).get("code"),
            "sharpe": is_.get("sharpe"),
            "fitness": is_.get("fitness"),
            "turnover": is_.get("turnover"),
            "universe": settings.get("universe", "TOP3000"),
            "region": settings.get("region", "USA"),
            "neutralization": settings.get("neutralization", "INDUSTRY"),
            "max_corr_in_pool": None,
            "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "date_created": a.get("dateCreated"),
            "_rets": rets,
        }
        corr = max_abs_corr(rets, basis_for(basis, rec["region"]))
        rec["max_corr_in_pool"] = round(corr, 4)
        records.append(rec)
        if n % 20 == 0:
            print(f"      已算 {n}/{len(alphas)} …")
    return records


def recompute_records(records, basis):
    """提交成功后用最新基准重算各记录相关性(日收益在内存/缓存里,不打新 API)。"""
    for rec in records:
        rets = rec.get("_rets")
        if not rets:
            continue
        corr = max_abs_corr(rets, basis_for(basis, rec["region"]))
        rec["max_corr_in_pool"] = round(corr, 4)
        if corr >= CORR_SUBMIT_MAX:
            rec["_why"] = f"对 ACTIVE 集合相关 {corr:.2f} ≥ {CORR_SUBMIT_MAX}(会被自相关门槛挡)"
        else:
            rec.pop("_why", None)


def classify(records):
    """按 corr<0.70 分成(推荐, 排除);排序:universe 小者优先 → Fitness 降序。"""
    eligible, excluded = [], []
    for rec in records:
        corr = rec.get("max_corr_in_pool")
        if rec.get("_why"):
            excluded.append(rec)
        elif corr is None:
            rec["_why"] = "未知原因:没有相关性数值"
            excluded.append(rec)
        elif corr >= CORR_SUBMIT_MAX:
            rec["_why"] = f"对 ACTIVE 集合相关 {corr:.2f} ≥ {CORR_SUBMIT_MAX}(会被自相关门槛挡)"
            excluded.append(rec)
        else:
            eligible.append(rec)
    eligible.sort(key=lambda c: (universe_size(c.get("universe")),
                                 -(c.get("fitness") or 0.0)))
    return eligible, excluded


def save_snapshot(records):
    """整文件覆盖写 simulated_pool.jsonl(每次运行重新拉取重算,不追加旧数据)。"""
    lines = [json.dumps({k: v for k, v in rec.items() if not str(k).startswith("_")},
                        ensure_ascii=False)
             for rec in records]
    SIMULATED_POOL_PATH.parent.mkdir(parents=True, exist_ok=True)
    SIMULATED_POOL_PATH.write_text("\n".join(lines) + ("\n" if lines else ""),
                                   encoding="utf-8")


# ---------------------------------------------------------------------------
# [3] 展示与命令行选号
# ---------------------------------------------------------------------------

def print_table(eligible, excluded):
    """打印推荐表格与排除原因分布(只显示前 TABLE_SHOW 条,完整清单看快照文件)。"""
    print(f"\n[4/4] 推荐(corr<{CORR_SUBMIT_MAX};universe 小者优先 → Fitness 降序,"
          f"仅显示前 {TABLE_SHOW} 条,完整清单见 {SIMULATED_POOL_PATH.name})")
    if not eligible:
        print("  没有可提交的候选。回去挖矿(mine.py)或做正交(换数据角色/分母,§3.4)。")
    else:
        hdr = (f"  {'#':<3}{'alpha_id':<12}{'universe':<10}{'Sharpe':>7}{'Fitness':>8}"
               f"{'Turnover':>9}{'corr':>6}  表达式")
        print(hdr)
        print("  " + "-" * (len(hdr) + 20))
        show = eligible[:TABLE_SHOW]
        for i, c in enumerate(show):
            star = "★" if i < DAILY_PICK else " "
            expr = c.get("expression") or ""
            if len(expr) > 52:
                expr = expr[:49] + "…"
            print(f"  {star}{i + 1:<2}{str(c.get('alpha_id')):<12}"
                  f"{str(c.get('universe')):<10}"
                  f"{_fmt(c.get('sharpe')):>7}{_fmt(c.get('fitness')):>8}"
                  f"{_fmt(c.get('turnover')):>9}"
                  f"{c.get('max_corr_in_pool', 0):>6.2f}  {expr}")
        if len(eligible) > len(show):
            print(f"  … 另有 {len(eligible) - len(show)} 条未显示")
        print(f"  (★ = 建议提交,回车即选前 {DAILY_PICK} 个;当天分是平均值,绝不掺弱)")

    if excluded:
        print(f"\n  被排除 {len(excluded)} 条,原因分布:")
        reasons = {}
        for c in excluded:
            why = c.get("_why", "未知原因")
            reasons[why] = reasons.get(why, 0) + 1
        for why, n in sorted(reasons.items(), key=lambda kv: -kv[1]):
            print(f"    - {n:>4} 条:{why}")


def choose_picks(eligible):
    """命令行输入编号选择要提交的因子;回车 = ★推荐前 DAILY_PICK 个;q = 不提交。"""
    show = eligible[:TABLE_SHOW]
    if not show:
        return []
    try:
        raw = input(f"\n  输入要提交的编号(如 1 或 1,2;回车 = ★推荐前 {DAILY_PICK} 个;"
                    f"q = 退出): ").strip().lower()
    except EOFError:
        return []
    if raw == "q" or not raw:
        return show[:DAILY_PICK] if not raw else []

    picked = []
    for tok in raw.replace(",", " ").replace("、", " ").split():
        if not tok.isdigit():
            print(f"    [跳过] 无法识别的编号:{tok}")
            continue
        i = int(tok)
        if not 1 <= i <= len(show):
            print(f"    [跳过] 编号超出范围 1-{len(show)}:{i}")
            continue
        if i - 1 not in picked:
            picked.append(i - 1)
    if len(picked) > DAILY_PICK:
        print(f"    [提醒] 每天只提最优 {DAILY_PICK} 个(当天分是平均值),只取前 {DAILY_PICK} 个。")
        picked = picked[:DAILY_PICK]
    return [show[i] for i in picked]


# ---------------------------------------------------------------------------
# [4] 提交(人在环:平台预检 → 人工确认 → 提交轮询)
# ---------------------------------------------------------------------------

def preflight_check(bs, alpha_id):
    """提交前平台预检:GET /alphas/{id}/check(不真正提交),以平台校验为准。

    平台与本地自相关校验规则有出入,本地 corr<0.70 只是预测,这里让平台把
    is.checks 正式跑一遍:任一项 result=FAIL(如 SELF_CORRELATION)即视为
    不能提交。校验在后台生成时接口会先返回空体/PENDING,按 Retry-After 礼貌等待。

    返回 (checks, fails):
    - checks 非空 = 校验已完成;fails = 其中 result=FAIL 的项(需全部通过才提交)
    - checks 为 None = 预检本身失败/超时(接口异常、等不出结果)
    """
    for _ in range(PREFLIGHT_ROUNDS):
        r = bs.get(f"{BASE}/alphas/{alpha_id}/check")
        if r.status_code != 200:
            print(f"      [预检] HTTP {r.status_code}:{r.text[:120]}")
            return None, None
        if not r.text.strip():
            time.sleep(_retry_after_seconds(r, default=float(POLL_INTERVAL)))
            continue
        data = r.json()
        checks = ((data.get("is") or {}).get("checks") or []) + (data.get("checks") or [])
        if not checks or any(c.get("result") == "PENDING" for c in checks):
            time.sleep(_retry_after_seconds(r, default=float(POLL_INTERVAL)))
            continue
        return checks, [c for c in checks if c.get("result") == "FAIL"]
    return None, None


def _fmt_check(c):
    """单条 check 的紧凑展示:名字(值/限值):结果,如 SELF_CORRELATION(0.9077/0.7):FAIL。"""
    name, res = c.get("name", "?"), c.get("result", "?")
    val, lim = c.get("value"), c.get("limit")
    if val is not None and lim is not None:
        return f"{name}({val}/{lim}):{res}"
    if val is not None:
        return f"{name}({val}):{res}"
    return f"{name}:{res}"


def submit_one(bs, cand, timeout=None):
    """POST /alphas/{id}/submit,轮询到 ACTIVE 或失败;返回 (result, fails)。

    timeout:单次提交校验最长等待(秒);None = 用模块默认 SUBMIT_TIMEOUT
    (auto_submit.py 会传自己的 --timeout,等太久就记 TIMEOUT 返回,由调用方决定续跑)。
    """
    aid = cand["alpha_id"]
    timeout = SUBMIT_TIMEOUT if timeout is None else timeout
    r = bs.post(f"{BASE}/alphas/{aid}/submit")
    if r.status_code not in (200, 201):
        print(f"    [提交被拒] HTTP {r.status_code}:{r.text[:200]}")
        return "POST_REJECTED", [f"HTTP {r.status_code}"]

    print(f"    已发起提交,轮询平台校验(每 {POLL_INTERVAL}s)…")
    started = time.time()
    while True:
        time.sleep(POLL_INTERVAL)
        alpha = get_alpha(bs, aid)
        status = alpha.get("status", "")
        fails = alpha_failed_checks(alpha)
        if status == "ACTIVE":
            print("    ✅ ACTIVE —— 通过全部校验,已进账!")
            return "ACTIVE", []
        if status in ("FAILED", "REJECTED") or (status == "UNSUBMITTED" and fails):
            print(f"    ❌ 被挡(status={status}),失败项:{fails or ['未知']}")
            if "SELF_CORRELATION" in fails or "HIGH_CORRELATION" in fails:
                print("       → 自相关超标:换数据角色/换分母重构,别改中性化硬凑(§避坑⑤)")
            return "FAIL", fails
        if time.time() - started > timeout:
            print(f"    [超时] 校验超过 {timeout}s 未出结果,请稍后网页端核对")
            return "TIMEOUT", []
        # PENDING / CHECKING 等中间态:继续轮询


def main():
    ap = argparse.ArgumentParser(
        description="拉平台达标 simulated 因子 → 算可过性 → 命令行选号提交")
    ap.add_argument("--months", type=int, default=None,
                    help="只回溯最近 N 个自然月(默认自动:逐月回溯直到收齐全时间段达标因子)")
    ap.add_argument("--startdate", type=parse_date, default=None,
                    help="起始日期 YYYY-MM-DD(EST 墙上时间;与 --enddate 成对使用)")
    ap.add_argument("--enddate", type=parse_date, default=None,
                    help="结束日期 YYYY-MM-DD(当天全天包含在内;与 --startdate 成对使用)")
    args = ap.parse_args()

    # 时间段:--startdate/--enddate 成对给出时按精确时间窗拉取(enddate 当天包含,
    # 内部转成左闭右开的 enddate+1 00:00);都不给则保持原 --months/自动按月回溯
    if (args.startdate is None) != (args.enddate is None):
        ap.error("--startdate 与 --enddate 需要成对给出;都不给则按 --months/自动回溯")
    if args.startdate is not None:
        if args.months is not None:
            print("[提示] 已指定 --startdate/--enddate,忽略 --months")
        start = args.startdate
        end = args.enddate + timedelta(days=1)   # 左闭右开:enddate 当天全天包含
        if start >= end:
            ap.error(f"--startdate {args.startdate:%Y-%m-%d} 必须早于 "
                     f"--enddate {args.enddate:%Y-%m-%d}")
        period_label = f"{start:%Y-%m-%d}~{args.enddate:%Y-%m-%d}"
    elif args.months is not None:
        period_label = f"最近 {args.months} 个自然月"
    else:
        period_label = "全时间段"

    ensure_workspace()
    bs = BrainSession()

    print("[1/4] 拉取符合要求的 simulated 因子"
          "(UNSUBMITTED,Sharpe≥1.25,Fitness≥1,未隐藏;offset>1000 平台会失败)…")
    if args.startdate is not None:
        print(f"      时间段 {period_label}(enddate 当天包含),按窗拉取、超限自动细分 …")
        alphas = fetch_window(bs, start, end)
    else:
        alphas = fetch_simulated(bs, args.months)
    if not alphas:
        print("      平台当前没有符合条件的 alpha,结束。")
        return
    print(f"      共拉到 {len(alphas)} 个(每次运行都重新拉取,不复用上次快照)")

    # checks 复验:checks 里任一项 result=FAIL 即淘汰,只保留全 PASS/PENDING 的
    fresh, check_fails = filter_failed_checks(alphas)
    if check_fails:
        preview = "; ".join(f"{aid}:{'/'.join(fails)}"
                            for aid, fails in list(check_fails.items())[:5])
        more = " …" if len(check_fails) > 5 else ""
        print(f"      [checks 复验] 剔除 {len(check_fails)} 个含 FAIL 项的 alpha:{preview}{more}")
    print(f"      checks 复验通过 {len(fresh)}/{len(alphas)} 个"
          + ("" if fresh else "(无剩余候选,被剔除的仍登记进快照)"))

    done = already_submitted_ids()
    basis = fetch_active_basis(bs)

    print("[3/4] 逐个候选拉日收益并算 corr = max_abs_corr(rets, basis) …")
    # 传完整拉取列表:checks FAIL 的会在 build_records 里以 stub 记录登记(不拉 PnL)
    records = build_records(bs, alphas, basis, done, check_fails)
    eligible, excluded = classify(records)
    save_snapshot(records)
    print(f"      快照已写 {SIMULATED_POOL_PATH}(共 {len(records)} 条,整文件覆盖)")
    print(f"      当前时间段({period_label})还剩 {len(eligible)} 个因子可供提交")

    print_table(eligible, excluded)

    # ---- 人在环红线:每一个提交都必须人工逐个确认,没有任何跳过确认的开关 ----
    if not sys.stdin.isatty():
        print("\n[提交] 检测到非交互环境:提交必须人工确认(SKILL.md 红线),"
              "本次只完成拉取/落盘/算相关,不提交任何 alpha。请在终端里手动运行本脚本。")
        return

    picks = choose_picks(eligible)
    if not picks:
        print("\n未选择任何 alpha,结束(快照与相关性已保存)。")
        return

    for cand in picks:
        # 提交前复检:前一个刚 ACTIVE 的因子会抬高相关性(classify 已按最新基准刷新)
        corr_now = cand.get("max_corr_in_pool")
        if corr_now is not None and corr_now >= CORR_SUBMIT_MAX:
            print(f"\n  [复检] {cand['alpha_id']} 对最新基准相关已达 {corr_now:.2f} ≥ "
                  f"{CORR_SUBMIT_MAX},跳过(会被 SELF_CORRELATION 挡)")
            append_jsonl(SUBMIT_LOG_PATH, {
                "alpha_id": None,
                "skipped_alpha_id": cand["alpha_id"],
                "expression": cand.get("expression"),
                "result": "SKIPPED_HIGH_CORR",
                "max_corr_to_active": corr_now,
                "at": time.strftime("%Y-%m-%d %H:%M:%S"),
            })
            continue

        print(f"\n  候选 {cand['alpha_id']}:{cand.get('expression', '')}")
        print(f"    Sharpe={_fmt(cand.get('sharpe'))}  Fitness={_fmt(cand.get('fitness'))}  "
              f"Turnover={_fmt(cand.get('turnover'))}  universe={cand.get('universe')}  "
              f"neutralization={cand.get('neutralization')}  "
              f"对ACTIVE相关={cand.get('max_corr_in_pool')}")

        # 平台预检(GET /alphas/{id}/check,不真正提交):平台与本地自相关校验规则
        # 有出入,以平台为准 —— is.checks 任一项 FAIL 就不浪费这次提交
        checks, pre_fails = preflight_check(bs, cand["alpha_id"])
        if checks is None:
            print("    [预检失败] 平台预检超时/接口异常,跳过该候选(未提交)。")
            append_jsonl(SUBMIT_LOG_PATH, {
                "alpha_id": None,   # 不记 alpha_id:下次运行仍可再被推荐
                "skipped_alpha_id": cand["alpha_id"],
                "expression": cand.get("expression"),
                "result": "PREFLIGHT_ERROR",
                "at": time.strftime("%Y-%m-%d %H:%M:%S"),
            })
            continue
        if pre_fails:
            print(f"    ❌ 平台预检未通过({len(checks)} 项中 {len(pre_fails)} 项 FAIL,未提交):")
            for c in pre_fails:
                print(f"       - {_fmt_check(c)}")
            if any(c.get("name") == "SELF_CORRELATION" for c in pre_fails):
                print("       → 自相关超标:换数据角色/换分母重构,别改中性化硬凑(§避坑⑤)")
            append_jsonl(SUBMIT_LOG_PATH, {
                "alpha_id": cand["alpha_id"],   # 预检 FAIL 的下次不再自动推荐(政策同提交失败)
                "expression": cand.get("expression"),
                "universe": cand.get("universe"),
                "region": cand.get("region"),
                "sharpe": cand.get("sharpe"),
                "fitness": cand.get("fitness"),
                "result": "PREFLIGHT_FAIL",
                "fails": [_fmt_check(c) for c in pre_fails],
                "at": time.strftime("%Y-%m-%d %H:%M:%S"),
            })
            continue
        print(f"    ✅ 平台预检通过({len(checks)} 项 checks 全部 PASS)")

        try:
            ans = input("    确认提交这个 alpha 进 Challenge?[y/N] ").strip().lower()
        except EOFError:
            ans = ""
        if ans != "y":
            print("    已跳过(未提交)。")
            append_jsonl(SUBMIT_LOG_PATH, {
                "alpha_id": None,   # 不记 alpha_id,保留下次再被推荐的资格
                "skipped_alpha_id": cand["alpha_id"],
                "expression": cand.get("expression"),
                "result": "SKIPPED_BY_USER",
                "at": time.strftime("%Y-%m-%d %H:%M:%S"),
            })
            continue

        result, fails = submit_one(bs, cand)
        append_jsonl(SUBMIT_LOG_PATH, {
            "alpha_id": cand["alpha_id"],
            "expression": cand.get("expression"),
            "universe": cand.get("universe"),
            "region": cand.get("region"),
            "sharpe": cand.get("sharpe"),
            "fitness": cand.get("fitness"),
            "max_corr_to_active": cand.get("max_corr_in_pool"),
            "result": result,
            "fails": fails,
            "at": time.strftime("%Y-%m-%d %H:%M:%S"),
        })

        # 每提交成功一个,平台的 ACTIVE 基准就变了:并入基准 → 重算剩余候选 → 刷新快照
        if result == "ACTIVE" and cand.get("_rets"):
            basis.append({"region": cand["region"], "rets": cand["_rets"]})
            recompute_records(records, basis)
            eligible, excluded = classify(records)
            save_snapshot(records)
            print(f"    [基准更新] {cand['alpha_id']} 已并入 ACTIVE 基准并重算,"
                  f"当前时间段({period_label})还剩 {len(eligible)} 个因子可供提交(快照已刷新)")

    print(f"\n完成。快照:{SIMULATED_POOL_PATH};提交记录:{SUBMIT_LOG_PATH}")
    print("明天 3AM EDT 刷新后跑 python scripts/check_score.py 核对分数是否上涨。")


def _fmt(v):
    return f"{v:.2f}" if isinstance(v, (int, float)) else "N/A"


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n[中断] 已手动停止;快照与提交记录见 wq_workspace/。")
        sys.exit(130)
