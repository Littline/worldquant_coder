#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
auto_submit.py —— 全自动提交:从指定时间段的达标 simulated 因子里自动选号并批量提交

与 check_simulated.py 的关系:
- 拉取(按月分窗/超限细分)、checks 复验、算可过性、平台预检、提交轮询等全部
  复用 check_simulated 的实现(import 复用,两边行为永远一致)
- 区别:选号与确认无人参与 —— 按 check_simulated 的推荐排序(universe 小者优先
  → Fitness 降序)从最优候选开始逐个自动平台预检,预检通过即提交,
  不再人工确认。这是本脚本的设计目的(用户明确要求),拿不准先加 --dry-run 只看不提

行为约定:
- --count N:本次最多提交 N 个(预检不过的候选不计入,自动顺延下一个候选)
- 单个 alpha 失败不中断:预检 FAIL/预检异常/提交被挡/校验超时都只记 log,
  继续自动提交后续候选;单个候选的请求异常也按失败处理,绝不带崩整轮
- --timeout S:单次提交校验最长等待秒数(默认 900);超时记 TIMEOUT 后照样继续
- 结束时统一打印结果汇总(每个 alpha 的最终状态);main() 返回 results 列表,
  便于被其他脚本/调度复用

安全阀:
- submit_log.jsonl 里已提交(含失败)/预检 FAIL 的 alpha 自动排除,不会重复提交
- --daily-cap N:今天已 ACTIVE 的提交数达到 N 就不再提交(0 = 不限制,默认 0),
  防止 cron 高频运行时无节制提交(当天分是平均值,掺弱即降分)

流程:
1. 按 --startdate/--enddate(成对,enddate 当天包含;与 check_simulated 同款)或
   --months/自动按月回溯,拉取达标 simulated 因子
   (UNSUBMITTED/Sharpe≥1.25/Fitness≥1/未隐藏)
2. checks 复验 → 拉 ACTIVE 基准 → 逐个算 corr → 排序 → 日志显示当前时间段
   还剩多少个因子可供提交
3. 从最优候选开始循环:平台预检(GET /alphas/{id}/check,不真正提交)→ 全 PASS
   即 POST /alphas/{id}/submit 并轮询到 ACTIVE/失败;每提交成功一个就把其日收益
   并入基准、重算剩余候选并打印"当前时间段还剩 N 个因子可供提交"
4. 达到 --count 或候选耗尽后,统一打印结果汇总

用法:
    python scripts/auto_submit.py --startdate 2026-11-01 --enddate 2026-11-30 --count 2
    python scripts/auto_submit.py --months 3 --count 5 --timeout 600
    python scripts/auto_submit.py --dry-run --startdate 2026-12-01 --enddate 2026-12-07
"""

import argparse
import sys
import time
from datetime import timedelta

from check_simulated import (
    DAILY_PICK,
    already_submitted_ids,
    build_records,
    classify,
    fetch_active_basis,
    fetch_simulated,
    fetch_window,
    filter_failed_checks,
    parse_date,
    preflight_check,
    recompute_records,
    submit_one,
    _fmt,
    _fmt_check,
)
from wq_common import (
    SUBMIT_LOG_PATH,
    BrainSession,
    append_jsonl,
    ensure_workspace,
    load_jsonl,
)

RESULT_MARKS = {
    "ACTIVE": "✅", "FAIL": "❌", "TIMEOUT": "⏱",
    "POST_REJECTED": "🚫", "ERROR": "💥",
}


def resolve_period(ap, args):
    """解析时间段参数(与 check_simulated.main 同款规则)。

    返回 (start, end, period_label):给了 --startdate/--enddate 时 start/end 为
    EST 墙上时间的左闭右开窗口(enddate+1 收口,enddate 当天包含),否则为 None。
    """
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
        return start, end, f"{start:%Y-%m-%d}~{args.enddate:%Y-%m-%d}"
    if args.months is not None:
        return None, None, f"最近 {args.months} 个自然月"
    return None, None, "全时间段"


def todays_active_count():
    """submit_log.jsonl 里今天(result=ACTIVE 且 at 为今天)的成功提交数。"""
    today = time.strftime("%Y-%m-%d")
    return sum(1 for e in load_jsonl(SUBMIT_LOG_PATH)
               if e.get("alpha_id") and e.get("result") == "ACTIVE"
               and str(e.get("at", "")).startswith(today))


def auto_run(bs, args, start, end, period_label):
    """拉取 → 复验 → 算可过性 → 循环自动选号提交;返回每次提交的结果列表。"""
    print("[1/4] 拉取符合要求的 simulated 因子"
          "(UNSUBMITTED,Sharpe≥1.25,Fitness≥1,未隐藏;offset>1000 平台会失败)…")
    if start is not None:
        print(f"      时间段 {period_label}(enddate 当天包含),按窗拉取、超限自动细分 …")
        alphas = fetch_window(bs, start, end)
    else:
        alphas = fetch_simulated(bs, args.months)
    if not alphas:
        print("      平台当前没有符合条件的 alpha,结束。")
        return []
    print(f"      共拉到 {len(alphas)} 个(每次运行都重新拉取,不复用上次快照)")

    # checks 复验:checks 里任一项 result=FAIL 即淘汰(与 check_simulated 同款)
    fresh, check_fails = filter_failed_checks(alphas)
    if check_fails:
        preview = "; ".join(f"{aid}:{'/'.join(fails)}"
                            for aid, fails in list(check_fails.items())[:5])
        more = " …" if len(check_fails) > 5 else ""
        print(f"      [checks 复验] 剔除 {len(check_fails)} 个含 FAIL 项的 alpha:{preview}{more}")
    print(f"      checks 复验通过 {len(fresh)}/{len(alphas)} 个")

    done = already_submitted_ids()
    basis = fetch_active_basis(bs)

    print("[2/4] 逐个候选拉日收益并算 corr = max_abs_corr(rets, basis) …")
    records = build_records(bs, alphas, basis, done, check_fails)
    eligible, excluded = classify(records)
    print(f"      当前时间段({period_label})还剩 {len(eligible)} 个因子可供提交")

    results = []
    if not eligible:
        print("      没有可提交的候选。回去挖矿(mine.py)或做正交(换数据角色/分母)。")
        return results

    if args.dry_run:
        print("[dry-run] 只选号+平台预检,不真正提交。")
    else:
        submitted_today = todays_active_count()
        if args.daily_cap > 0 and submitted_today >= args.daily_cap:
            print(f"[安全阀] 今天已成功提交 {submitted_today} 个 ≥ 上限 {args.daily_cap},"
                  f"本次不提交(--daily-cap 0 = 不限制)。")
            return results
        print(f"[3/4] 自动选号提交(最多 {args.count} 个;失败不中断,单次校验超时 "
              f"{args.timeout}s)—— 自动模式,跳过人工确认")

    attempted = 0
    while eligible and attempted < args.count:
        cand = eligible[0]
        print(f"\n  候选 {cand['alpha_id']}:{cand.get('expression', '')}")
        print(f"    Sharpe={_fmt(cand.get('sharpe'))}  Fitness={_fmt(cand.get('fitness'))}  "
              f"Turnover={_fmt(cand.get('turnover'))}  universe={cand.get('universe')}  "
              f"neutralization={cand.get('neutralization')}  "
              f"对ACTIVE相关={cand.get('max_corr_in_pool')}")

        try:
            # 平台预检(GET /alphas/{id}/check,不真正提交):平台与本地自相关校验
            # 规则有出入,以平台为准 —— is.checks 任一项 FAIL 就换下一个候选
            checks, pre_fails = preflight_check(bs, cand["alpha_id"])
            if checks is None:
                print("    [预检失败] 平台预检超时/接口异常,换下一个候选(未提交)。")
                append_jsonl(SUBMIT_LOG_PATH, {
                    "alpha_id": None,   # 不记 alpha_id:下次运行仍可再被选中
                    "skipped_alpha_id": cand["alpha_id"],
                    "expression": cand.get("expression"),
                    "result": "PREFLIGHT_ERROR",
                    "mode": "auto_submit",
                    "at": time.strftime("%Y-%m-%d %H:%M:%S"),
                })
                eligible.pop(0)
                continue
            if pre_fails:
                print(f"    ❌ 平台预检未通过({len(checks)} 项中 {len(pre_fails)} 项 FAIL,"
                      f"换下一个):")
                for c in pre_fails:
                    print(f"       - {_fmt_check(c)}")
                append_jsonl(SUBMIT_LOG_PATH, {
                    "alpha_id": cand["alpha_id"],   # 预检 FAIL 的下次不再自动推荐
                    "expression": cand.get("expression"),
                    "universe": cand.get("universe"),
                    "region": cand.get("region"),
                    "sharpe": cand.get("sharpe"),
                    "fitness": cand.get("fitness"),
                    "result": "PREFLIGHT_FAIL",
                    "fails": [_fmt_check(c) for c in pre_fails],
                    "mode": "auto_submit",
                    "at": time.strftime("%Y-%m-%d %H:%M:%S"),
                })
                eligible.pop(0)
                continue
            print(f"    ✅ 平台预检通过({len(checks)} 项 checks 全部 PASS)")

            if args.dry_run:
                print("    [dry-run] 本应提交这个 alpha;--dry-run 只看不提,未发起提交。")
                append_jsonl(SUBMIT_LOG_PATH, {
                    "alpha_id": None,   # 不记 alpha_id:保留下次真正提交的资格
                    "skipped_alpha_id": cand["alpha_id"],
                    "expression": cand.get("expression"),
                    "result": "DRY_RUN",
                    "mode": "auto_submit",
                    "at": time.strftime("%Y-%m-%d %H:%M:%S"),
                })
                break

            # 提交:失败/超时不报错不中断,记 log 后继续提交后续候选
            result, fails = submit_one(bs, cand, timeout=args.timeout)
            attempted += 1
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
                "mode": "auto_submit",
                "at": time.strftime("%Y-%m-%d %H:%M:%S"),
            })
            results.append({
                "alpha_id": cand["alpha_id"],
                "expression": cand.get("expression"),
                "result": result,
                "fails": fails,
                "max_corr_to_active": cand.get("max_corr_in_pool"),
            })

            if result == "ACTIVE" and cand.get("_rets"):
                # 平台的 ACTIVE 基准变了:并入基准 → 重算剩余候选 → 打印最新可提交数
                basis.append({"region": cand["region"], "rets": cand["_rets"]})
                recompute_records(records, basis)
                eligible, _ = classify(records)
                # 保险:刚提交的不再出现在候选里(其 corr 对含自己的基准必为 1)
                eligible = [c for c in eligible if c["alpha_id"] != cand["alpha_id"]]
                print(f"    [基准更新] 已并入 ACTIVE 基准并重算,当前时间段({period_label})"
                      f"还剩 {len(eligible)} 个因子可供提交")
            else:
                eligible.pop(0)   # 该候选已尝试(被挡/超时),不再重试,继续下一个
                print("    [继续] 该候选未成功但不中断,自动尝试下一个候选。")
        except Exception as e:   # 请求异常等:按单候选失败处理,绝不带崩整轮
            print(f"    [异常] {type(e).__name__}:{e} —— 跳过该候选,继续下一个。")
            append_jsonl(SUBMIT_LOG_PATH, {
                "alpha_id": cand.get("alpha_id"),
                "expression": cand.get("expression"),
                "result": "ERROR",
                "fails": [f"{type(e).__name__}:{e}"],
                "mode": "auto_submit",
                "at": time.strftime("%Y-%m-%d %H:%M:%S"),
            })
            eligible.pop(0)

    if attempted == 0 and not args.dry_run:
        print("\n[3/4] 没有候选通过平台预检(或候选耗尽),本次未发起任何提交。")
    return results


def print_summary(results, period_label):
    """统一打印本次全部提交结果(无论成败,跑完才汇总,中间不中断)。"""
    print("\n" + "=" * 52)
    print(f"[结果汇总] 时间段 {period_label},共发起 {len(results)} 次提交")
    print("=" * 52)
    if not results:
        print("  (无提交:候选耗尽 / 全部预检未过 / 触发安全阀 / dry-run)")
        print("  (dry-run 时:上面 ✅ 预检通过者即本次会提交的 alpha)")
    for i, r in enumerate(results, 1):
        mark = RESULT_MARKS.get(r["result"], "❓")
        line = f"  {i}. {r['alpha_id']}  {mark} {r['result']}"
        if r.get("fails"):
            line += f"  {'; '.join(str(f) for f in r['fails'])}"
        print(line)
    ok = sum(1 for r in results if r["result"] == "ACTIVE")
    print(f"  合计:成功 {ok}/{len(results)};明细见 {SUBMIT_LOG_PATH}")
    print("明天 3AM EDT 刷新后跑 python scripts/check_score.py 核对分数是否上涨。")


def main():
    ap = argparse.ArgumentParser(
        description="从指定时间段的达标 simulated 因子里自动选号并批量提交(无人值守)")
    ap.add_argument("--months", type=int, default=None,
                    help="只回溯最近 N 个自然月(默认自动:逐月回溯直到收齐全时间段达标因子)")
    ap.add_argument("--startdate", type=parse_date, default=None,
                    help="起始日期 YYYY-MM-DD(EST 墙上时间;与 --enddate 成对使用)")
    ap.add_argument("--enddate", type=parse_date, default=None,
                    help="结束日期 YYYY-MM-DD(当天全天包含在内;与 --startdate 成对使用)")
    ap.add_argument("--count", type=int, default=DAILY_PICK,
                    help=f"本次最多提交多少个(默认 {DAILY_PICK};预检不过的候选不计入,自动顺延)")
    ap.add_argument("--timeout", type=int, default=900,
                    help="单次提交校验最长等待秒数(默认 900;超时记 TIMEOUT 后继续后续候选)")
    ap.add_argument("--daily-cap", type=int, default=0,
                    help="今天已 ACTIVE 的提交数达到该上限就不再提交(默认 0 = 不限制)")
    ap.add_argument("--dry-run", action="store_true",
                    help="只选号+平台预检并打印会提交谁,不真正提交")
    args = ap.parse_args()

    if args.count < 1:
        ap.error(f"--count 必须 ≥ 1(当前 {args.count})")
    if args.timeout < 1:
        ap.error(f"--timeout 必须 ≥ 1 秒(当前 {args.timeout})")

    start, end, period_label = resolve_period(ap, args)

    print("[自动模式] 本脚本跳过人工确认提交(设计如此);拿不准先加 --dry-run 只看不提。")

    ensure_workspace()
    bs = BrainSession()
    results = auto_run(bs, args, start, end, period_label)
    print_summary(results, period_label)
    return results


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n[中断] 已手动停止;已完成的提交记录在", SUBMIT_LOG_PATH)
        sys.exit(130)
