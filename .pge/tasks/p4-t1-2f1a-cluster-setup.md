# Task: T1 — 2F1A 集群配置

## Goal
通过 PD API 将当前运行的 2F（2 voter, 0 witness）集群转为 2F1A。确认 witness peer 成功上线，region 配置正确。

## Files (scope)
无代码修改。使用 shell 脚本或 curl 直接操作 PD API。

## Estimated Size
S (<50 行命令)

## Dependencies
- 集群已运行（MinIO + PD + 2 TiKV + TiDB）
- 确认 PD 支持 witness placement rule（PD-CSE v8.5.0-serverless）

## Acceptance
1. `curl -s http://127.0.0.1:2379/pd/api/v1/config/placement-rule` 显示 count=2 的 rule 中有 `is_witness: true`
2. `curl -s http://127.0.0.1:2379/pd/api/v1/regions | python3 -c "import sys,json; d=json.load(sys.stdin); print(sum(1 for r in d['regions'] for p in r['peers'] if p.get('is_witness',False)))"` 输出 > 0（至少有一个 region 有 witness peer）
3. PD 健康（`/pd/api/v1/health` 返回 healthy）
4. 所有 stores Up（`/pd/api/v1/stores` 返回 Up）