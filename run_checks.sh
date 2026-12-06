#!/usr/bin/env bash
# 一键校验：运行全部单元/集成测试 + 运行代价演练 demo。
set -euo pipefail
cd "$(dirname "$0")"

echo "==> [1/2] 运行 unittest 测试套件"
python3 run_tests.py

echo
echo "==> [2/2] 运行滚动切换代价演练 demo"
python3 demo.py

echo
echo "全部检查完成。"
