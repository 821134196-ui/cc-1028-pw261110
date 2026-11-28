from __future__ import annotations

import sys

# 保证从任意工作目录运行都能导入被测包
sys.path.insert(0, __file__.rsplit("/", 1)[0] + "/..")