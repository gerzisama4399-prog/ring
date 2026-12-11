#!/bin/zsh
set -e
cd -- "${0:A:h}"
trap 'print "启动未完成，请查看上方提示。"' ZERR
python_path=""
for candidate in .venv/bin/python .venv-openssl/bin/python; do
  if [[ -x "$candidate" ]]; then python_path="$PWD/$candidate"; break; fi
done
if [[ -z "$python_path" ]]; then
  system_python="$(command -v python3.12 || command -v python3.11 || command -v python3 || true)"
  if [[ -z "$system_python" ]]; then
    print '请先安装 Python 3.11 或 3.12，再双击启动。'
    read -r '?按回车关闭。'
    exit 1
  fi
  "$system_python" -c 'import sys; assert (3,11) <= sys.version_info[:2] < (3,13), "请使用 Python 3.11 或 3.12"'
  "$system_python" -m venv .venv
  python_path="$PWD/.venv/bin/python"
  "$python_path" -m pip install --upgrade pip
  "$python_path" -m pip install -r requirements.txt
fi
"$python_path" -B bootstrap.py
"$python_path" -B web_app.py --launch
